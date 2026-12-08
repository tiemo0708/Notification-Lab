"""Verify two trace-free 100k runs with four and six campaign HTTP slots."""

import argparse
from collections import Counter
from datetime import datetime
from hashlib import sha256
import json
from math import ceil
from pathlib import Path

from scripts.run_shared_cpu_comparison import CAMPAIGN_HTTP_LIMIT
from .compare_campaign_mock_memory import trial
from .compare_campaign_trace_overhead import verify_mysql_options
from .compare_campaign_write_limits import measured_gate
from .summarize_campaign_processes import binary_manifest, read
from .summarize_campaign_session_waits import changed_classpath_files

WORKER_NAMES = {"campaign-a", "campaign-b"}
OVERLAY = {
    "campaign/batch/CampaignDeliveryPilotTest$Audit",
    "campaign/batch/CampaignDeliveryPilotTest$AuditConfiguration$1",
    "campaign/batch/CampaignDeliveryPilotTest$AuditConfiguration",
    "campaign/batch/CampaignDeliveryPilotTest$CampaignHttpConfiguration",
    "campaign/batch/CampaignDeliveryPilotTest$Probe",
    "campaign/batch/CampaignDeliveryPilotTest",
    "campaign/batch/CampaignMockHttpWindows",
    "worker/CampaignHttpCalls$Batch",
    "worker/CampaignHttpCalls",
    "worker/NotificationWorker$ChunkDeferred",
    "worker/NotificationWorker",
}


def verify_settings(settings, reference, mocked_http_limit):
    assert settings.keys() == reference.keys()
    option = CAMPAIGN_HTTP_LIMIT + str(mocked_http_limit)
    for key, value in settings.items():
        if key in ("flags", "peerFlags"):
            assert value.count(option) == 1
            assert [flag for flag in value if flag != option] == reference[key], key
        else:
            assert value == reference[key], key


def measured_http_worker(before, after, limit):
    first, last = [worker["campaignHttpCalls"] for worker in (before, after)]
    for snapshot in (first, last):
        assert snapshot["limit"] == limit and snapshot["queueLimit"] == 10
        assert snapshot["queued"] == snapshot["active"] == 0
        assert len(snapshot["startsByConcurrency"]) == limit
        assert sum(snapshot["startsByConcurrency"]) == snapshot["finished"]
    counts = [b - a for a, b in zip(first["startsByConcurrency"], last["startsByConcurrency"], strict=True)]
    starts = sum(counts)
    app_attempts = after["stages"]["worker.provider"]["count"] - before["stages"]["worker.provider"]["count"]
    assert min(counts) >= 0 and starts == app_attempts == last["finished"] - first["finished"] > 0
    return dict(
        limit=limit, providerCalls=starts, startsByConcurrency=counts,
        peak=max(active for active, count in enumerate(counts, 1) if count),
        dbWrites=measured_gate(before, after, 1),
    )


def summarize_trial(directory, runtime, reference, limit):
    settings, workload = trial(directory, runtime, 384)
    verify_settings(settings, reference, limit)
    (case,) = directory.glob("01-*")
    verify_mysql_options(read(case / "launch.json"), False)
    assert not (case / "mysql-session-instruments.json").exists()
    (raw,) = (case / "reports").rglob("result.json")
    report = read(raw)
    assert "commitFileOverlap" not in report
    row = dict(campaignHttpLimit=2 * limit, perWorkerHttpLimit=limit, workload=workload)
    if workload["status"] != "completed":
        return row

    baseline = datetime.fromisoformat(report["baselineCompletedUtc"])
    scheduled = datetime.fromisoformat(report["scheduledAtUtc"])
    assert datetime.fromisoformat(report["warmCompletedUtc"]) < baseline < scheduled
    row["secondsFromBaselineToSchedule"] = (scheduled - baseline).total_seconds()
    evidence = report["retryEvidence"]
    workers = {
        name: measured_http_worker(report["workerBefore"][name], state, limit)
        for name, state in evidence["workers"].items()
    }
    assert set(workers) == WORKER_NAMES
    assert sum(worker["dbWrites"]["completed"] for worker in workers.values()) == workload["campaignAccepted"]
    attempts = sum(worker["providerCalls"] for worker in workers.values())
    assert attempts == workload["workerStages"]["worker.provider"]["calls"]
    audit = evidence["httpAudit"]
    assert workload["campaignAccepted"] <= audit["measuredHttpRequests"] <= attempts
    assert 0 < audit["measuredHttpPeak"] <= audit["measuredHttpRequests"]
    workload["extraAttempts"] = workload["attempts"] - workload["matchedReceipts"]
    timeouts = Counter(
        target["cohort"] for target in evidence["deliveries"]["multiAttemptTargets"]
        for attempt in target["history"] if attempt["errorCode"] == "HTTP_UNKNOWN_TIMEOUT"
    )
    timing = report["apiRequestTiming"]
    start = timing["drainStartAfterMillis"]
    first_two_minutes = sorted(
        entry["clientMillis"] for entry in timing["rows"]
        if entry["window"] == "MIXED" and 0 <= entry["startAfterMillis"] - start < 120_000
    )
    row.update(
        workers=workers,
        mockCampaignServletRequests=audit["measuredHttpRequests"],
        mockCampaignServletPeak=audit["measuredHttpPeak"],
        httpUnknownTimeouts=dict(timeouts),
        first120SecondsRealtimeApi=dict(
            count=len(first_two_minutes),
            p95=first_two_minutes[ceil(0.95 * len(first_two_minutes)) - 1] if first_two_minutes else None,
        ),
        meanProviderCallsInFlightEstimate=(
            attempts * workload["workerStages"]["worker.provider"]["meanMs"] / workload["acceptanceMs"]["last"]
        ),
    )
    return row


def compare(root, runtime, reference_run, reference_runtime, reference_report):
    if not __debug__:
        raise RuntimeError("Evidence verification requires assertions")
    pinned = read(reference_report)
    assert pinned["runs"][0]["tracingEnabled"] is False
    reference, old_workload = trial(reference_run, reference_runtime, 384)
    assert old_workload["rawReportSha256"] == pinned["runs"][0]["workload"]["rawReportSha256"]
    assert binary_manifest(reference_runtime) == pinned["runtime"]
    manifest = binary_manifest(runtime)
    changed = changed_classpath_files(reference_runtime, runtime)
    assert manifest["lib"] == pinned["runtime"]["lib"]
    assert set(changed) == {"dev/jinhyeon/notificationlab/" + name + ".class" for name in OVERLAY}
    four = summarize_trial(root / "01-http-4", runtime, reference, 2)
    six = summarize_trial(root / "02-http-6", runtime, reference, 3)
    a, b = four["workload"], six["workload"]
    assert datetime.fromisoformat(a["finishedUtc"]) <= datetime.fromisoformat(b["startedUtc"])
    result = dict(
        referenceSha256=sha256(reference_report.read_bytes()).hexdigest(),
        runtime=manifest, changedClasses=changed, conditions=pinned["conditions"],
        targetsPerRun=100_000, thresholds=pinned["thresholds"], runs=[four, six],
    )
    if a["status"] == b["status"] == "completed":
        result["sixMinusFour"] = dict(
            lastAcceptanceSeconds=(b["acceptanceMs"]["last"] - a["acceptanceMs"]["last"]) / 1000,
            acceptedPerSecond=b["acceptedPerSecond"] - a["acceptedPerSecond"],
            realtimeP95Ms=b["mixedRealtimeApi"]["p95"] - a["mixedRealtimeApi"]["p95"],
            mockCampaignServletPeak=six["mockCampaignServletPeak"] - four["mockCampaignServletPeak"],
        )
    return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("root", "runtime", "reference_run", "reference_runtime", "reference_report", "output"):
        parser.add_argument(name, type=Path)
    args = parser.parse_args()
    data = compare(args.root, args.runtime, args.reference_run, args.reference_runtime, args.reference_report)
    args.output.write_text(json.dumps(data, indent=2, allow_nan=False) + "\n")
