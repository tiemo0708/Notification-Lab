"""Reconcile two scheduled campaigns with detailed MySQL commit tracing off, then on."""

import argparse
from datetime import datetime
from hashlib import sha256
import json
from pathlib import Path

from scripts.run_shared_cpu_comparison import JUNIT_LIMIT, MOCK_CHECKPOINT_LIMIT, mysql_flags, session_mysql_flags
from .compare_campaign_mock_memory import trial
from .compare_campaign_write_limits import LEAD, OPTION, measured_gate
from .summarize_campaign_processes import binary_manifest, read
from .summarize_campaign_session_waits import FLAG, changed_classpath_files, session_evidence

TRACE_FLAGS = (FLAG, "-Dcampaign.delivery.commitFileOverlap=true")
MOCK_CLASS = "dev/jinhyeon/notificationlab/campaign/batch/IsolatedCampaignMock.class"


def verify_settings(settings, reference, tracing):
    assert settings.keys() == reference.keys()
    for key, value in settings.items():
        if key not in ("flags", "peerFlags"):
            assert value == reference[key], key
            continue
        expected = reference[key]
        assert all(expected.count(flag) == 1 for flag in (*TRACE_FLAGS, LEAD + "240", OPTION + "1"))
        if not tracing:
            expected = [flag for flag in expected if flag not in TRACE_FLAGS]
        assert value.count(MOCK_CHECKPOINT_LIMIT) == 1
        assert [flag for flag in value if flag != MOCK_CHECKPOINT_LIMIT] == expected, key
    assert [f for f in settings["flags"] if f.startswith(JUNIT_LIMIT)] == [JUNIT_LIMIT + "20m"]


def verify_mysql_options(launch, tracing):
    expected = mysql_flags(tracing)
    if tracing:
        expected += [
            "--performance-schema-consumer-events-waits-history=ON",
            "--performance-schema-instrument=wait/synch/cond/sql/Item_func_sleep::cond=ON",
            *session_mysql_flags(),
        ]
    assert launch["mysqlOptions"] == expected
    assert launch["testAttachTimeoutSeconds"] == 1320


def summarize_trial(directory, runtime, reference, tracing):
    settings, workload = trial(directory, runtime, 384)
    verify_settings(settings, reference, tracing)
    (case,) = directory.glob("01-*")
    launch = read(case / "launch.json")
    verify_mysql_options(launch, tracing)
    (raw,) = (case / "reports").rglob("result.json")
    report = read(raw)
    row = dict(tracingEnabled=tracing, mysqlOptions=launch["mysqlOptions"], workload=workload)
    if tracing:
        trace = session_evidence(directory, workload)
        row["trace"] = {name: value for name, value in trace.items() if name != "workload"}
    else:
        assert "commitFileOverlap" not in report
        assert not (raw.parent / "commit-file-overlap.bin").exists()
        assert not (case / "mysql-session-instruments.json").exists()
    if workload["status"] == "completed":
        baseline = datetime.fromisoformat(report["baselineCompletedUtc"])
        scheduled = datetime.fromisoformat(report["scheduledAtUtc"])
        assert datetime.fromisoformat(report["warmCompletedUtc"]) < baseline < scheduled
        row["secondsFromBaselineToSchedule"] = (scheduled - baseline).total_seconds()
        workload["extraAttempts"] = workload["attempts"] - workload["matchedReceipts"]
        provider = workload["workerStages"]["worker.provider"]
        # Approximate occupied campaign slots from worker call durations and the acceptance window.
        row["meanProviderCallsInFlightEstimate"] = (
            provider["calls"] * provider["meanMs"] / workload["acceptanceMs"]["last"]
        )
        acquired = {
            name: measured_gate(report["workerBefore"][name], snapshot, 1)
            for name, snapshot in report["retryEvidence"]["workers"].items()
        }
        assert set(acquired) == {"campaign-a", "campaign-b"}
        assert sum(worker["completed"] for worker in acquired.values()) == 100_000
        row["workers"] = acquired
    return row


def compare(root, runtime, reference_run, reference_runtime, reference_report):
    if not __debug__:
        raise RuntimeError("Evidence verification requires assertions")
    pinned = read(reference_report)
    assert tuple(row["perWorkerWriteLimit"] for row in pinned["runs"]) == (1, 2)
    reference, workload = trial(reference_run, reference_runtime, 384)
    assert binary_manifest(reference_runtime) == pinned["runtime"]
    assert workload["rawReportSha256"] == pinned["runs"][0]["workload"]["rawReportSha256"]
    manifest = binary_manifest(runtime)
    changed = changed_classpath_files(reference_runtime, runtime)
    assert manifest["lib"] == pinned["runtime"]["lib"] and changed == [MOCK_CLASS]
    off = summarize_trial(root / "01-tracing-off", runtime, reference, False)
    on = summarize_trial(root / "02-tracing-on", runtime, reference, True)
    a, b = off["workload"], on["workload"]
    assert datetime.fromisoformat(a["finishedUtc"]) <= datetime.fromisoformat(b["startedUtc"])
    result = dict(
        referenceSha256=sha256(reference_report.read_bytes()).hexdigest(),
        runtime=manifest,
        changedClasses=changed,
        targetsPerRun=100_000,
        thresholds=dict(lastAcceptanceSeconds=120, realtimeApiP95Ms=50),
        conditions=dict(
            environment=reference["environment"],
            mysqlDurability=reference["mysqlDurability"],
            jvm=reference["java"],
            warmTargetsPerConsumer=reference["warmByConsumer"],
            probeSpacingAfterResponseMs=reference["probeSpacingMs"],
            campaignRequestPartitions=4,
            syntheticCampaignWorkers=2,
            consumersPerWorker=2,
            perWorkerWriteLimit=1,
            campaignPermitsPerSecond=reference["redisQuotaPolicy"]["campaignRate"],
            scheduleLeadSeconds=240,
            mockCheckpointMinutes=15,
            junitTimeoutMinutes=20,
            dockerAttachTimeoutSeconds=1320,
        ),
        runs=[off, on],
    )
    if a["status"] == b["status"] == "completed":
        result["onMinusOff"] = dict(
            firstAcceptanceSeconds=(b["acceptanceMs"]["first"] - a["acceptanceMs"]["first"]) / 1000,
            p95AcceptanceSeconds=(b["acceptanceMs"]["p95"] - a["acceptanceMs"]["p95"]) / 1000,
            lastAcceptanceSeconds=(b["acceptanceMs"]["last"] - a["acceptanceMs"]["last"]) / 1000,
            acceptedPerSecond=b["acceptedPerSecond"] - a["acceptedPerSecond"],
            realtimeP95Ms=b["mixedRealtimeApi"]["p95"] - a["mixedRealtimeApi"]["p95"],
        )
    return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("root", "runtime", "reference_run", "reference_runtime", "reference_report", "output"):
        parser.add_argument(name, type=Path)
    args = parser.parse_args()
    data = compare(args.root, args.runtime, args.reference_run, args.reference_runtime, args.reference_report)
    args.output.write_text(json.dumps(data, indent=2, allow_nan=False) + "\n")
