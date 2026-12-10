"""Compare 100k runs with per-worker campaign write limits of two and one."""

import argparse
from datetime import datetime
from hashlib import sha256
import json
from pathlib import Path

from .compare_campaign_mock_memory import trial
from .summarize_campaign_processes import binary_manifest, read
from .summarize_campaign_session_waits import changed_classpath_files, session_evidence

OPTION = "-Dcampaign.delivery.workerWriteLimit="
LEAD = "-Dcampaign.delivery.scheduleLeadSeconds="
FORWARD_ORDER = (2, 1)
COUNTERS = (
    "enteredAtOne",
    "enteredAtTwo",
    "contended",
    "waitNanos",
    "timedOut",
    "interrupted",
    "groupedClaims",
    "singleClaims",
    "groupedResults",
    "singleResults",
    "otherWrites",
    "readOnly",
    "committed",
    "rolledBack",
    "unknown",
    "beginFailed",
)


def measured_gate(before, after, limit, *, result_batch_size=5, claim_batch_size=5):
    start, end = before["campaignWrites"], after["campaignWrites"]
    for snapshot in (start, end):
        assert snapshot["limit"] == limit and snapshot["active"] == snapshot["waiting"] == 0
    counts = {k: end[k] - start[k] for k in COUNTERS}
    assert min(counts.values()) >= 0
    assert counts["timedOut"] == counts["interrupted"] == counts["otherWrites"] == 0
    assert counts["rolledBack"] == counts["unknown"] == counts["beginFailed"] == 0
    writes = counts["committed"]
    assert writes == counts["enteredAtOne"] + counts["enteredAtTwo"]
    assert writes == sum(
        counts[k] for k in ("groupedClaims", "singleClaims", "groupedResults", "singleResults")
    )
    assert (1 if counts["enteredAtTwo"] == 0 else 2) <= limit and counts["enteredAtOne"] > 0
    assert counts["contended"] <= writes and (counts["contended"] == 0) == (counts["waitNanos"] == 0)

    # Cross-check listener counts against application timers and successful batch counters, not permit counts.
    for key, field, cap in (
        ("claimCommitsBySize", "groupedClaims", claim_batch_size),
        ("groupedResultCommitsBySize", "groupedResults", result_batch_size),
    ):
        sizes = {str(size) for size in range(1, cap + 1)}
        assert before[key].keys() == after[key].keys() == sizes
        bins = [after[key][size] - before[key][size] for size in sizes]
        assert min(bins) >= 0 and sum(bins) == counts[field] > 0

    def stage_calls(stage):
        return after["stages"][stage]["count"] - before["stages"][stage]["count"]

    assert stage_calls("worker.complete") == counts["groupedResults"] + counts["singleResults"]
    admitted_calls = stage_calls("worker.claim.admitted")
    initial_single = counts["singleClaims"] - (admitted_calls - counts["groupedClaims"])
    assert (
        0 <= initial_single <= stage_calls("worker.claim.initial")
        and admitted_calls >= counts["groupedClaims"]
    )
    assert counts["readOnly"] >= stage_calls("worker.claim.initial") - initial_single > 0
    return dict(
        **counts,
        observedPeak=2 if counts["enteredAtTwo"] else 1,
        meanAdmissionWaitMsPerWrite=counts["waitNanos"] / writes / 1e6,
        meanContendedWaitMs=counts["waitNanos"] / counts["contended"] / 1e6 if counts["contended"] else None,
        completed=after["completed"] - before["completed"],
    )


def verify_options(settings, reference, limit):
    assert settings.keys() == reference.keys()
    for key, value in settings.items():
        if key in ("flags", "peerFlags"):
            assert [v for v in value if v.startswith(OPTION)] == [OPTION + str(limit)]
            assert [v for v in reference[key] if v.startswith(LEAD)] == [LEAD + "140"]
            expected = [LEAD + "240" if v.startswith(LEAD) else v for v in reference[key]]
            assert [v for v in value if not v.startswith(OPTION)] == expected
        else:
            assert value == reference[key], key


def limit_one_minus_two(rows):
    by_limit = {row["perWorkerWriteLimit"]: row["workload"] for row in rows}
    one, two = by_limit[1], by_limit[2]
    return dict(
        lastAcceptanceSeconds=(one["acceptanceMs"]["last"] - two["acceptanceMs"]["last"]) / 1000,
        acceptedPerSecond=one["acceptedPerSecond"] - two["acceptedPerSecond"],
        realtimeP95Ms=one["mixedRealtimeApi"]["p95"] - two["mixedRealtimeApi"]["p95"],
    )


def compare_with_forward(reference, reverse):
    forward = read(reference)
    for key in (
        "referenceSha256", "runtime", "changedClasses", "targetsPerRun",
        "lastAcceptanceGoalSeconds", "realtimeApiP95GoalMs",
    ):
        assert forward[key] == reverse[key], key
    assert tuple(row["perWorkerWriteLimit"] for row in forward["runs"]) == FORWARD_ORDER
    assert tuple(row["perWorkerWriteLimit"] for row in reverse["runs"]) == FORWARD_ORDER[::-1]
    assert datetime.fromisoformat(forward["runs"][-1]["workload"]["finishedUtc"]) <= datetime.fromisoformat(
        reverse["runs"][0]["workload"]["startedUtc"]
    )

    def group_wait_difference(report):
        waits = {
            row["perWorkerWriteLimit"]: row.get("slowCommitSummary", {}).get("groupWaitMsPerCoveredRequest")
            for row in report["runs"]
        }
        one, two = waits[1], waits[2]
        return one - two if one is not None and two is not None else None

    return dict(
        reportSha256=sha256(reference.read_bytes()).hexdigest(),
        limitOneMinusTwo=forward.get("limitOneMinusTwo"),
        groupWaitPerCoveredRequestMsOneMinusTwo=dict(
            forward=group_wait_difference(forward), reverse=group_wait_difference(reverse),
        ),
    )


def compare(root, runtime, previous_run, previous_runtime, reference, *, reverse_of=None):
    if not __debug__:
        raise RuntimeError("Evidence verification requires assertions")
    prior = read(reference)
    manifest = binary_manifest(runtime)
    assert (
        binary_manifest(previous_runtime) == prior["runtime"] and manifest["lib"] == prior["runtime"]["lib"]
    )
    changed = changed_classpath_files(previous_runtime, runtime)
    package = "dev/jinhyeon/notificationlab/campaign/batch/"
    assert changed == sorted(
        package + n + ".class"
        for n in (
            "CampaignDeliveryPilotTest",
            "CampaignDeliveryPilotTest$Audit",
            "CampaignDeliveryPilotTest$AuditConfiguration",
            "CampaignDeliveryPilotTest$AuditConfiguration$1",
            "CampaignDeliveryPilotTest$Probe",
            "CampaignWriteLimit",
            "CampaignWriteLimit$1",
        )
    )
    control, previous = trial(previous_run, previous_runtime, 384)
    assert previous["rawReportSha256"] == prior["workload"]["rawReportSha256"]
    rows = []
    order = FORWARD_ORDER[::-1] if reverse_of is not None else FORWARD_ORDER
    for index, limit in enumerate(order, 1):
        directory = root / f"{index:02}-limit-{limit}"
        settings, workload = trial(directory, runtime, 384)
        verify_options(settings, control, limit)
        row = dict(perWorkerWriteLimit=limit, **session_evidence(directory, workload))
        assert row["instruments"] == prior["instruments"]
        rows.append(row)
        if workload["status"] != "completed":
            continue
        (raw,) = directory.rglob("result.json")
        report = read(raw)
        baseline = datetime.fromisoformat(report["baselineCompletedUtc"])
        scheduled = datetime.fromisoformat(report["scheduledAtUtc"])
        assert datetime.fromisoformat(report["warmCompletedUtc"]) < baseline < scheduled
        row["secondsFromBaselineToSchedule"] = (scheduled - baseline).total_seconds()
        gates = {
            worker: measured_gate(report["workerBefore"][worker], app, limit)
            for worker, app in report["retryEvidence"]["workers"].items()
        }
        assert (
            set(gates) == {"campaign-a", "campaign-b"}
            and sum(g["completed"] for g in gates.values()) == 100_000
        )
        row["workers"] = gates
        group = row["sessionWaits"]["over50msCommitMajority"]
        covered = group["coverage"].get("complete", 0)
        signal = group["timeByCategory"]["groupCompletionWait"]
        row["slowCommitSummary"] = dict(
            covered=covered,
            eligible=group["requests"],
            groupWaitMsPerCoveredRequest=signal["totalMs"] / covered if covered else None,
            groupWaitShareOfCoveredStatementsPct=signal["shareOfCoveredStatementPct"],
            mixedRequestsOver50msPct=100
            * row["sessionWaits"]["over50ms"]
            / workload["mixedRealtimeApi"]["count"],
        )
    first, second = rows
    assert datetime.fromisoformat(first["workload"]["finishedUtc"]) <= datetime.fromisoformat(
        second["workload"]["startedUtc"]
    )
    result = dict(
        referenceSha256=sha256(reference.read_bytes()).hexdigest(),
        runtime=manifest,
        changedClasses=changed,
        targetsPerRun=100_000,
        lastAcceptanceGoalSeconds=120,
        realtimeApiP95GoalMs=50,
        runs=rows,
    )
    warmup = root / "warmup-timeout-limit-2"
    if warmup.exists():
        (raw,) = warmup.rglob("result.json")
        report = read(raw)
        (case,) = warmup.glob("01-*")
        original = read(case / "launch.json")
        assert LEAD + "140" in original["flags"] and OPTION + "2" in original["flags"]
        assert report["result"] == "FAIL" and report["failureType"] == "ConditionTimeoutException"
        assert "mysqlDurability" in report and "workerBefore" not in report
        assert report["apiRequestTiming"]["completed"] == 0 and "retryEvidence" not in report
        assert "was not fulfilled within 1 minutes." in (case / "console.log").read_text()
        finish = read(case / "finish.json")
        assert finish["exitCode"] != 0 and not finish["oomKilled"]
        result["excludedWarmup"] = dict(
            limit=2,
            preparationLeadSeconds=140,
            failureType=report["failureType"],
            preloadingSeconds=report["preloadSeconds"],
            completedApiProbes=0,
            secondsFromPreloadToSchedule=(
                datetime.fromisoformat(report["scheduledAtUtc"])
                - datetime.fromisoformat(report["preparedAtUtc"])
            ).total_seconds(),
            rawReportSha256=sha256(raw.read_bytes()).hexdigest(),
        )
    if all(row["workload"]["status"] == "completed" for row in rows):
        result["limitOneMinusTwo"] = limit_one_minus_two(rows)
    if reverse_of is not None:
        result["forwardComparison"] = compare_with_forward(reverse_of, result)
    return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("root", "runtime", "previous_run", "previous_runtime", "reference", "output"):
        parser.add_argument(name, type=Path)
    parser.add_argument("--reverse-of", type=Path, help="Verify limits one then two against this completed forward report")
    args = parser.parse_args()
    data = compare(args.root, args.runtime, args.previous_run, args.previous_runtime, args.reference,
                   reverse_of=args.reverse_of)
    args.output.write_text(json.dumps(data, indent=2, allow_nan=False) + "\n")
