"""Check two 100k repetitions of the grouped precheck against the archived passing configuration."""
import argparse
from collections import Counter
from hashlib import sha256
import json
from math import isclose
from pathlib import Path

from .compare_campaign_mock_memory import API_P95_MS, LAST_MS, trial, worker_stages
from .compare_campaign_prechecks import expected_completions, without_setting
from .summarize_campaign_processes import binary_manifest, p95, read
from .summarize_worker_window import epoch_ns


def slow_api(rows):
    counts = dict(jdbcCommit=0, sqlExecute=0, acquire=0, outsideServlet=0, noSingleMajority=0)
    for row in rows:
        client = row["clientMillis"]
        if client <= API_P95_MS:
            continue
        parts = row["parts"]
        times = dict(jdbcCommit=parts["COMMIT"]["millis"], sqlExecute=parts["EXECUTE"]["millis"],
                     acquire=parts["ACQUIRE"]["millis"], outsideServlet=client - row["serverMillis"])
        majority = [name for name, ms in times.items() if 2 * ms > client]
        assert len(majority) <= 1, "Intervals used for attribution must be disjoint"
        counts[majority[0] if majority else "noSingleMajority"] += 1
    return counts


def compare(root, runtime, earlier, checkpoint_repeat, passing_run=None):
    if not __debug__:
        raise RuntimeError("Evidence checks require Python assertions")
    previous, checkpoint = read(earlier), read(checkpoint_repeat)
    limits = {"lastAcceptanceMs": LAST_MS, "mixedRealtimeP95Ms": API_P95_MS}
    assert previous["thresholds"] == checkpoint["thresholds"] == limits
    manifest = binary_manifest(runtime)
    assert manifest == checkpoint["runtime"]
    previous_run, = (r for r in previous["trials"] if r["mode"] == "grouped")
    assert previous_run["meetsBoth"]
    baseline = dict(lastAcceptanceMs=previous_run["acceptanceMs"]["last"],
                    apiP95Ms=previous_run["mixedRealtimeApi"]["p95"], rawReportSha256=previous_run["rawReportSha256"])
    if passing_run is not None:
        raw, = passing_run.rglob("result.json")
        assert sha256(raw.read_bytes()).hexdigest() == baseline["rawReportSha256"]
        baseline["workerStages"] = worker_stages(read(raw))
    previous_config = previous["conditions"]
    rounds = []
    common = None
    for directory in (root / "01-grouped", root / "02-grouped"):
        settings, row = trial(directory, runtime, 384)
        if common is None:
            common = settings
        assert common == settings, "Runtime settings differ between repetitions"
        for key in ("flags", "peerFlags"):
            assert without_setting(settings[key], "true") == previous_config[key]
        for key, old_key in (("environment", "environment"), ("redisQuotaPolicy", "quota"),
                             ("mysqlDurability", "mysqlDurability"), ("routing", "routing"),
                             ("warmByConsumer", "warmByConsumer"), ("probeSpacingMs", "spacingAfterApiResponseMs")):
            assert settings[key] == previous_config[old_key], key
        if rounds:
            assert epoch_ns(rounds[-1]["finishedUtc"]) < epoch_ns(row["startedUtc"]), "Overlapping trials"
        case, = directory.glob("01-*")
        raw, = (case / "reports").rglob("result.json")
        report = read(raw)
        observed_resources = {role: {k: group[k] for k in ("cpus", "quota", "weight", "memoryMax")}
                              for role, group in report["roleCgroups"].items()}
        assert observed_resources == previous_config["resources"]
        if row["status"] == "completed":
            proof = read(directory / "summary.json")
            assert proof["mockConfiguration"] == previous_config["mock"]
            expected = expected_completions(proof, report["ownershipBefore"])
            assert {name: work["completed"] for name, work in proof["measuredWorkByProcess"].items()} == expected
            timing = row["acceptanceMs"]
            start = epoch_ns(report["scheduledAtUtc"])
            receipt_times = report["retryEvidence"]["acceptanceMillis"]
            for rank in ("first", "p95"):
                elapsed_ms = (epoch_ns(receipt_times[rank + "AcceptedAtUtc"]) - start) / 1_000_000
                assert isclose(elapsed_ms, timing[rank], abs_tol=0.001, rel_tol=0)
            api = [r for r in report["apiRequestTiming"]["rows"] if r["window"] == "MIXED"]
            slow = slow_api(api)
            deliveries = proof["deliveries"]
            extra_by_cohort, error_codes = Counter(), Counter()
            for target in deliveries["multiAttemptTargets"]:
                prior_attempts = target["history"][:-1]
                extra_by_cohort[target["cohort"]] += len(prior_attempts)
                error_codes.update(attempt["errorCode"] for attempt in prior_attempts)
            extra = deliveries["attempts"] - deliveries["matchedReceipts"]
            assert sum(extra_by_cohort.values()) == sum(error_codes.values()) == extra
            row.update(
                last5000Ms=timing["last"] - timing["p95"],
                lastVsBudgetMs=timing["last"] - LAST_MS,
                realtimeOver50Ms=sum(slow.values()), realtimeOver50MsByMajority=slow,
                realtimeCommitP95Ms=p95([r["parts"]["COMMIT"]["millis"] for r in api]),
                extraAttempts=extra, extraAttemptsByCohort=dict(extra_by_cohort), retriedErrorCodes=dict(error_codes),
            )
        rounds.append(row)
    completed = [r for r in rounds if r["status"] == "completed"]
    rate = (sum(r["campaignAccepted"] for r in completed) * 1000 / sum(r["acceptanceMs"]["last"] for r in completed)
            if completed else None)
    return dict(targetsPerRun=100_000, thresholds=limits, conditions=common, runtime=manifest,
                references={p.name: sha256(p.read_bytes()).hexdigest() for p in (earlier, checkpoint_repeat)},
                historicalPassingRun=baseline,
                runs=rounds, completedRuns=len(completed), bothPassed=sum(r["meetsBoth"] is True for r in rounds),
                completedRunsPooledPerSecond=rate)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("root", "runtime", "earlier", "checkpoint_repeat", "output"):
        parser.add_argument(name, type=Path)
    parser.add_argument("--passing-run", type=Path, help="Reconcile worker-stage means with the archived passing report")
    args = parser.parse_args()
    result = compare(args.root, args.runtime, args.earlier, args.checkpoint_repeat, args.passing_run)
    args.output.write_text(json.dumps(result, indent=2, allow_nan=False) + "\n")
