"""Compare single and grouped permit prechecks on prepared local campaigns."""

import argparse
import json
from collections import defaultdict
from pathlib import Path

from .summarize_campaign_http_cpu import cpu_window, trial
from .summarize_campaign_processes import p95, read
from .summarize_campaign_role_cpu import ROLES, pool, validate_topology
from .summarize_mock_memory import check_peer_flags, profile_evidence
from .summarize_worker_window import distribution, read_monotonic_trace
from .verify_unforced_campaign import summarize

FLAG = "-Dapp.worker.campaign-precheck-batch-enabled="
ORDER = ("false", "true", "true", "false")


def without_setting(flags, mode):
    assert [f for f in flags if f.startswith(FLAG)] == [FLAG + mode], "Unexpected campaign precheck setting"
    return [f for f in flags if not f.startswith(FLAG)]


def worker_checks(case, report, row):
    stages = defaultdict(list)
    workers = {}
    for name, work in row["workers"].items():
        (path,) = case.rglob("window-" + name + ".bin")
        spans, _, trace = read_monotonic_trace(path)
        assert trace["sha256"] == row["checksums"]["workerTraces"][name]
        after, before = report["retryEvidence"]["workers"][name], report["workerBefore"][name]
        counts = {}
        for phase, timer in (
            ("INITIAL", "worker.claim.initial"),
            ("ADMITTED", "worker.claim.admitted"),
            ("RESULT", "worker.complete"),
        ):
            counts[phase] = after["stages"][timer]["count"] - before["stages"][timer]["count"]
            for part in ("CALL", "ACQUIRE", "COMMIT", "SQL"):
                selected = [s for s in spans if s.phase == phase and s.part == part]
                if part != "SQL":
                    assert len(selected) == counts[phase], (name, phase, part, counts[phase])
                else:
                    assert len(selected) >= counts[phase]
                stages[phase, part].extend(selected)
        assert counts["INITIAL"] == after["quota"]["initialChecks"] - before["quota"]["initialChecks"]
        allowed = after["quota"]["allowed"] - before["quota"]["allowed"]
        assert allowed >= work["providerCalls"] >= work["completed"] == 5000
        workers[name] = {
            "completed": work["completed"],
            "providerCalls": work["providerCalls"],
            "redisAllowed": allowed,
            "commits": counts,
        }
    size = row["verified"]["dbByCohort"]["measured"]
    timing = {
        phase: {
            part: distribution(stages[phase, part], None, None, size) for part in ("CALL", "SQL", "COMMIT")
        }
        for phase in ("INITIAL", "ADMITTED", "RESULT")
    }
    return workers, timing


def compare(root, runtime):
    common = None
    trials = []
    by_mode = defaultdict(list)
    api = defaultdict(list)
    for index, mode in enumerate(ORDER, 1):
        directory = root / f"{index:02}"
        (case,) = directory.glob("01-*")
        config, row, mixed = trial(directory, runtime, ROLES)
        raw = read(next(case.rglob("result.json")))
        flags = config["flags"]
        launch = read(case / "launch.json")
        peers = launch["peerExperimentFlags"]
        check_peer_flags(peers, flags)
        config["peerExperimentFlags"] = without_setting(peers, mode)
        config["flags"] = without_setting(flags, mode)
        topology = raw["roleCgroups"]
        validate_topology(
            topology,
            {k: r["pid"] for k, r in raw["workerBefore"].items()},
            raw["coordinatorPid"],
            read(case / "peer-exits.json"),
            384,
        )
        config["roleResources"] = {
            name: {k: group[k] for k in ("cpus", "quota", "weight", "memoryMax")}
            for name, group in topology.items()
        }
        profile_evidence(
            case, raw["campaignCpuWindow"], row["cpu"]["elapsedMs"], flags, False, require_boundaries=True
        )
        if common is None:
            common = config
        assert common == config, "Execution settings or artifacts differ"
        workers, timing = worker_checks(case, raw, row)
        verified = row["verified"]
        assert verified["junit"] == {"passed": 1, "failed": 0, "skipped": 0}
        assert verified["dbByCohort"]["measured"] == 10000 and verified["dbByCohort"]["warm"] == 2400
        assert verified["matchedReceipts"] == sum(verified["dbByCohort"].values())
        assert verified["lag"] == verified["unmatchedRecords"] == verified["nonAccepted"] == 0
        assert verified["partitions"] == 19 and verified["outboxEvents"] == verified["matchedEvents"]
        for key in ("realtimeOffsets", "campaignOffsets"):
            assert verified[key]["dlq"] == 0
        result = {
            k: row[k]
            for k in (
                "run",
                "startedUtc",
                "acceptanceMs",
                "acceptedPerSecond",
                "mixedRealtimeApi",
                "verified",
                "checksums",
            )
        }
        result.update(precheckBatchEnabled=mode == "true", workers=workers, database=timing)
        trials.append(result)
        by_mode[mode].append(result)
        api[mode].extend(mixed)
    pooled = {}
    for mode, rows in by_mode.items():
        group = pool(rows, api[mode])
        group["initialCommits"] = sum(r["database"]["INITIAL"]["COMMIT"]["count"] for r in rows)
        group["initialStatements"] = sum(r["database"]["INITIAL"]["SQL"]["count"] for r in rows)
        pooled[mode] = group
    return {"conditions": common, "trials": trials, "byPrecheckBatchEnabled": pooled}


def compare_100k(root, runtime):
    """Read a fresh single/grouped pair, including durable receipts and client-side probe timings."""
    common, trials = None, []
    for name, mode in (("single", "false"), ("grouped", "true")):
        directory = root / name
        case, = directory.glob("01-*")
        proof = summarize(case, runtime)
        assert proof["measured"] == 100_000 and proof["warm"] == 2400
        assert proof["campaignRequestPartitions"] == proof["consumers"] == 4
        report = read(next(case.rglob("result.json")))
        launch = read(case / "launch.json")
        peers, flags = launch["peerExperimentFlags"], launch["flags"]
        check_peer_flags(peers, flags)
        topology = report["roleCgroups"]
        validate_topology(topology, {k: r["pid"] for k, r in report["workerBefore"].items()},
                          report["coordinatorPid"], read(case / "peer-exits.json"), mock_mib=384)
        config = dict(
            runtime=proof["runtime"], environment=read(directory / "environment.json"),
            flags=without_setting(flags, mode), peerFlags=without_setting(peers, mode),
            resources={role: {k: group[k] for k in ("cpus", "quota", "weight", "memoryMax")}
                       for role, group in topology.items()},
            routing=proof["routing"], profile=proof["profile"], quota=report["redisQuotaPolicy"],
            mysqlDurability=report["mysqlDurability"], mock=proof["mockConfiguration"],
            spacingAfterApiResponseMs=report["realtimeProbeSpacingAfterResponseMs"],
            warmByConsumer=sorted(report["warmTargetsByAssignedConsumer"].values()),
        )
        if common is None:
            common = config
        assert config == common, "The two trials have different settings"
        workers = {}
        enabled = mode == "true"
        for worker, work in proof["measuredWorkByProcess"].items():
            before = report["workerBefore"][worker]
            after = report["retryEvidence"]["workers"][worker]
            assert before["precheckBatchEnabled"] is enabled and after["precheckBatchEnabled"] is enabled
            commits = after["initialCommits"]["count"] - before["initialCommits"]["count"]
            failures = after["initialCommits"]["failures"] - before["initialCommits"]["failures"]
            checks = after["quota"]["initialChecks"] - before["quota"]["initialChecks"]
            assert commits == checks and failures == 0
            assert work["completed"] == 50_000 and commits >= work["completed"] // (5 if enabled else 1)
            workers[worker] = dict(work, precheckCommits=commits)
        cpu = cpu_window(report["campaignCpuWindow"], report["scheduledAtUtc"], proof["acceptanceMs"], ROLES)
        api = report["apiRequestTiming"]
        during_acceptance = [
            row["clientMillis"] for row in api["rows"]
            if row["window"] == "MIXED"
            and 0 <= row["startAfterMillis"] - api["drainStartAfterMillis"] <= proof["acceptanceMs"]["last"]
        ]
        assert during_acceptance
        last_ok = proof["acceptanceMs"]["last"] <= 120_000
        p95_ok = proof["mixedRealtimeApi"]["p95"] <= 50
        trials.append({
            "mode": name, "startedUtc": proof["startedUtc"], "finishedUtc": proof["finishedUtc"],
            "preparedUtc": report["preparedAtUtc"], "scheduledUtc": report["scheduledAtUtc"],
            "baselineCompletedUtc": report["baselineCompletedUtc"], "preloadSeconds": report["preloadSeconds"],
            "acceptanceMs": proof["acceptanceMs"], "acceptedPerSecond": proof["acceptedPerSecond"],
            "mixedRealtimeApi": proof["mixedRealtimeApi"], "workers": workers,
            "precheckCommits": sum(r["precheckCommits"] for r in workers.values()),
            "apiStartedByLastAcceptance": {"count": len(during_acceptance), "p95Ms": p95(during_acceptance)},
            "cpuAverageCores": {role: usage["averageCores"] for role, usage in cpu["groups"].items()},
            "meetsLastAcceptance": last_ok, "meetsRealtimeP95": p95_ok, "meetsBoth": last_ok and p95_ok,
            "deliveries": proof["deliveries"], "mock": proof["mockStats"], "httpAudit": proof["httpAudit"],
            "events": proof["events"], "partitionOffsets": proof["partitionOffsets"], "lag": proof["lag"],
            "junit": proof["junit"], "rawReportSha256": proof["rawReportSha256"],
            "checkpointSha256": proof["checkpointSha256"],
        })
    assert trials[0]["finishedUtc"] < trials[1]["startedUtc"]
    return {"conditions": common, "thresholds": {"lastAcceptanceMs": 120_000, "mixedRealtimeP95Ms": 50},
            "trials": trials}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for arg in ("runs", "runtime", "output"):
        parser.add_argument(arg, type=Path)
    parser.add_argument("--precheck-100k", action="store_true", help="Read one 100k run each in single/ and grouped/")
    args = parser.parse_args()
    run = compare_100k if args.precheck_100k else compare
    args.output.write_text(json.dumps(run(args.runs, args.runtime), indent=2, allow_nan=False) + "\n")
