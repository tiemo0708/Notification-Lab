"""Compare one-target and five-target Redis permit prechecks on four local scheduled campaigns."""

import argparse
import json
from collections import defaultdict
from pathlib import Path

from .summarize_campaign_http_cpu import trial
from .summarize_campaign_processes import read
from .summarize_campaign_role_cpu import ROLES, pool, validate_topology
from .summarize_mock_memory import check_peer_flags, profile_evidence
from .summarize_worker_window import distribution, read_monotonic_trace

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


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for arg in ("runs", "runtime", "output"):
        parser.add_argument(arg, type=Path)
    args = parser.parse_args()
    args.output.write_text(json.dumps(compare(args.runs, args.runtime), indent=2, allow_nan=False) + "\n")
