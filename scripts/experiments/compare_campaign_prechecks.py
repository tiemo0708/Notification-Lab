"""Compare single and grouped permit prechecks on prepared local campaigns."""

import argparse
import hashlib
import json
from collections import Counter, defaultdict
from pathlib import Path

from .summarize_campaign_http_cpu import cpu_window, trial
from .summarize_campaign_processes import p95, read
from .summarize_campaign_role_cpu import ROLES, pool, validate_topology
from .summarize_mock_memory import check_peer_flags, profile_evidence
from .summarize_worker_window import distribution, read_monotonic_trace
from .verify_campaign_timeout import partial_acceptance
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


def expected_completions(proof, ownership):
    """Assign each verified round-robin target to the worker owning its final event."""
    workers = proof["measuredWorkByProcess"]
    request_owner = {p: name for name, work in workers.items() for p in work["requestPartitions"]}
    retry_owner = {p: member.rsplit("-", 1)[0] for member, parts in ownership["retries"].items() for p in parts}
    partitions = proof["campaignRequestPartitions"]
    assert set(request_owner) == set(range(partitions)) and set(retry_owner.values()) <= workers.keys()
    chunk_size = 100
    expected = Counter()
    for start in range(0, proof["measured"], chunk_size):
        owner = request_owner[start // chunk_size % partitions]
        expected[owner] += min(chunk_size, proof["measured"] - start)

    retry_workers = {}
    for event in proof["events"]["details"]:
        if event["eventType"] == "NOTIFICATION_RETRY" and event["cohort"] == "measured":
            key = (event["ordinal"], event["generation"])
            owner = retry_owner[event["partition"]]
            assert retry_workers.setdefault(key, owner) == owner, "A retry event has conflicting owners"
    for target in proof["deliveries"]["multiAttemptTargets"]:
        if target["cohort"] == "measured" and target["generation"] > 0:
            ordinal = target["ordinal"]
            expected[request_owner[(ordinal - 1) // chunk_size % partitions]] -= 1
            expected[retry_workers[ordinal, target["generation"]]] += 1
    return expected


def compare_100k(root, runtime, *, grouped_first=False):
    """Verify the prescribed order of two 100k runs, including receipts and client-side timings."""
    common, trials = None, []
    order = ("grouped", "single") if grouped_first else ("single", "grouped")
    for name in order:
        enabled = name == "grouped"
        mode = str(enabled).lower()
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
        expected = expected_completions(proof, report["ownershipBefore"])
        for worker, work in proof["measuredWorkByProcess"].items():
            before = report["workerBefore"][worker]
            after = report["retryEvidence"]["workers"][worker]
            assert before["precheckBatchEnabled"] is enabled and after["precheckBatchEnabled"] is enabled
            commits = after["initialCommits"]["count"] - before["initialCommits"]["count"]
            failures = after["initialCommits"]["failures"] - before["initialCommits"]["failures"]
            checks = after["quota"]["initialChecks"] - before["quota"]["initialChecks"]
            assert commits == checks and failures == 0
            assert work["completed"] == expected[worker], "Worker total disagrees with final Kafka event ownership"
            assert commits * (5 if enabled else 1) >= work["completed"]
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


def compare_reverse_100k(root, runtime, forward_path):
    result = compare_100k(root, runtime, grouped_first=True)
    forward_bytes = forward_path.read_bytes()
    forward = json.loads(forward_bytes)
    assert [t["mode"] for t in forward["trials"]] == ["single", "grouped"], "Expected a single-first baseline"
    assert forward["conditions"] == result["conditions"], "Run settings differ from the forward pair"
    limits = result["thresholds"]
    assert forward["thresholds"] == limits, "Acceptance criteria changed"
    first, second = forward["trials"]
    assert first["finishedUtc"] < second["startedUtc"]
    assert second["finishedUtc"] < result["trials"][0]["startedUtc"], "Overlapping trials"

    by_mode = {}
    for previous, current in zip(reversed(forward["trials"]), result["trials"], strict=True):
        assert previous["mode"] == current["mode"]
        last_ms = previous["acceptanceMs"]["last"]
        api_ms = previous["mixedRealtimeApi"]["p95"]
        met_both = last_ms <= limits["lastAcceptanceMs"] and api_ms <= limits["mixedRealtimeP95Ms"]
        assert previous["meetsBoth"] == met_both, "Forward verdict conflicts with measured values"
        by_mode[current["mode"]] = {
            "forwardLastMs": last_ms,
            "forwardMixedApiP95Ms": api_ms,
            "lastChangeMs": current["acceptanceMs"]["last"] - last_ms,
            "mixedApiP95ChangeMs": current["mixedRealtimeApi"]["p95"] - api_ms,
            "completedRuns": 2,
            "runsMeetingBoth": sum(t["meetsBoth"] for t in (previous, current)),
        }
    result["againstForward"] = {"file": forward_path.name, "sha256": hashlib.sha256(forward_bytes).hexdigest(),
                                "byMode": by_mode}
    grouped, single = result["trials"]
    attempts = sorted((interrupted_single_100k(d, root / "single") for d in root.glob("single-incomplete*")),
                      key=lambda row: row["startedUtc"])
    last_finish = grouped["finishedUtc"]
    for attempt in attempts:
        assert last_finish < attempt["startedUtc"] < attempt["finishedUtc"] < single["startedUtc"]
        last_finish = attempt["finishedUtc"]
    result["interruptedSingleAttempts"] = attempts
    return result


def interrupted_single_100k(directory, completed_directory):
    case, = directory.glob("01-*")
    launch = read(case / "launch.json")
    completed = read(next(completed_directory.glob("01-*/launch.json")))
    started = launch.pop("startedUtc")
    completed.pop("startedUtc")
    assert launch == completed and read(directory / "environment.json") == read(completed_directory / "environment.json")
    finish = read(case / "finish.json")
    raw, = case.rglob("result.json")
    report = read(raw)
    assert report["result"] == "FAIL" and finish["exitCode"] != 0 and report["targets"] == 100_000
    samples = report.get("samples", [])
    rows = report.get("apiRequestTiming", {}).get("rows", [])
    last_sample = {k: samples[-1][k] for k in ("seconds", "campaignCompleted")} if samples else None
    partial = partial_acceptance(report, raw.parent)
    return {
        "startedUtc": started, "finishedUtc": finish["finishedUtc"], "failureType": report["failureType"],
        "exitCode": finish["exitCode"], "oomKilled": finish["oomKilled"], "peers": read(case / "peer-exits.json"),
        "lastWorkerSample": last_sample, "completedMixedProbes": sum(row["window"] == "MIXED" for row in rows),
        **({"partialMockAcceptance": partial} if partial is not None else {}),
        "lastAcceptanceMs": None, "fullRunMixedApiP95Ms": None, "meetsBoth": None,
        "rawReportSha256": hashlib.sha256(raw.read_bytes()).hexdigest(),
        "consoleSha256": hashlib.sha256((case / "console.log").read_bytes()).hexdigest(),
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for arg in ("runs", "runtime", "output"):
        parser.add_argument(arg, type=Path)
    modes = parser.add_mutually_exclusive_group()
    modes.add_argument("--precheck-100k", action="store_true", help="Read 100k runs in single then grouped order")
    modes.add_argument("--reverse-100k-against", type=Path, metavar="FORWARD_JSON",
                       help="Read 100k runs in grouped then single order and compare with the forward report")
    args = parser.parse_args()
    if args.reverse_100k_against:
        result = compare_reverse_100k(args.runs, args.runtime, args.reverse_100k_against)
    else:
        run = compare_100k if args.precheck_100k else compare
        result = run(args.runs, args.runtime)
    args.output.write_text(json.dumps(result, indent=2, allow_nan=False) + "\n")
