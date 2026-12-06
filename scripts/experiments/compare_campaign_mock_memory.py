"""Reconcile four grouped 100k campaigns at Mock RAM limits of 384, 768, 768 and 384 MiB."""

import argparse
import hashlib
import json
from pathlib import Path

from .summarize_campaign_http_cpu import cpu_window
from .summarize_campaign_processes import binary_manifest, read
from .summarize_campaign_role_cpu import MIB, ROLES, validate_topology
from .summarize_mock_memory import check_peer_flags, profile_evidence
from .summarize_worker_window import epoch_ns
from .verify_campaign_timeout import partial_acceptance
from .verify_unforced_campaign import summarize as reconcile_campaign

ORDER = (384, 768, 768, 384)
LAST_MS = 120_000
API_P95_MS = 50


def worker_stages(report):
    before, after = report["workerBefore"], report["retryEvidence"]["workers"]
    stages = {}
    for stage in ("worker.claim.initial", "worker.claim.admitted", "worker.provider", "worker.complete"):
        calls = 0
        total_ms = 0
        for name, worker in after.items():
            assert worker["pid"] == before[name]["pid"] and worker["precheckBatchEnabled"]
            first, last = before[name]["stages"][stage], worker["stages"][stage]
            assert last["count"] >= first["count"] and last["totalMs"] >= first["totalMs"]
            calls += last["count"] - first["count"]
            total_ms += last["totalMs"] - first["totalMs"]
        assert calls > 0
        stages[stage] = {"calls": calls, "meanMs": total_ms / calls}
    return stages


def completed_metrics(case, runtime, report, mib):
    proof = reconcile_campaign(case, runtime)
    assert proof == read(case.parent / "summary.json") and proof["measured"] == 100_000
    topology = report["roleCgroups"]
    pids = {name: worker["pid"] for name, worker in report["workerBefore"].items()}
    validate_topology(topology, pids, report["coordinatorPid"], read(case / "peer-exits.json"), mib, coordinator_mib=768)
    assert not list(case.rglob("partial-mock-acceptance.json"))
    window = report["campaignCpuWindow"]
    cpu = cpu_window(window, report["scheduledAtUtc"], proof["acceptanceMs"], ROLES)
    flags = read(case / "launch.json")["flags"]
    memory, _ = profile_evidence(case, window, cpu["elapsedMs"], flags, False, require_boundaries=True)
    early, late = memory["boundaryStart"], memory["boundaryEnd"]
    assert 0 < early["heap.max"] == late["heap.max"] <= 128 * MIB
    assert early["h2.fileBytes"] > 0 and late["h2.fileBytes"] > 0
    counters = memory["counterDeltas"]
    assert counters["event.oom"] == counters["event.oom_kill"] == 0
    stages = worker_stages(report)
    assert stages["worker.provider"]["calls"] == sum(w["providerCalls"] for w in proof["measuredWorkByProcess"].values())
    commits = 0
    for name, worker in report["retryEvidence"]["workers"].items():
        before = report["workerBefore"][name]
        count = worker["initialCommits"]["count"] - before["initialCommits"]["count"]
        assert worker["initialCommits"]["failures"] == before["initialCommits"]["failures"]
        assert count == worker["quota"]["initialChecks"] - before["quota"]["initialChecks"]
        commits += count
    assert proof["httpAudit"]["uniqueCampaign"] == 100_000 and proof["lag"] == 0
    last = proof["acceptanceMs"]["last"]
    api = proof["mixedRealtimeApi"]["p95"]
    return {
        "status": "completed", "acceptanceMs": proof["acceptanceMs"], "acceptedPerSecond": proof["acceptedPerSecond"],
        "mixedRealtimeApi": proof["mixedRealtimeApi"], "meetsLastAcceptance": last <= LAST_MS,
        "meetsRealtimeP95": api <= API_P95_MS, "meetsBoth": last <= LAST_MS and api <= API_P95_MS,
        "mockMemory": {"limitEvents": counters["event.max"], "fileRefaults": counters["workingset_refault_file"],
                       "pagesScanned": counters["pgscan"], "reclaimedMiB": memory["totalReclaimedMiB"],
                       "pressureSomePercent": memory["memorySomePercent"], "oomKills": counters["event.oom_kill"],
                       "heapMaxBytes": late["heap.max"], "fileCacheAtEndBytes": late["file"],
                       "h2FileAtEndBytes": late["h2.fileBytes"]},
        "roleUtilization": {
            role: {metric: group[metric] for metric in ("averageCores", "cpuSomePercent", "ioSomePercent")}
            for role, group in cpu["groups"].items()
        },
        "workerStages": stages, "measuredWorkByProcess": proof["measuredWorkByProcess"], "precheckCommits": commits,
        "peakMockActiveRequests": proof["mockStats"]["maxActive"],
        "campaignAccepted": proof["httpAudit"]["uniqueCampaign"], "warmAccepted": proof["warm"],
        "realtimeAccepted": proof["realtime"], "matchedReceipts": proof["deliveries"]["matchedReceipts"],
        "missingCampaignAcceptances": proof["measured"] - proof["httpAudit"]["uniqueCampaign"],
        "extraStoredAcceptances": proof["mockStats"]["storedAcceptances"] - proof["deliveries"]["matchedReceipts"],
        "attempts": proof["deliveries"]["attempts"], "idempotencyReplays": proof["mockStats"]["idempotencyReplays"],
        "matchedOutbox": proof["events"]["distinctMatched"], "kafkaReplays": proof["events"]["repeatedEvents"],
        "endLag": proof["lag"], "partitionsChecked": len(proof["partitionOffsets"]),
        "dlq": proof["campaignOffsets"]["dlq"] + proof["realtimeOffsets"]["dlq"],
        "checkpointSha256": proof["checkpointSha256"], "junit": proof["junit"],
    }


def trial(directory, runtime, mib):
    case, = directory.glob("01-*")
    raw, = (case / "reports").rglob("result.json")
    report = read(raw)
    launch, finish = read(case / "launch.json"), read(case / "finish.json")
    flags, peers = launch["flags"], launch["peerExperimentFlags"]
    check_peer_flags(peers, flags)
    assert {"-Dcampaign.delivery.precheck100k=true", "-Dapp.worker.campaign-precheck-batch-enabled=true"} <= set(flags)
    assert all("reproduceRealtimeTimeout" not in f and "delayOneReply" not in f for f in flags)
    assert (report["targets"], report["campaignRequestPartitions"], report["totalCampaignConsumers"]) == (100_000, 4, 4)
    assert (launch["cpuSet"], launch["campaignRate"], report["campaignProfile"]) == ("0-3", 1000, "campaign-flexible")
    assert all(w["precheckBatchEnabled"] for w in report["workerBefore"].values())
    limits = read(case / "mock-memory-limits.json")
    assert limits == {"memory.max": str(mib * MIB), "memory.swap.max": str(384 * MIB)}
    assert int(report["sharedCpuConfiguration"]["app"]["memoryMax"]) == 768 * MIB
    common = {
        "flags": flags, "peerFlags": peers, "sharedCpu": report["sharedCpuConfiguration"],
        "environment": read(directory / "environment.json"), "mysqlDurability": report["mysqlDurability"],
        "redisQuotaPolicy": report["redisQuotaPolicy"], "routing": report["campaignPartitionRouting"],
        "warmByConsumer": sorted(report["warmTargetsByAssignedConsumer"].values()),
        "probeSpacingMs": report["realtimeProbeSpacingAfterResponseMs"], "java": report["java"],
    }
    row = {"run": directory.name, "mockRamMiB": mib, "mockSwapMiB": int(limits["memory.swap.max"]) // MIB,
           "startedUtc": launch["startedUtc"], "finishedUtc": finish["finishedUtc"], "exitCode": finish["exitCode"],
           "scheduledUtc": report["scheduledAtUtc"], "rawReportSha256": hashlib.sha256(raw.read_bytes()).hexdigest()}
    if report["result"] == "PASS":
        row.update(completed_metrics(case, runtime, report, mib))
    else:
        assert finish["exitCode"] != 0 and not finish["oomKilled"] and report["failureType"] == "HttpTimeoutException"
        checkpoint = partial_acceptance(report, raw.parent)
        assert checkpoint is not None and report["probeFailure"]["timeoutMillis"] == 5000
        row.update(status="interrupted", failureType=report["failureType"], partialMockAcceptance=checkpoint,
                   probeFailure=report["probeFailure"], acceptanceMs=None, mixedRealtimeApi=None, meetsBoth=None)
    return common, row


def paired_differences(trials):
    assert tuple(row["mockRamMiB"] for row in trials) == ORDER
    result = []
    for control, larger in ((trials[0], trials[1]), (trials[3], trials[2])):
        pair = {"control": control["run"], "larger": larger["run"], "largerMinusControlLastMs": None}
        if control["status"] == larger["status"] == "completed":
            pair["largerMinusControlLastMs"] = larger["acceptanceMs"]["last"] - control["acceptanceMs"]["last"]
        result.append(pair)
    return result


def compare(root, runtime):
    if not __debug__:
        raise RuntimeError("Evidence verification requires Python assertions")
    common, trials = None, []
    for index, mib in enumerate(ORDER, 1):
        settings, row = trial(root / f"{index:02}-{mib}", runtime, mib)
        if common is None:
            common = settings
        assert common == settings, "The workload, JVM flags, environment or infrastructure changed"
        if trials:
            assert epoch_ns(trials[-1]["finishedUtc"]) < epoch_ns(row["startedUtc"]), "Trials overlap"
        trials.append(row)
    heap_limits = {r["mockMemory"]["heapMaxBytes"] for r in trials if r["status"] == "completed"}
    assert len(heap_limits) <= 1, "Effective JVM heap limit changed"
    return {"conditions": common, "runtime": binary_manifest(runtime), "targetsPerRun": 100_000,
            "thresholds": {"lastAcceptanceMs": LAST_MS, "mixedRealtimeP95Ms": API_P95_MS},
            "trials": trials, "pairedDifferences": paired_differences(trials)}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("runs", "runtime", "output"):
        parser.add_argument(name, type=Path)
    args = parser.parse_args()
    args.output.write_text(json.dumps(compare(args.runs, args.runtime), indent=2, allow_nan=False) + "\n")
