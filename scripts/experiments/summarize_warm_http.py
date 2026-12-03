"""Verify two warm local 10k delivery trials and publish only timing aggregates."""
import argparse
from datetime import datetime
import hashlib
import json
import re
from pathlib import Path

from summarize_campaign_processes import binary_manifest, p95, read

TARGETS = 10_000
WARM = 2_400
STAGES = ("CLIENT_TOTAL", "CLIENT_LEASE", "CLIENT_TO_HEADERS", "CLIENT_BODY_AND_CLOSE",
          "SERVER_SERVLET", "SERVER_LOCK_WAIT", "SERVER_LOCK_HELD", "SERVER_LOOKUP",
          "SERVER_INSERT", "SERVER_CHECKPOINT", "SERVER_DELAY")


def verify_offsets(rows, expected_records, partitions):
    assert len({(r["topic"], r["partition"]) for r in rows}) == len(rows) == partitions
    assert all(r["committed"] == r["end"] for r in rows)
    assert all(r["end"] == 0 for r in rows if ".retry" in r["topic"] or ".dlq" in r["topic"])
    assert sum(r["end"] for r in rows) == expected_records


def audit(folder, *, routing=None, request_partitions=None):
    topic_size = 6 if request_partitions is None else request_partitions
    assert topic_size in (4, 6)
    raw, = folder.rglob("result.json")
    data = read(raw)
    launch, finish = read(folder / "launch.json"), read(folder / "finish.json")
    assert finish["exitCode"] == 0 and not finish["oomKilled"] and data["result"] == "PASS"
    console = (folder / "console.log").read_text()
    for status, count in (("successful", 1), ("failed", 0), ("aborted", 0), ("skipped", 0)):
        assert re.search(r"\[\s*" + str(count) + r" tests " + status + r"\s*\]", console), status
    warm_at, baseline_at, due = [datetime.fromisoformat(data[k].replace("Z", "+00:00"))
                                 for k in ("warmCompletedUtc", "baselineCompletedUtc", "scheduledAtUtc")]
    assert warm_at < baseline_at < due
    assert data["workerProcessesExitedCleanly"] and data["workerProcesses"] == 2
    assert data["consumersPerWorkerProcess"] == 2 and data["totalCampaignConsumers"] == 4
    assert data["campaignPartitionRouting"] == (routing or "default-key-hash") and data["campaignProfile"] == "campaign-flexible"
    assert data["requestedMaxCampaignSuccessesPerCommit"] == 5 and data["campaignRelayInstances"] == 1
    assert data["redisQuotaPolicy"]["campaignRate"] == 1000 and data["redisQuotaPolicy"]["realtimeRate"] == 800
    assert data["sharedCpuConfiguration"]["processAffinity"] == launch["cpuSet"] == "0-3"
    assert all(data["sharedCpuConfiguration"][role]["effectiveCpuList"] == "0-3"
               for role in ("app", "mysql", "kafka", "redis"))
    owner = data["ownershipBefore"]["requests"]
    warm = data["warmTargetsByAssignedConsumer"]
    assert data["ownershipBefore"] == data["ownershipAfter"] and set(warm) == set(owner) and len(warm) == 4
    assert sum(warm.values()) == data["warmVerifiedMappings"] == WARM and min(warm.values()) > 0
    assert sorted(p for partitions in owner.values() for p in partitions) == list(range(topic_size))
    targets_by_partition = {r["partition"]: r["targets"] for r in data["campaignAcceptanceByPartition"]}
    assert sum(targets_by_partition.values()) == data["targets"] == TARGETS
    last_ms = {r["partition"]: r["lastMs"] for r in data["campaignAcceptanceByPartition"]}
    verified_workers = {}
    worker_stage_totals = {}
    for name, before in data["workerBefore"].items():
        after = data["workerAfter"][name]
        assert before["pid"] == after["pid"] and before["settings"] == after["settings"]
        assert before["settings"]["httpConnections"] == 4 and before["settings"]["activeLimit"] == 2
        assert not before["httpSamples"]
        assigned = [key for key in owner if key.startswith(name + "-")]
        assert len(assigned) == 2
        warm_count = sum(warm[key] for key in assigned)
        count = sum(targets_by_partition[p] for key in assigned for p in owner[key])
        assert before["completed"] == before["quota"]["allowed"] == warm_count
        assert after["completed"] == after["quota"]["allowed"] == warm_count + count
        assert after["stages"]["worker.provider"]["count"] - before["stages"]["worker.provider"]["count"] == count
        for key, end in after["stages"].items():
            delta = end["totalMs"] - before["stages"][key]["totalMs"]
            assert delta >= 0
            worker_stage_totals[key] = worker_stage_totals.get(key, 0) + delta
        consumer_counts = {key: sum(targets_by_partition[p] for p in owner[key]) for key in assigned}
        verified_workers[name] = dict(warm=warm_count, measured=count, measuredByConsumer=consumer_counts,
                                      lastAcceptanceSeconds=max(last_ms[p] for key in assigned for p in owner[key])/1000)

    assert set(verified_workers) == {"campaign-a", "campaign-b"}
    rows = data["apiRequestTiming"]["rows"]
    mixed = [r["clientMillis"] for r in rows if r["window"] == "MIXED"]
    baseline = [r["clientMillis"] for r in rows if r["window"] == "BASELINE"]
    assert len(baseline) == 50 and len(mixed) == data["mixedProbes"]
    assert len(rows) == len(baseline) + len(mixed) == data["verifiedRealtimeDbAccepted"]
    assert p95(mixed) == data["mixedApiLatencyMs"]["p95"] and p95(baseline) == data["baselineApiLatencyMs"]["p95"]
    assert data["httpAudit"] == dict(uniqueCampaign=TARGETS, uniqueWarm=WARM, uniqueRealtime=len(rows), duplicates=0, invalid=0)
    assert data["verifiedTargetMappings"] == data["verifiedCampaignDbAccepted"] == TARGETS
    mock = data["mockStats"]
    assert mock["requests"] == mock["accepted"] == mock["storedAcceptances"] == TARGETS + WARM + len(rows)
    assert all(mock[k] == 0 for k in ("idempotencyReplays", "rateLimited", "serverErrors", "busy", "permanentFailures", "active"))
    verify_offsets(data["warmOffsetsBeforeBaseline"], WARM // 100, topic_size + 6)
    verify_offsets(data["campaignOffsets"], (TARGETS + WARM) // 100, topic_size + 6)
    verify_offsets(data["realtimeOffsets"], len(rows), 9)
    stages = data["campaignHttpTiming"]
    assert set(stages) == set(STAGES)
    for values in stages.values():
        assert values["count"] == TARGETS
        assert 0 <= values["p50Ms"] <= values["p95Ms"] <= values["p99Ms"] <= values["maxMs"]
        assert 0 <= values["meanMs"] <= values["maxMs"]
    mean = {key: v["meanMs"] for key, v in stages.items()}
    assert mean["CLIENT_TOTAL"] >= mean["CLIENT_TO_HEADERS"] + mean["CLIENT_BODY_AND_CLOSE"]
    assert mean["CLIENT_TO_HEADERS"] >= mean["CLIENT_LEASE"]
    assert mean["SERVER_SERVLET"] >= sum(mean[k] for k in ("SERVER_LOCK_WAIT", "SERVER_LOCK_HELD", "SERVER_DELAY"))
    assert mean["SERVER_LOCK_HELD"] >= sum(mean[k] for k in ("SERVER_LOOKUP", "SERVER_INSERT", "SERVER_CHECKPOINT"))
    acceptance = data["mockAcceptanceElapsedMs"]
    times = {key: acceptance[key]/1000 for key in ("first", "p95", "last")}
    assert 0 < times["first"] <= times["p95"] <= times["last"] and acceptance["p95Target"] == 9500
    cpu_samples = data["samples"]
    assert cpu_samples[-1]["campaignCompleted"] == TARGETS
    a, b = [sample["sharedCpu"]["selectedCpuTicks"] for sample in (cpu_samples[0], cpu_samples[-1])]
    ticks = [end - start for start, end in zip(a, b, strict=True)]
    result = dict(name=folder.name, warmByConsumer=warm, workers=verified_workers, warmCompletedUtc=data["warmCompletedUtc"],
                  baselineCompletedUtc=data["baselineCompletedUtc"], scheduledUtc=data["scheduledAtUtc"],
                  secondsAfterBaselineToSchedule=(due - baseline_at).total_seconds(), secondsToAcceptance=times,
                  perSecond=TARGETS/times["last"], baselineCount=len(baseline), mixedCount=len(mixed),
                  baselineApiP95Ms=p95(baseline), mixedApiP95Ms=p95(mixed), httpTiming=stages,
                  workerStageMsPerTarget={k:v/TARGETS for k,v in worker_stage_totals.items()},
                  cpuBusyPercent=100*(sum(ticks)-ticks[3]-ticks[4])/sum(ticks), maxActiveMock=mock["maxActive"],
                  verified=dict(campaign=TARGETS, warm=WARM, realtime=len(rows), missing=0, duplicates=0,
                                idempotencyReplays=0, totalUniqueReceipts=mock["storedAcceptances"],
                                retryDlqRecords=0, endOffsetsMatched=topic_size + 15),
                  junit=dict(passed=1, failed=0, skipped=0), rawReportSha256=hashlib.sha256(raw.read_bytes()).hexdigest())
    fixed = dict(flags=launch["flags"], cpuSet=launch["cpuSet"], images=launch["images"], quotas=data["redisQuotaPolicy"],
                 mysqlDurability=data["mysqlDurability"], targetsByPartition=targets_by_partition)
    if routing is not None:
        balanced = routing == "ordinal-round-robin"
        assert data["campaignRoundRobinEnabled"] is balanced
        assert data["verifiedMeasuredChunkRoutes"] == TARGETS // 100 and data["verifiedWarmChunkRoutes"] == WARM // 100
        if request_partitions is None:
            assert data["warmTargetsByPartition"] == [400] * 6
            assert warm == {member: 400 * len(parts) for member, parts in owner.items()}
        else:
            assert balanced and data["campaignRequestPartitions"] == topic_size
            assert data["discardedMockHttpSamples"] == {}
            assert all(state["discardedHttpSamples"] == {} for state in data["workerAfter"].values())
            result["verified"]["discardedHttpTimingCalls"] = 0
            assert data["partitionTopicPreparation"] == dict(beforeAnyApplicationContext=True, topics=6,
                    totalTopicPartitions=topic_size + 15, allInitialEndOffsetsZero=True)
            assert data["warmFixtureRoutedBeforeBaseline"] == WARM // 100
            assert warm == dict.fromkeys(owner, 600)
            warm_counts = data["warmTargetsByPartition"]
            assert len(warm_counts) == topic_size
            for parts in owner.values():
                assert all(warm_counts[p] == 600 // len(parts) for p in parts)
            result["campaignRequestPartitions"] = topic_size
            result["verified"]["warmFixtureRoutesBeforeBaseline"] = data["warmFixtureRoutedBeforeBaseline"]
            mixed_rows = [row for row in rows if row["window"] == "MIXED"]
            assert all(row["parts"]["COMMIT"]["count"] == 1 for row in mixed_rows)
            result["mixedApiServerP95Ms"] = p95([row["serverMillis"] for row in mixed_rows])
            result["mixedApiJdbcCommitP95Ms"] = p95([row["parts"]["COMMIT"]["millis"] for row in mixed_rows])
        assert sorted(targets_by_partition) == list(range(topic_size))
        counts = [targets_by_partition[i] for i in range(topic_size)]
        if balanced:
            chunks, extra = divmod(TARGETS // 100, topic_size)
            assert counts == [100 * (chunks + (i < extra)) for i in range(topic_size)]
        last_by_worker = [worker["lastAcceptanceSeconds"] for worker in verified_workers.values()]
        assert max(last_by_worker) == times["last"] and min(last_by_worker) >= times["first"]
        result.update(routing=routing, actualRoundRobinEnabled=balanced, requestPartitionsByConsumer=owner,
                      targetsByPartition=counts, lastWorkerGapSeconds=max(last_by_worker) - min(last_by_worker),
                      startedUtc=launch["startedUtc"], finishedUtc=finish["finishedUtc"])
        result["verified"].update(measuredChunkRoutes=data["verifiedMeasuredChunkRoutes"],
                                  warmChunkRoutes=data["verifiedWarmChunkRoutes"], warmTargetsByPartition=data["warmTargetsByPartition"])
    return result, mixed, baseline, fixed


def audit_failed_partitions(folder, partitions):
    raw, = folder.rglob("result.json")
    data = read(raw)
    launch, finish = read(folder / "launch.json"), read(folder / "finish.json")
    assert data["result"] == "FAIL" and finish["exitCode"] != 0 and not finish["oomKilled"]
    console = (folder / "console.log").read_text()
    for status, count in (("successful", 0), ("failed", 1), ("aborted", 0), ("skipped", 0)):
        assert re.search(r"\[\s*" + str(count) + r" tests " + status + r"\s*\]", console), status
    observed = dict(type=data["failureType"])
    record_count = re.search(r"expected: (\d+)L\s+but was: (\d+)L within \d+ seconds", console)
    if record_count and "lambda$awaitOffsets" in console:
        observed["offsetRecordCount"] = dict(expected=int(record_count[1]), observed=int(record_count[2]))
    for name in ("terminalCampaignFailures", "httpAuditAtFailure", "mockStatsAtFailure", "discardedMockHttpSamples"):
        if name in data:
            observed[name] = data[name]
    samples = data.get("samples", [])
    last_count = samples[-1]["campaignCompleted"] if samples else None
    rows = data.get("apiRequestTiming", {}).get("rows", [])
    baseline = [r["clientMillis"] for r in rows if r["window"] == "BASELINE"]
    mixed = [r["clientMillis"] for r in rows if r["window"] == "MIXED"]
    full_window = last_count == TARGETS and len(mixed) == data.get("mixedProbes") and bool(mixed)
    if "campaignRequestPartitions" in data:
        assert data["campaignRequestPartitions"] == partitions and data["campaignRoundRobinEnabled"]
    trial = dict(name=folder.name, result="FAIL", campaignRequestPartitions=partitions, failure=observed,
                 startedUtc=launch["startedUtc"], finishedUtc=finish["finishedUtc"], scheduledUtc=data.get("scheduledAtUtc"),
                 warmCompletedUtc=data.get("warmCompletedUtc"), warmByConsumer=data.get("warmTargetsByAssignedConsumer"),
                 requestPartitionsByConsumer=data.get("ownershipBefore", {}).get("requests"),
                 observedWorkerSuccesses=last_count, mixedCount=len(mixed), mixedWindowComplete=full_window,
                 baselineCount=len(baseline), baselineApiP95Ms=p95(baseline) if len(baseline) == 50 else None,
                 mixedApiP95Ms=p95(mixed) if full_window else None, verifiedWarmMappings=data.get("warmVerifiedMappings"),
                 junit=dict(passed=0, failed=1, skipped=0), rawReportSha256=hashlib.sha256(raw.read_bytes()).hexdigest())
    fixed = dict(flags=launch["flags"], cpuSet=launch["cpuSet"], images=launch["images"],
                 quotas=data.get("redisQuotaPolicy"), mysqlDurability=data.get("mysqlDurability"), targetsByPartition=None)
    return trial, mixed if full_window else [], baseline, fixed


def pool(trials, mixed, baseline):
    count = len(trials) * TARGETS
    rate = count / sum(row["secondsToAcceptance"]["last"] for row in trials)
    return dict(measured=count, warm=WARM*len(trials), realtime=len(mixed)+len(baseline), rate=rate,
                  baselineApiP95Ms=p95(baseline), mixedApiP95Ms=p95(mixed), mixedCount=len(mixed),
                  pass100AndApi50=sum(r["perSecond"] > 100 and r["mixedApiP95Ms"] <= 50 for r in trials),
                  passMillion20Pace=sum(r["secondsToAcceptance"]["last"] <= 12 for r in trials),
                  meanStageMs={s:sum(r["httpTiming"][s]["count"] * r["httpTiming"][s]["meanMs"] for r in trials)/count for s in STAGES})


def main():
    if not __debug__:
        raise RuntimeError("Verification requires Python assertions")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("runs", type=Path)
    parser.add_argument("runtime", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    trials, mixed, baseline = [], [], []
    fixed = None
    for i in (1, 2):
        trial, latency, idle_latency, setup = audit(args.runs / f"{i:02}-4cpu-2x2-warm-http")
        if fixed is not None:
            assert fixed == setup
        fixed = setup
        trials.append(trial)
        mixed.extend(latency)
        baseline.extend(idle_latency)
    pooled = pool(trials, mixed, baseline)
    evidence = dict(environment=read(args.runs/"environment.json"), runtime=binary_manifest(args.runtime),
                    setup=fixed, trials=trials, pooled=pooled)
    args.output.write_text(json.dumps(evidence, indent=2, allow_nan=False) + "\n")


if __name__ == "__main__":
    main()
