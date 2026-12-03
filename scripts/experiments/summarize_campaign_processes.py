"""Reconcile the two-process 10k pilot and aggregate the four predeclared trials."""
import argparse
import hashlib
import json
import math
import re
from pathlib import Path

ORDER = (2, 3, 3, 2)
WORKERS = ("campaign-a", "campaign-b")
QUOTA = ("allowed", "limited", "unavailable")
STAGES = ("worker.claim.initial", "worker.claim.admitted", "worker.provider", "worker.complete")


def read(path):
    return json.loads(path.read_bytes())


def p95(values):
    return sorted(values)[math.ceil(0.95 * len(values)) - 1]


def audit(folder, per_process):
    if not __debug__:
        raise RuntimeError("Run the verifier with Python assertions enabled")
    raw, = folder.rglob("result.json")
    data = read(raw)
    launch, finish = read(folder / "launch.json"), read(folder / "finish.json")
    assert finish["exitCode"] == 0 and not finish["oomKilled"] and data["result"] == "PASS"
    console = (folder / "console.log").read_text()
    for status, count in (("found", 1), ("started", 1), ("successful", 1), ("failed", 0), ("aborted", 0), ("skipped", 0)):
        assert re.search(r"\[\s*" + str(count) + r" tests " + status + r"\s*\]", console), status
    assert data["preparedAtUtc"] < data["scheduledAtUtc"] < data["finishedAtUtc"]
    assert data["workerProcesses"] == 2 and data["workerProcessesExitedCleanly"]
    assert data["consumersPerWorkerProcess"] == per_process and data["totalCampaignConsumers"] == 2 * per_process
    assert data["requestedMaxCampaignSuccessesPerCommit"] == 5 and data["campaignPartitionRouting"] == "default-key-hash"
    assert data["campaignProfile"] == "campaign-flexible" and data["campaignRelayInstances"] == 1
    assert data["realtimeDatabaseLayout"] == "SHARED_INSTANCE"
    assert data["sharedCpuConfiguration"]["processAffinity"] == launch["cpuSet"] == "0-3"
    for role in ("app", "mysql", "kafka", "redis"):
        assert data["sharedCpuConfiguration"][role]["effectiveCpuList"] == "0-3"
    policy = data["redisQuotaPolicy"]
    assert policy == dict(totalRate=1800, totalBurst=100, campaignRate=1000, campaignBurst=20,
                          realtimeRate=800, realtimeBurst=80)
    ownership = data["ownershipBefore"]
    assert ownership == data["ownershipAfter"]
    members = ownership["requests"]
    assert len(members) == 2 * per_process and set(members) == set(ownership["retries"])
    assert sorted(p for parts in members.values() for p in parts) == list(range(6))
    assert sorted(p for parts in ownership["retries"].values() for p in parts) == list(range(3))
    assert all(1 <= len(parts) <= math.ceil(6 / len(members)) for parts in members.values())
    partitions = {v["partition"]: v for v in data["campaignAcceptanceByPartition"]}
    assert sorted(partitions) == list(range(6))
    assert sum(row["targets"] for row in partitions.values()) == data["targets"] == 10000
    before, after = data["workerBefore"], data["workerAfter"]
    assert set(before) == set(after) == set(WORKERS)
    assert len({data["coordinatorPid"], *(state["pid"] for state in after.values())}) == 3
    workers = {}
    for name in WORKERS:
        a, b = before[name], after[name]
        assert a["pid"] == b["pid"] and a["settings"] == b["settings"]
        assert b["settings"] == dict(consumers=per_process, activeLimit=per_process, httpConnections=4,
                                      redisConnections=4, cpuList="0-3", group="partition-pilot-worker.campaign",
                                      ackMode="RECORD", relayEnabled=False, workerDbTiming=True)
        own = {k: v for k, v in members.items() if k.startswith(name + "-")}
        assert len(own) == per_process
        expected = sum(partitions[p]["targets"] for ps in own.values() for p in ps)
        assert a["completed"] == a["quota"]["allowed"] == 0
        assert b["completed"] == b["quota"]["allowed"] == b["stages"]["worker.provider"]["count"] == expected
        claims = b["claimCommitsBySize"]
        results = b["resultCommits"]
        assert sum(int(k) * v for k, v in claims.items()) == expected
        assert sum(int(k) * v for k, v in results["commitsBySize"].items()) == results["verifiedSuccessResults"] == expected
        assert sum(results["commitsBySize"].values()) == results["total"]
        quota = {k: b["quota"][k] - a["quota"][k] for k in QUOTA}
        for key in ("pauses", "resumes"):
            quota[key] = b["quota"]["quota"][key] - a["quota"]["quota"][key]
        assert quota["pauses"] == quota["resumes"] and 0 <= quota["pauses"] <= quota["limited"]
        assert a["quota"]["pendingQuotaPauses"] == b["quota"]["pendingQuotaPauses"] == 0
        workers[name] = dict(completed=expected, requestAssignments=own, quota=quota,
                             claimCommits=sum(claims.values()), resultCommits=results["total"],
                             stageTotalsMs={k:b["stages"][k]["totalMs"] for k in STAGES})
    acceptance = data["mockAcceptanceElapsedMs"]
    seconds = {k: acceptance[k] / 1000 for k in ("first", "p95", "last")}
    assert 0 < seconds["first"] <= seconds["p95"] <= seconds["last"] and acceptance["p95Target"] == 9500
    assert seconds["last"] == max(p["lastMs"] for p in partitions.values()) / 1000
    rows = data["apiRequestTiming"]["rows"]
    mixed = [v["clientMillis"] for v in rows if v["window"] == "MIXED"]
    baseline = [v["clientMillis"] for v in rows if v["window"] == "BASELINE"]
    assert p95(baseline) == data["baselineApiLatencyMs"]["p95"]
    assert len(baseline) == 50 and len(mixed) == data["mixedProbes"] and data["mixedApiLatencyMs"]["p95"] == p95(mixed)
    rt = len(baseline) + len(mixed)
    assert data["realtimeQuotaBefore"]["allowed"] == 50 and data["realtimeQuotaAfter"]["allowed"] == rt
    assert data["verifiedCampaignDbAccepted"] == data["verifiedTargetMappings"] == 10000
    assert data["verifiedRealtimeDbAccepted"] == rt
    assert data["httpAudit"] == dict(uniqueCampaign=10000, uniqueRealtime=rt, duplicates=0, invalid=0)
    mock = data["mockStats"]
    assert mock["requests"] == mock["accepted"] == mock["storedAcceptances"] == 10000 + rt
    assert all(mock[k] == 0 for k in ("idempotencyReplays","rateLimited","serverErrors","busy","permanentFailures","active"))
    offsets = data["campaignOffsets"] + data["realtimeOffsets"]
    assert len(offsets) == len({(o["topic"], o["partition"]) for o in offsets}) == 21
    assert all(o["end"] == o["committed"] for o in offsets)
    assert all(o["end"] == 0 for o in offsets if ".retry" in o["topic"] or ".dlq" in o["topic"])
    assert sum(o["end"] for o in data["campaignOffsets"]) == data["campaignRequestRecords"] == 100
    assert sum(o["end"] for o in data["realtimeOffsets"]) == rt
    samples = data["samples"]
    assert len(samples) >= 2 and samples[-1]["campaignCompleted"] == 10000
    first, last = samples[0], samples[-1]
    ticks = [b - a for a,b in zip(first["sharedCpu"]["selectedCpuTicks"],last["sharedCpu"]["selectedCpuTicks"],strict=True)]
    assert sum(ticks) > 0 and all(t >= 0 for t in ticks)
    waits = {k:last["mysqlCgroupCounters"][k] - first["mysqlCgroupCounters"][k] for k in ("nr_periods","nr_throttled","oom_kill")}
    assert waits["oom_kill"] == 0
    result = dict(name=folder.name, totalConsumers=2 * per_process, workerProcesses=2, consumersPerProcess=per_process,
                  workers=workers, ownership=ownership, ownershipMatchesAfter=True, workerProcessesExitedCleanly=True,
                  scheduledUtc=data["scheduledAtUtc"], preparedUtc=data["preparedAtUtc"], partitionMilestones=list(partitions.values()),
                  secondsToAcceptance=seconds, perSecond=10000/seconds["last"], realtimeMixedCount=len(mixed),
                  realtimeApiP95Ms=p95(mixed), baselineApiP95Ms=p95(baseline), runtimeCpuTicks=ticks, mysqlQuotaPeriods=waits,
                  cpuSampleSeconds=last["seconds"] - first["seconds"],
                  cpuPressureSomeUs={role: last["sharedCpu"]["cpuPressureSomeUs"][role] - first["sharedCpu"]["cpuPressureSomeUs"][role]
                                     for role in ("app", "mysql", "kafka", "redis")},
                  maxActiveMock=mock["maxActive"], verified=dict(targetMappings=10000, uniqueCampaign=10000, uniqueRealtime=rt,
                  missing=0, duplicates=0, idempotencyReplays=0, retryAndDlqRecords=0, partitionsAtEnd=21),
                  junit=dict(passed=1, failed=0, skipped=0), rawReportSha256=hashlib.sha256(raw.read_bytes()).hexdigest())
    fixed = dict(policy=policy, cpu=data["sharedCpuConfiguration"], mysql=data["mysqlDurability"], images=launch["images"],
                 infra=data["infra"], java=data["java"], os=data["os"], fixture="scheduled, synthetic, HTTP Mock 202",
                 flags=[f for f in launch["flags"] if not f.startswith("-Dcampaign.delivery.campaignConsumers=")],
                 targetsByPartition={p:v["targets"] for p,v in partitions.items()})
    result["targetsPerConsumer"] = {name: sum(partitions[p]["targets"] for p in owned)
                                    for name, owned in members.items()}
    result["secondsBetweenLastTwoPartitions"] = (seconds["last"] -
            sorted(p["lastMs"] for p in partitions.values())[-2] / 1000)
    return result, mixed, baseline, fixed


def summarize(root):
    cases, latencies, baselines, fixed = [], {}, {}, None
    for i, value in enumerate(ORDER, start=1):
        row, lat, baseline, setup = audit(root / f"{i:02}-4cpu-2x{value}", value)
        if fixed is None:
            fixed = setup
        assert fixed == setup
        cases.append(row)
        latencies.setdefault(2 * value, []).extend(lat)
        baselines.setdefault(2 * value, []).extend(baseline)
    pools = {}
    for consumers, lat in latencies.items():
        rows = [r for r in cases if r["totalConsumers"] == consumers]
        elapsed = sum(r["secondsToAcceptance"]["last"] for r in rows)
        workers = [worker for row in rows for worker in row["workers"].values()]
        ticks = [sum(vals) for vals in zip(*(r["runtimeCpuTicks"] for r in rows), strict=True)]
        sample_seconds = sum(r["cpuSampleSeconds"] for r in rows)
        pools[consumers] = dict(campaigns=20000, totalLastSeconds=elapsed, perSecond=20000/elapsed,
                mixedProbes=len(lat), realtimeApiP95Ms=p95(lat), baselineProbes=len(baselines[consumers]),
                baselineApiP95Ms=p95(baselines[consumers]), realtime=sum(r["verified"]["uniqueRealtime"] for r in rows),
                permits=sum(w["quota"]["allowed"] for w in workers), denials=sum(w["quota"]["limited"] for w in workers),
                quotaPauses=sum(w["quota"]["pauses"] for w in workers), redisUnavailable=sum(w["quota"]["unavailable"] for w in workers),
                stageMsPerTarget={s:sum(w["stageTotalsMs"][s] for w in workers)/20000 for s in STAGES},
                cpuBusyPercent=100*(sum(ticks)-ticks[3]-ticks[4])/sum(ticks),
                cpuPressureSomePercent={role:100 * sum(r["cpuPressureSomeUs"][role] for r in rows) / (sample_seconds * 1e6)
                                        for role in ("app", "mysql", "kafka", "redis")},
                pass100AndApi50=sum(r["perSecond"]>100 and r["realtimeApiP95Ms"]<=50 for r in rows),
                passMillion20PaceOn10k=sum(r["secondsToAcceptance"]["last"]<=12 for r in rows))
    return dict(order=[2*v for v in ORDER], targetsPerTrial=10000, fixed=fixed, trials=cases, pooled=pools,
                changePercent=(pools[6]["perSecond"]/pools[4]["perSecond"]-1)*100,
                millionIn20MinutesRequiredPerSecond=1_000_000/1200,
                timing="Scheduled instant to unique HTTP Mock 202 response completion; pooled rate is 20k / sum(last seconds); realtime p95 uses the individual mixed API requests.")


def binary_manifest(runtime):
    groups = {}
    # A deterministic digest over relative names and file hashes, independent of checkout location and mtimes.
    for name, pattern in (("lib", "*.jar"), ("classes", "**/*.class")):
        directory = runtime / name
        files = sorted(directory.glob(pattern))
        if not files:
            raise ValueError(f"No {pattern} in {directory}")
        digest = hashlib.sha256()
        for path in files:
            digest.update(path.relative_to(directory).as_posix().encode() + b"\0")
            digest.update(hashlib.sha256(path.read_bytes()).digest())
        groups[name] = dict(files=len(files), sha256=digest.hexdigest())
    return groups


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("runs", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--runtime", type=Path, help="Record hashes for the exact JAR and class inputs")
    args = parser.parse_args()
    result = summarize(args.runs)
    if args.runtime:
        result["runtimeManifest"] = binary_manifest(args.runtime)
    args.output.write_text(json.dumps(result, indent=2, ensure_ascii=False, allow_nan=False) + "\n")
