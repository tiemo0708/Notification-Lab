"""Verify a paired scheduled campaign using the database and preloaded target paths."""

import argparse
from datetime import datetime
import json
from pathlib import Path

from .compare_campaign_http_concurrency import measured_http_worker
from .summarize_campaign_processes import read
from .verify_unforced_campaign import summarize


PRELOAD_FLAG = "-Dapp.worker.campaign-preload-enabled=true"
METRICS = {"lookups", "hits", "reads", "loadedChunks", "failures"}


def trial(directory, runtime, enabled):
    (case,) = directory.glob("01-*")
    (raw,) = (case / "reports").rglob("result.json")
    report, launch, storage = (read(path) for path in (raw, case / "launch.json", case / "storage.json"))
    proof = summarize(case, runtime)
    assert proof == read(directory / "summary.json")
    assert proof["measured"] == 10_000 and proof["campaignRequestPartitions"] == proof["consumers"] == 4
    assert proof["cpuSet"] == "0-3" and proof["lag"] == 0 and len(proof["partitionOffsets"]) == 19
    assert storage["layout"] == storage["h2"]["dockerMount"] == storage["mysql"]["dockerMount"] == "volume"
    assert storage["h2"]["device"] == storage["mysql"]["device"]
    flags = {}
    for field in ("flags", "peerExperimentFlags"):
        original = launch[field]
        assert original.count(PRELOAD_FLAG) == int(enabled)
        flags[field] = [option for option in original if option != PRELOAD_FLAG]

    before, after = report["workerBefore"], report["retryEvidence"]["workers"]
    warm, active = {}, {}
    for role, worker in after.items():
        measured_http_worker(before[role], worker, 2)
        warm[role] = before[role]["chunkPreload"]
        last = worker["chunkPreload"]
        assert set(warm[role]) == set(last) == METRICS
        active[role] = {metric: last[metric] - warm[role][metric] for metric in METRICS}
        assert min(active[role].values()) >= 0
    start = {metric: sum(worker[metric] for worker in warm.values()) for metric in sorted(METRICS)}
    measured = {metric: sum(worker[metric] for worker in active.values()) for metric in sorted(METRICS)}
    assert start["failures"] == measured["failures"] == 0
    if enabled:
        assert start["loadedChunks"] >= proof["measured"] // 100 and measured["hits"] > 0
    else:
        assert measured["lookups"] >= proof["measured"] // 100
        assert all(start[k] == measured[k] == 0 for k in METRICS - {"lookups"})
    assert measured["lookups"] + measured["hits"] >= proof["measured"] // 100

    deliveries, mock = proof["deliveries"], proof["mockStats"]
    conditions = {
        **flags,
        "environment": read(directory / "environment.json"),
        "cpuSet": proof["cpuSet"],
        "mysqlDurability": report["mysqlDurability"],
        "mysqlOptions": launch["mysqlOptions"],
        "runtime": proof["runtime"],
        "campaignProfile": proof["profile"],
        "mock": proof["mockConfiguration"],
        "quota": report["redisQuotaPolicy"],
        "storage": {role: storage[role]["filesystem"] for role in ("h2", "mysql")},
    }
    return conditions, {
        "mode": "preload" if enabled else "database",
        "startedUtc": proof["startedUtc"], "finishedUtc": proof["finishedUtc"],
        "acceptanceMs": proof["acceptanceMs"], "acceptedPerSecond": proof["acceptedPerSecond"],
        "realtimeApi": proof["mixedRealtimeApi"],
        "preparationCounters": start, "measuredCounters": measured, "workersMeasuredCounters": active,
        "integrity": {
            "campaignAccepted": proof["httpAudit"]["uniqueCampaign"],
            "missing": proof["measured"] - proof["httpAudit"]["uniqueCampaign"],
            "duplicateAcceptances": mock["storedAcceptances"] - deliveries["matchedReceipts"],
            "matchedReceipts": deliveries["matchedReceipts"],
            "extraAttempts": deliveries["attempts"] - deliveries["matchedReceipts"],
            "idempotencyReplays": mock["idempotencyReplays"], "lag": proof["lag"],
            "dlq": proof["campaignOffsets"]["dlq"] + proof["realtimeOffsets"]["dlq"],
            "partitions": len(proof["partitionOffsets"]), "junit": proof["junit"],
        },
        "rawReportSha256": proof["rawReportSha256"], "checkpointSha256": proof["checkpointSha256"],
    }


def compare(root, runtime):
    docker = read(root / "benchmark-01-database-status.json")
    assert docker["results"] == [{"label": label, "exitCode": 0} for label in ("01-database", "02-preload")]
    assert docker["dockerBefore"] == docker["dockerAfter"]
    database_settings, database = trial(root / "01-database", runtime, False)
    preload_settings, preload = trial(root / "02-preload", runtime, True)
    assert database_settings == preload_settings
    assert datetime.fromisoformat(database["finishedUtc"]) <= datetime.fromisoformat(preload["startedUtc"])
    return {
        "conditions": database_settings, "runs": [database, preload], "docker": docker["dockerAfter"],
        "counterWindows": {
            "preparationCounters": "Cumulative worker counters through the post-warmup, pre-dispatch snapshot",
            "measuredCounters": "Worker counter differences from that snapshot through final reconciliation, "
                                "including any scheduler wait before dispatch",
            "lookupsAndHits": "Chunk resolution only, excluding live claims and writes",
            "reads": "Preloader discovery and membership queries only",
        },
        "preloadMinusDatabase": {
            "dispatchChunkQueries": preload["measuredCounters"]["lookups"] - database["measuredCounters"]["lookups"],
            "lastAcceptanceMs": preload["acceptanceMs"]["last"] - database["acceptanceMs"]["last"],
            "realtimeP95Ms": preload["realtimeApi"]["p95"] - database["realtimeApi"]["p95"],
        },
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for arg in ("root", "runtime", "output"):
        parser.add_argument(arg, type=Path)
    args = parser.parse_args()
    args.output.write_text(json.dumps(compare(args.root, args.runtime), indent=2, allow_nan=False) + "\n")
