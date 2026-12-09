"""Verify a paired scheduled campaign using the database and preloaded target paths."""

import argparse
from datetime import datetime
import hashlib
import json
from pathlib import Path

from .compare_campaign_http_concurrency import measured_http_worker
from .summarize_campaign_processes import read
from .verify_unforced_campaign import summarize


PRELOAD_FLAG = "-Dapp.worker.campaign-preload-enabled=true"
METRICS = {"lookups", "hits", "reads", "loadedChunks", "failures"}


def preload_reads(report, warm, active):
    workers = {}
    chunks = report["verifiedMeasuredChunkRoutes"]
    for role, before in warm.items():
        since_snapshot = active[role]
        assert before["loadedChunks"] == chunks and since_snapshot["loadedChunks"] == 0 and before["reads"] >= 1
        # Only the measured campaign is scheduled. Each worker loaded all its chunks before the snapshot.
        workers[role] = {
            "targetLoads": 1,
            "discoveryBeforeSnapshot": before["reads"] - 1,
            "discoveryAfterSnapshot": since_snapshot["reads"],
        }
    discovery = sum(row["discoveryBeforeSnapshot"] + row["discoveryAfterSnapshot"] for row in workers.values())
    target_loads = sum(row["targetLoads"] for row in workers.values())
    return {
        "method": "Subtract one proven target load per worker from the shared discovery and target read counter",
        "total": discovery + target_loads,
        "discoveryQueries": discovery,
        "targetLoadQueries": target_loads,
        "workers": workers,
        "scheduledUtc": report["scheduledAtUtc"],
        "warmCompletedUtc": report["warmCompletedUtc"],
        "baselineCompletedUtc": report["baselineCompletedUtc"],
    }


def trial(directory, runtime, enabled, *, explain_reads=False):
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
        active[role] = {metric: last[metric] - warm[role][metric] for metric in sorted(METRICS)}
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
    run = {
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
    if explain_reads:
        assert enabled
        run["preloaderReads"] = preload_reads(report, warm, active)
    return conditions, run


def difference(run, reference):
    return {
        "dispatchChunkQueries": run["measuredCounters"]["lookups"] - reference["measuredCounters"]["lookups"],
        "lastAcceptanceMs": run["acceptanceMs"]["last"] - reference["acceptanceMs"]["last"],
        "realtimeP95Ms": run["realtimeApi"]["p95"] - reference["realtimeApi"]["p95"],
    }


def compare(root, runtime, *, reverse_of=None):
    order = [("01-database", False), ("02-preload", True)]
    if reverse_of is not None:
        order = [("03-preload", True), ("04-database", False)]
    docker = read(root / f"benchmark-{order[0][0]}-status.json")
    assert docker["results"] == [{"label": label, "exitCode": 0} for label, _ in order]
    assert docker["dockerBefore"] == docker["dockerAfter"]
    (settings, first), (other_settings, second) = (
        trial(root / label, runtime, enabled, explain_reads=reverse_of is not None and enabled)
        for label, enabled in order
    )
    assert settings == other_settings
    assert datetime.fromisoformat(first["finishedUtc"]) <= datetime.fromisoformat(second["startedUtc"])
    by_mode = {run["mode"]: run for run in (first, second)}
    result = {
        "conditions": settings, "runs": [first, second], "docker": docker["dockerAfter"],
        "counterWindows": {
            "preparationCounters": "Cumulative worker counters through the post-warmup, pre-dispatch snapshot",
            "measuredCounters": "Worker counter differences from that snapshot through final reconciliation, "
                                "including any scheduler wait before dispatch",
            "lookupsAndHits": "Chunk resolution only, excluding live claims and writes",
            "reads": "Preloader discovery and membership queries only",
        },
        "preloadMinusDatabase": difference(by_mode["preload"], by_mode["database"]),
    }
    if reverse_of is not None:
        previous = read(reverse_of)
        assert settings == previous["conditions"]
        assert [run["mode"] for run in previous["runs"]] == ["database", "preload"]
        previous_database, previous_preload = previous["runs"]
        original_settings, original_preload = trial(root / "02-preload", runtime, True, explain_reads=True)
        reads = original_preload.pop("preloaderReads")
        assert settings == original_settings and original_preload == previous_preload
        assert datetime.fromisoformat(previous_preload["finishedUtc"]) <= datetime.fromisoformat(first["startedUtc"])
        result["forwardComparison"] = {
            "reference": reverse_of.name,
            "referenceSha256": hashlib.sha256(reverse_of.read_bytes()).hexdigest(),
            "forwardPreloaderReads": reads,
            "reverseMinusForward": {
                "database": difference(by_mode["database"], previous_database),
                "preload": difference(by_mode["preload"], previous_preload),
            },
        }
    return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for arg in ("root", "runtime", "output"):
        parser.add_argument(arg, type=Path)
    parser.add_argument("--reverse-of", type=Path, help="Published forward evidence to compare with the reverse pair")
    args = parser.parse_args()
    result = compare(args.root, args.runtime, reverse_of=args.reverse_of)
    args.output.write_text(json.dumps(result, indent=2, allow_nan=False) + "\n")
