"""Verify scheduled campaign comparisons of target discovery and resolution."""

import argparse
from datetime import datetime
import hashlib
import json
from pathlib import Path

from scripts.run_shared_cpu_comparison import CAMPAIGN_PRELOAD_DISCOVERY_DELAY

from .compare_campaign_http_concurrency import measured_http_worker
from .summarize_campaign_processes import read
from .verify_unforced_campaign import summarize


PRELOAD_FLAG = "-Dapp.worker.campaign-preload-enabled=true"
METRICS = {"lookups", "hits", "reads", "loadedChunks", "failures"}
PRELOAD_CHUNK_LIMIT = 200  # CampaignTargetPreloader caps each worker's copy at 20,000 targets.
DISCOVERY_FORWARD = (("01-discovery-2s", 2000), ("02-discovery-10s", 10000))
DISCOVERY_REVERSE = (("03-discovery-10s", 10000), ("04-discovery-2s", 2000))


def preload_reads(report, warm, active):
    workers = {}
    chunks = min(report["verifiedMeasuredChunkRoutes"], PRELOAD_CHUNK_LIMIT)
    for role, before in warm.items():
        since_snapshot = active[role]
        assert before["loadedChunks"] in (0, chunks) and before["loadedChunks"] + since_snapshot["loadedChunks"] == chunks
        # Only the measured campaign is scheduled. Each worker loaded its capped copy once.
        loads_before = int(before["loadedChunks"] == chunks)
        discovery_before = before["reads"] - loads_before
        discovery_after = since_snapshot["reads"] - (1 - loads_before)
        assert min(discovery_before, discovery_after) >= 0
        workers[role] = {
            "targetLoads": 1,
            "discoveryBeforeSnapshot": discovery_before,
            "discoveryAfterSnapshot": discovery_after,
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


def trial(directory, runtime, enabled, *, explain_reads=False, discovery_delay_ms=None, expected_targets=10_000):
    (case,) = directory.glob("01-*")
    (raw,) = (case / "reports").rglob("result.json")
    report, launch, storage = (read(path) for path in (raw, case / "launch.json", case / "storage.json"))
    proof = summarize(case, runtime)
    assert proof == read(directory / "summary.json")
    assert proof["measured"] == expected_targets and proof["campaignRequestPartitions"] == proof["consumers"] == 4
    assert proof["cpuSet"] == "0-3" and proof["lag"] == 0 and len(proof["partitionOffsets"]) == 19
    assert storage["layout"] == storage["h2"]["dockerMount"] == storage["mysql"]["dockerMount"] == "volume"
    assert storage["h2"]["device"] == storage["mysql"]["device"]
    flags = {}
    expected_delay = [] if discovery_delay_ms is None else [CAMPAIGN_PRELOAD_DISCOVERY_DELAY + str(discovery_delay_ms)]
    for field in ("flags", "peerExperimentFlags"):
        original = launch[field]
        assert original.count(PRELOAD_FLAG) == int(enabled)
        assert [option for option in original if option.startswith(CAMPAIGN_PRELOAD_DISCOVERY_DELAY)] == expected_delay
        flags[field] = [option for option in original if option != PRELOAD_FLAG and option not in expected_delay]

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
    chunks = report["verifiedMeasuredChunkRoutes"]
    if enabled:
        assert start["loadedChunks"] + measured["loadedChunks"] >= min(chunks, PRELOAD_CHUNK_LIMIT) and measured["hits"] > 0
    else:
        assert measured["lookups"] >= chunks
        assert all(start[k] == measured[k] == 0 for k in METRICS - {"lookups"})
    assert measured["lookups"] + measured["hits"] >= chunks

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
    if discovery_delay_ms is not None:
        run["discoveryDelayMs"] = discovery_delay_ms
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


def discovery_trials(root, runtime, order):
    first_label, _ = order[0]
    docker = read(root / f"benchmark-{first_label}-status.json")
    assert docker["results"] == [{"label": label, "exitCode": 0} for label, _ in order]
    assert docker["dockerBefore"] == docker["dockerAfter"]
    (settings, first), (other_settings, second) = (
        trial(root / label, runtime, True, explain_reads=True, discovery_delay_ms=delay)
        for label, delay in order
    )
    assert settings == other_settings
    assert datetime.fromisoformat(first["finishedUtc"]) <= datetime.fromisoformat(second["startedUtc"])
    return settings, [first, second], docker["dockerAfter"]


def discovery_difference(run, reference):
    reads, reference_reads = (row["preloaderReads"] for row in (run, reference))
    return {
        **difference(run, reference),
        **{key: reads[key] - reference_reads[key] for key in ("total", "discoveryQueries", "targetLoadQueries")},
    }


def compare_discovery(root, runtime, reference):
    settings, runs, docker = discovery_trials(root, runtime, DISCOVERY_FORWARD)
    previous_delay, changed_delay = runs
    reference_settings = read(reference)["conditions"]
    runtime_comparison = read(root / "runtime-comparison.json")
    assert runtime_comparison["previous"] == reference_settings["runtime"]
    assert runtime_comparison["measured"] == settings["runtime"]
    assert {k: v for k, v in reference_settings.items() if k != "runtime"} == {
        k: v for k, v in settings.items() if k != "runtime"
    }
    assert reference_settings["runtime"]["lib"] == settings["runtime"]["lib"]
    (updated_class,) = runtime_comparison["changedClasses"]
    assert updated_class == "dev/jinhyeon/notificationlab/worker/CampaignTargetPreloader.class"
    digests = runtime_comparison["changedClasses"][updated_class]
    assert digests["old"] != digests["new"] == hashlib.sha256((runtime / "classes" / updated_class).read_bytes()).hexdigest()
    return {
        "conditions": settings, "runs": runs, "docker": docker,
        "reference": {"report": reference.name, "sha256": hashlib.sha256(reference.read_bytes()).hexdigest(),
                      "runtime": runtime_comparison},
        "counterWindow": "Combined campaign worker counters from startup through final reconciliation",
        "changedMinusPrevious": discovery_difference(changed_delay, previous_delay),
    }


def compare_discovery_reverse(root, runtime, forward_reference):
    published = read(forward_reference)
    forward_settings, forward_runs, forward_docker = discovery_trials(root, runtime, DISCOVERY_FORWARD)
    assert forward_runs == published["runs"] and forward_docker == published["docker"]
    forward_2s, forward_10s = forward_runs
    settings, runs, docker = discovery_trials(root, runtime, DISCOVERY_REVERSE)
    assert settings == forward_settings == published["conditions"]
    reverse_10s, reverse_2s = runs
    assert datetime.fromisoformat(forward_10s["finishedUtc"]) <= datetime.fromisoformat(reverse_10s["startedUtc"])
    forward_delta = discovery_difference(forward_10s, forward_2s)
    assert forward_delta == published["changedMinusPrevious"]
    return {
        "conditions": settings, "runs": runs, "docker": docker,
        "counterWindow": published["counterWindow"],
        "changedMinusPrevious": discovery_difference(reverse_10s, reverse_2s),
        "forwardComparison": {
            "reference": forward_reference.name,
            "referenceSha256": hashlib.sha256(forward_reference.read_bytes()).hexdigest(),
            "changedMinusPrevious": forward_delta,
            "reverseMinusForward": {
                "2s": discovery_difference(reverse_2s, forward_2s),
                "10s": discovery_difference(reverse_10s, forward_10s),
            },
        },
    }


def verify_preload_100k(directory, runtime, reference):
    docker = read(directory.parent / f"benchmark-{directory.name}-status.json")
    assert docker["results"] == [{"label": directory.name, "exitCode": 0}]
    assert docker["dockerBefore"] == docker["dockerAfter"]
    settings, run = trial(
        directory, runtime, True, explain_reads=True, discovery_delay_ms=10000, expected_targets=100_000,
    )
    expected = read(reference)["conditions"]
    assert settings.keys() == expected.keys()
    workload_flags = (
        "-Dcampaign.delivery.load=true", "-Dcampaign.delivery.targets=100000", "-Dcampaign.delivery.precheck100k=true",
    )
    reference_workload = ("-Dcampaign.delivery.load=false", "-Dcampaign.delivery.targets=10000")
    for key in ("flags", "peerExperimentFlags"):
        assert all(settings[key].count(flag) == 1 for flag in workload_flags)
        assert all(expected[key].count(flag) == 1 for flag in reference_workload)
        assert [flag for flag in settings[key] if flag not in workload_flags] == [
            flag for flag in expected[key] if flag not in reference_workload
        ]
    assert {k: v for k, v in settings.items() if k not in ("flags", "peerExperimentFlags")} == {
        k: v for k, v in expected.items() if k not in ("flags", "peerExperimentFlags")
    }
    last_met = run["acceptanceMs"]["last"] <= 120_000
    p95_met = run["realtimeApi"]["p95"] <= 50
    return {
        "conditions": settings,
        "reference": {"report": reference.name, "sha256": hashlib.sha256(reference.read_bytes()).hexdigest()},
        "run": run,
        "docker": docker["dockerAfter"],
        "targets": {"measured": 100_000, "preloadPerWorkerCap": PRELOAD_CHUNK_LIMIT * 100},
        "goals": {
            "lastAcceptanceLimitMs": 120_000,
            "realtimeP95LimitMs": 50,
            "lastAcceptanceMet": last_met,
            "realtimeP95Met": p95_met,
            "bothMet": last_met and p95_met,
        },
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for arg in ("root", "runtime", "output"):
        parser.add_argument(arg, type=Path)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--reverse-of", type=Path, help="Published forward evidence to compare with the reverse pair")
    mode.add_argument("--discovery-against", type=Path, help="Published evidence pinning the discovery comparison setup")
    mode.add_argument("--discovery-reverse-of", type=Path, help="Published discovery forward comparison to verify against")
    mode.add_argument("--preload-100k-against", type=Path, help="Published 10k report pinning the single 100k run's setup")
    args = parser.parse_args()
    if args.preload_100k_against is not None:
        result = verify_preload_100k(args.root, args.runtime, args.preload_100k_against)
    elif args.discovery_reverse_of is not None:
        result = compare_discovery_reverse(args.root, args.runtime, args.discovery_reverse_of)
    elif args.discovery_against is not None:
        result = compare_discovery(args.root, args.runtime, args.discovery_against)
    else:
        result = compare(args.root, args.runtime, reverse_of=args.reverse_of)
    args.output.write_text(json.dumps(result, indent=2, allow_nan=False) + "\n")
