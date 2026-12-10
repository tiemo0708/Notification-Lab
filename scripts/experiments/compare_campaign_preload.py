"""Verify scheduled campaign comparisons of target discovery and resolution."""

import argparse
from datetime import datetime
import hashlib
import json
from pathlib import Path
from uuid import UUID

from scripts.run_shared_cpu_comparison import CAMPAIGN_PRELOAD_DISCOVERY_DELAY

from .compare_campaign_http_concurrency import measured_http_worker
from .compare_campaign_mock_memory import ORDER as MOCK_MEMORY_ORDER
from .compare_campaign_mock_memory import paired_differences, trial as mock_memory_trial
from .summarize_campaign_processes import binary_manifest, read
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
        measured_http_worker(before[role], worker, 2, result_batch_size=report["requestedMaxCampaignSuccessesPerCommit"],
                             claim_batch_size=report.get("requestedMaxCampaignClaimsPerCommit", 5))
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


def campaign_100k_trial(directory, runtime, enabled):
    docker = read(directory.parent / f"benchmark-{directory.name}-status.json")
    assert docker["results"] == [{"label": directory.name, "exitCode": 0}]
    assert docker["dockerBefore"] == docker["dockerAfter"]
    settings, run = trial(
        directory, runtime, enabled, explain_reads=enabled,
        discovery_delay_ms=10000 if enabled else None, expected_targets=100_000,
    )
    return settings, run, docker["dockerAfter"]


def campaign_goals(run):
    last_met = run["acceptanceMs"]["last"] <= 120_000
    p95_met = run["realtimeApi"]["p95"] <= 50
    return {
        "lastAcceptanceLimitMs": 120_000,
        "realtimeP95LimitMs": 50,
        "lastAcceptanceMet": last_met,
        "realtimeP95Met": p95_met,
        "bothMet": last_met and p95_met,
    }


def verify_preload_100k(directory, runtime, reference):
    settings, run, docker = campaign_100k_trial(directory, runtime, True)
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
    return {
        "conditions": settings,
        "reference": {"report": reference.name, "sha256": hashlib.sha256(reference.read_bytes()).hexdigest()},
        "run": run,
        "docker": docker,
        "targets": {"measured": 100_000, "preloadPerWorkerCap": PRELOAD_CHUNK_LIMIT * 100},
        "goals": campaign_goals(run),
    }


def explain_cache_hits(directory, run, campaign_id_file):
    (case,) = directory.glob("01-*")
    (raw,) = (case / "reports").rglob("result.json")
    report = read(raw)
    assert report["campaignPartitionKeys"] == "same synthetic ID as the shared comparison"
    assert report["campaignRelayInstances"] == report["publishBatchSize"] == 1
    assert report["retryEvidence"]["events"]["repeatedEvents"] == 0
    chunks = report["verifiedMeasuredChunkRoutes"]
    counters = run["measuredCounters"]
    assert counters["hits"] + counters["lookups"] == chunks

    # The published campaign uses Java's name-based UUID and shares one available_at value.
    campaign_id = UUID(campaign_id_file.read_text().strip())
    events = []
    for index in range(chunks):
        key = f"notification-lab:campaign:chunk:v1:{campaign_id}:{100 * index + 1}".encode()
        event_id = UUID(bytes=hashlib.md5(key, usedforsecurity=False).digest(), version=3)
        events.append((event_id, index))
    cached_ranks = [rank for rank, (_, index) in enumerate(sorted(events), 1) if index < PRELOAD_CHUNK_LIMIT]
    samples = report["samples"]
    expiry_seconds = 120  # CampaignTargetPreloader measures retention from the scheduled time.
    before = max((row for row in samples if row["seconds"] < expiry_seconds), key=lambda row: row["seconds"])
    after = min((row for row in samples if row["seconds"] >= expiry_seconds), key=lambda row: row["seconds"])
    return {
        "scheduledCacheExpirySeconds": expiry_seconds,
        "eligibleChunks": PRELOAD_CHUNK_LIMIT,
        "outsideCachedRange": chunks - PRELOAD_CHUNK_LIMIT,
        "eligibleMisses": PRELOAD_CHUNK_LIMIT - counters["hits"],
        "publishOrderReplay": {
            "method": "Event-ID sort compared with completed whole-chunk equivalents around expiry; consumer order is parallel",
            "samples": [{"seconds": sample["seconds"], "completedTargets": sample["campaignCompleted"],
                         "cachedChunksInEquivalentPrefix": sum(rank <= sample["campaignCompleted"] // 100 for rank in cached_ranks)}
                        for sample in (before, after)],
        },
    }


def compare_preload_100k(directory, runtime, reference, campaign_id_file):
    enabled_directory = directory.parent / "01-discovery-10s"
    expected = read(reference)
    previous_settings, previous, previous_docker = campaign_100k_trial(enabled_directory, runtime, True)
    assert (previous_settings, previous, previous_docker) == (expected["conditions"], expected["run"], expected["docker"])
    settings, disabled, docker = campaign_100k_trial(directory, runtime, False)
    assert settings == previous_settings
    assert datetime.fromisoformat(previous["finishedUtc"]) <= datetime.fromisoformat(disabled["startedUtc"])
    disabled["preloaderReads"] = {"total": 0, "discoveryQueries": 0, "targetLoadQueries": 0}
    return {
        "conditions": settings,
        "reference": {"report": reference.name, "sha256": hashlib.sha256(reference.read_bytes()).hexdigest()},
        "runs": [previous, disabled],
        "withoutPreloadMinus10s": discovery_difference(disabled, previous),
        "goals": {"preload10s": campaign_goals(previous), "withoutPreload": campaign_goals(disabled)},
        "cacheHitsDiagnosis": explain_cache_hits(enabled_directory, previous, campaign_id_file),
        "docker": docker,
    }


def outbox_order_difference(run, reference):
    delta = discovery_difference(run, reference)
    delta["cacheHits"] = run["measuredCounters"]["hits"] - reference["measuredCounters"]["hits"]
    delta["combinedDbReads"] = delta["total"] + delta["dispatchChunkQueries"]
    return delta


def compare_outbox_order_100k(directory, runtime, reference):
    published = read(reference)
    expected = published["conditions"]
    previous = published["run"]
    settings, run, docker = campaign_100k_trial(directory, runtime, True)
    assert settings == {**expected, "runtime": settings["runtime"]}
    assert datetime.fromisoformat(previous["finishedUtc"]) <= datetime.fromisoformat(run["startedUtc"])

    comparison = read(directory.parent / "runtime-comparison.json")
    assert comparison["previous"] == expected["runtime"] and comparison["measured"] == settings["runtime"]
    assert comparison["previous"]["lib"] == comparison["measured"]["lib"]
    prefix = "dev/jinhyeon/notificationlab/worker/CampaignTargetPreloader"
    permitted_classes = {prefix + name + ".class" for name in ("", "$PreparedCampaign", "$PreparedTarget", "$UpcomingCampaign")}
    changes = comparison["changedClasses"]
    assert prefix + ".class" in changes and changes.keys() <= permitted_classes
    for path, hashes in changes.items():
        observed = hashlib.sha256((runtime / "classes" / path).read_bytes()).hexdigest()
        assert hashes["old"] != observed == hashes["new"]
    (case,) = directory.glob("01-*")
    (raw,) = (case / "reports").rglob("result.json")
    report = read(raw)
    before, after = report["workerBefore"], report["retryEvidence"]["workers"]
    resolved = run["measuredCounters"]["hits"] + run["measuredCounters"]["lookups"]
    unique = report["verifiedMeasuredChunkRoutes"]
    quota_limited = sum(row["quota"]["limited"] - before[role]["quota"]["limited"] for role, row in after.items())
    return {
        "conditions": settings,
        "reference": {"report": reference.name, "sha256": hashlib.sha256(reference.read_bytes()).hexdigest()},
        "runtimeComparison": comparison,
        "runs": [{"selection": "target-ordinal", **previous}, {"selection": "outbox-order", **run}],
        "outboxOrderMinusTargetOrdinal": outbox_order_difference(run, previous),
        "outboxOrderChunkResolution": {
            "verifiedUniqueChunks": unique,
            "resolutions": resolved,
            "resolutionsAboveUniqueCount": resolved - unique,
            "workerQuotaLimited": quota_limited,
        },
        "goals": {"targetOrdinal": campaign_goals(previous), "outboxOrder": campaign_goals(run)},
        "docker": docker,
    }


def compare_outbox_order_reverse(root, runtime, target_ordinal_runtime, forward_reference):
    published = read(forward_reference)
    original_reference = forward_reference.with_name(published["reference"]["report"])
    forward = compare_outbox_order_100k(root / "01-outbox-order-10s", runtime, original_reference)
    assert forward == published
    forward_target, forward_outbox = forward["runs"]

    settings, outbox, outbox_docker = campaign_100k_trial(root / "02-outbox-order-reverse", runtime, True)
    target_settings, target, target_docker = campaign_100k_trial(
        root / "03-target-ordinal-reverse", target_ordinal_runtime, True,
    )
    assert settings == forward["conditions"]
    assert target_settings == {**settings, "runtime": forward["runtimeComparison"]["previous"]}
    for earlier, later in ((forward_outbox, outbox), (outbox, target)):
        assert datetime.fromisoformat(earlier["finishedUtc"]) <= datetime.fromisoformat(later["startedUtc"])

    return {
        "conditions": settings,
        "runtimeComparison": forward["runtimeComparison"],
        "runs": [{"selection": "outbox-order", **outbox}, {"selection": "target-ordinal", **target}],
        "outboxOrderMinusTargetOrdinal": outbox_order_difference(outbox, target),
        "goals": {"outboxOrder": campaign_goals(outbox), "targetOrdinal": campaign_goals(target)},
        "forwardComparison": {
            "reference": forward_reference.name,
            "referenceSha256": hashlib.sha256(forward_reference.read_bytes()).hexdigest(),
            "outboxOrderMinusTargetOrdinal": forward["outboxOrderMinusTargetOrdinal"],
            "reverseMinusForward": {
                "outboxOrder": outbox_order_difference(outbox, forward_outbox),
                "targetOrdinal": outbox_order_difference(target, forward_target),
            },
        },
        "docker": {"outboxOrder": outbox_docker, "targetOrdinal": target_docker},
    }


def compare_outbox_mock_memory(root, runtime, reference):
    if not __debug__:
        raise RuntimeError("Evidence verification requires Python assertions")
    published = read(reference)
    expected = published["conditions"]
    assert binary_manifest(runtime) == expected["runtime"] == published["runtimeComparison"]["measured"]
    preload_flags = {PRELOAD_FLAG, CAMPAIGN_PRELOAD_DISCOVERY_DELAY + "10000"}
    previous = published["runs"][-1]["finishedUtc"]
    common, runs, docker = None, [], {}
    for index, ram_mib in enumerate(MOCK_MEMORY_ORDER, 1):
        directory = root / f"{index:02}-mock-{ram_mib}"
        settings, memory_run = mock_memory_trial(directory, runtime, ram_mib)
        if common is None:
            common = settings
        assert settings == common
        assert settings["environment"] == expected["environment"]
        for flags, reference_flags in (("flags", "flags"), ("peerFlags", "peerExperimentFlags")):
            assert all(settings[flags].count(option) == 1 for option in preload_flags)
            assert [option for option in settings[flags] if option not in preload_flags] == expected[reference_flags]
        assert datetime.fromisoformat(previous) <= datetime.fromisoformat(memory_run["startedUtc"])
        previous = memory_run["finishedUtc"]

        status = read(root / f"benchmark-{directory.name}-status.json")
        assert status["dockerBefore"] == status["dockerAfter"]
        (trial_status,) = status["results"]
        completed = memory_run["status"] == "completed"
        assert trial_status["label"] == directory.name and (trial_status["exitCode"] == 0) == completed
        docker[directory.name] = status["dockerAfter"]
        if completed:
            preload_settings, preload = trial(
                directory, runtime, True, explain_reads=True, discovery_delay_ms=10000, expected_targets=100_000,
            )
            assert preload_settings == expected and preload["acceptanceMs"] == memory_run["acceptanceMs"]
            memory_run["cacheHits"] = preload["measuredCounters"]["hits"]
            memory_run["dispatchChunkQueries"] = preload["measuredCounters"]["lookups"]
            memory_run["preloaderReads"] = preload["preloaderReads"]
        runs.append(memory_run)

    assert len({run["mockMemory"]["heapMaxBytes"] for run in runs if run["status"] == "completed"}) <= 1
    return {
        "conditions": expected,
        "reference": {"report": reference.name, "sha256": hashlib.sha256(reference.read_bytes()).hexdigest()},
        "selection": "outbox-order",
        "targetsPerRun": 100_000,
        "thresholds": {"lastAcceptanceMs": 120_000, "mixedRealtimeP95Ms": 50},
        "trials": runs,
        "pairedDifferences": paired_differences(runs),
        "docker": docker,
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
    mode.add_argument("--without-preload-against", type=Path, help="Published 100k preload run for an off/on comparison")
    mode.add_argument("--outbox-order-against", type=Path, help="Published target-ordinal preload run for an Outbox-order comparison")
    mode.add_argument(
        "--outbox-order-reverse-of", type=Path, help="Published Outbox-order forward comparison to verify against",
    )
    mode.add_argument(
        "--outbox-mock-memory-against", type=Path, help="Published Outbox-order run pinning a four-trial memory comparison",
    )
    parser.add_argument(
        "--target-ordinal-runtime", type=Path, help="Historical target-ordinal binary for the Outbox-order reverse comparison",
    )
    parser.add_argument("--synthetic-campaign-id-file", type=Path, help="The benchmark's synthetic ID for reconstructing event order")
    args = parser.parse_args()
    if args.outbox_mock_memory_against is not None:
        result = compare_outbox_mock_memory(args.root, args.runtime, args.outbox_mock_memory_against)
    elif args.outbox_order_reverse_of is not None:
        if args.target_ordinal_runtime is None:
            parser.error("--outbox-order-reverse-of requires --target-ordinal-runtime")
        result = compare_outbox_order_reverse(
            args.root, args.runtime, args.target_ordinal_runtime, args.outbox_order_reverse_of,
        )
    elif args.outbox_order_against is not None:
        result = compare_outbox_order_100k(args.root, args.runtime, args.outbox_order_against)
    elif args.without_preload_against is not None:
        if args.synthetic_campaign_id_file is None:
            parser.error("--without-preload-against requires --synthetic-campaign-id-file")
        result = compare_preload_100k(args.root, args.runtime, args.without_preload_against, args.synthetic_campaign_id_file)
    elif args.preload_100k_against is not None:
        result = verify_preload_100k(args.root, args.runtime, args.preload_100k_against)
    elif args.discovery_reverse_of is not None:
        result = compare_discovery_reverse(args.root, args.runtime, args.discovery_reverse_of)
    elif args.discovery_against is not None:
        result = compare_discovery(args.root, args.runtime, args.discovery_against)
    else:
        result = compare(args.root, args.runtime, reverse_of=args.reverse_of)
    args.output.write_text(json.dumps(result, indent=2, allow_nan=False) + "\n")
