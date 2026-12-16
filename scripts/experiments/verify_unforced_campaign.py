"""Reconcile a scheduled campaign without injecting an HTTP response delay."""
import hashlib
import math
import re
from collections import Counter

from .summarize_campaign_processes import binary_manifest, read
from .verify_campaign_response_retry import topic_counts


def reconcile(evidence, measured, warm, realtime, *, request_partitions=6):
    cohorts = dict(measured=measured, warm=warm, realtime=realtime)
    total = sum(cohorts.values())
    db, events, mock = (evidence[k] for k in ("deliveries", "events", "mockStats"))
    assert db["dbByCohort"] == cohorts and db["h2Rows"] == db["matchedReceipts"] == total
    assert db["h2WithoutNotification"] == db["invalidAttemptHistories"] == db["nonAccepted"] == 0
    assert mock["accepted"] == mock["storedAcceptances"] == total and mock["active"] == 0
    by_target = {}
    retry_keys = set()
    attempts = total
    for target in db["multiAttemptTargets"]:
        key = (target["cohort"], target["ordinal"])
        assert key not in by_target and 1 <= key[1] <= cohorts[key[0]]
        by_target[key] = target
        history = target["history"]
        assert target["receiptMatched"] and len(history) == target["attempts"] > 1
        assert [row["attempt"] for row in history] == list(range(1, len(history) + 1))
        assert history[-1] == dict(attempt=len(history), outcome="PROVIDER_ACCEPTED", errorCode="")
        assert all(row["outcome"] in ("UNKNOWN", "RETRYABLE_FAILURE") and row["errorCode"] for row in history[:-1])
        assert sum(row["outcome"] == "RETRYABLE_FAILURE" for row in history) == target["generation"]
        attempts += len(history) - 1
        retry_keys.update((*key, generation) for generation in range(1, target["generation"] + 1))
    assert db["attempts"] == attempts

    campaign = topic_counts(evidence["campaignOffsets"], "campaign", request_partitions)
    live = topic_counts(evidence["realtimeOffsets"], "realtime", 3)
    expected_topics = {"partition-pilot." + kind + suffix: count for suffix, counts in ((".campaign", campaign), ("", live))
                       for kind, count in counts.items()}
    assert events["byTopic"] == expected_topics
    assert events["available"] == events["read"] == sum(expected_topics.values())
    assert events["outbox"] == events["distinctMatched"] and events["unpublished"] == events["unmatchedRecords"] == 0
    assert events["read"] == events["distinctMatched"] + events["repeatedEvents"]
    seen_retries, locations, duplicates = set(), set(), Counter()
    ends = {(row["topic"], row["partition"]): row["end"] for row in evidence["campaignOffsets"] + evidence["realtimeOffsets"]}
    for record in events["details"]:
        topic = record["topic"]
        location = (topic, record["partition"], record["offset"])
        assert record["matched"] and location not in locations and 0 <= location[2] < ends[location[:2]]
        locations.add(location)
        cohort, ordinal, generation = record["cohort"], record["ordinal"], record["generation"]
        assert cohort in cohorts and 1 <= ordinal <= cohorts[cohort]
        assert topic.endswith(".campaign") == (cohort != "realtime")
        if record["repeatedEvent"]:
            duplicates[topic] += 1
        if record["eventType"] == "NOTIFICATION_RETRY":
            assert ".retry" in topic and (cohort, ordinal, generation) in retry_keys
            if not record["repeatedEvent"]:
                assert (cohort, ordinal, generation) not in seen_retries
                seen_retries.add((cohort, ordinal, generation))
        else:
            assert record["repeatedEvent"] and ".requested" in topic and generation == 0
            assert record["eventType"] == ("NOTIFICATION_REQUESTED" if cohort == "realtime" else "CAMPAIGN_CHUNK_REQUESTED")
    assert seen_retries == retry_keys and sum(duplicates.values()) == events["repeatedEvents"]
    for suffix, counts, expected_requests in ((".campaign", campaign, (warm + measured) // 100), ("", live, realtime)):
        assert counts["requested"] == expected_requests + duplicates["partition-pilot.requested" + suffix]
        retries = sum((cohort == "realtime") == (suffix == "") for cohort, ordinal, generation in retry_keys)
        assert counts["retry"] == retries + duplicates["partition-pilot.retry" + suffix] and counts["dlq"] == 0
    assert total + mock["idempotencyReplays"] <= mock["requests"] <= attempts
    assert mock["requests"] == total + mock["idempotencyReplays"] + sum(mock[k] for k in (
        "rateLimited", "serverErrors", "permanentFailures", "busy"))
    audit = evidence["httpAudit"]
    assert (audit["uniqueCampaign"], audit["uniqueWarm"], audit["uniqueRealtime"]) == (measured, warm, realtime)
    assert audit["duplicates"] <= mock["idempotencyReplays"] and audit["invalid"] <= mock["requests"] - total
    return campaign, live


def summarize(case, runtime, *, expected_cpu_count=4):
    if not __debug__:
        raise RuntimeError("Evidence verification requires Python assertions")
    raw, = case.rglob("result.json")
    checkpoint, = case.rglob("retry-evidence.json")
    report, evidence = read(raw), read(checkpoint)
    launch, finish = read(case / "launch.json"), read(case / "finish.json")
    assert report["result"] == "PASS" and finish["exitCode"] == 0 and not finish["oomKilled"]
    assert report["retryEvidence"] == evidence and not evidence["captureErrors"]
    assert report["delayedResponseAdviceCount"] == 0 and evidence["mockConfiguration"] == dict(mode="SUCCESS", delayMs=1, delayedResponses=0)
    assert "-Dcampaign.delivery.observeUnforced=true" in launch["flags"]
    assert all("campaign.delivery.delayOneReply" not in flag for flag in launch["flags"])
    request_partitions = report["campaignRequestPartitions"]
    assert request_partitions in (4, 6)
    prefix = "-Dcampaign.delivery.campaignPartitions="
    assert [flag for flag in launch["flags"] if flag.startswith(prefix)] == [f"{prefix}{request_partitions}"]
    preparation = report["partitionTopicPreparation"]
    assert preparation["allInitialEndOffsetsZero"] and preparation["totalTopicPartitions"] == request_partitions + 5 * 3
    assert report["campaignRoundRobinEnabled"] and report["campaignPartitionRouting"] == "ordinal-round-robin"
    assert report["campaignProfile"] == "campaign-flexible" and launch["campaignRate"] == report["redisQuotaPolicy"]["campaignRate"] == 1000
    completion_prefix = "-Dcampaign.delivery.resultCommitSize="
    completion_size = report["requestedMaxCampaignSuccessesPerCommit"]
    assert completion_size in (5, 10)
    assert [flag for flag in launch["flags"] if flag.startswith(completion_prefix)] == [f"{completion_prefix}{completion_size}"]
    claim_prefix = "-Dcampaign.delivery.claimBatchSize="
    if (claim_size := report.get("requestedMaxCampaignClaimsPerCommit")) is not None:
        assert claim_size in (5, 10)
        for name in ("flags", "peerExperimentFlags"):
            assert [flag for flag in launch[name] if flag.startswith(claim_prefix)] == [f"{claim_prefix}{claim_size}"]
    else:
        assert not any(flag.startswith(claim_prefix) for flag in launch["flags"])
    http_batch_prefix = "-Dcampaign.delivery.httpBatchSize="
    if (http_batch_size := report.get("requestedMaxCampaignItemsPerHttp")) is not None:
        assert http_batch_size in (1, 5)
        for name in ("flags", "peerExperimentFlags"):
            assert [flag for flag in launch[name] if flag.startswith(http_batch_prefix)] == [f"{http_batch_prefix}{http_batch_size}"]
    else:
        assert not any(flag.startswith(http_batch_prefix) for flag in launch["flags"])
    assert report["workerProcesses"] == report["consumersPerWorkerProcess"] == 2
    assert report["workerProcessesExitedCleanly"] and report["ownershipBefore"] == report["ownershipAfter"]
    assert sorted(report["warmTargetsByAssignedConsumer"].values()) == [600] * 4
    expected = 100_000 if "-Dcampaign.delivery.precheck100k=true" in launch["flags"] else 10_000
    assert f"-Dcampaign.delivery.targets={expected}" in launch["flags"]
    assert report["verifiedWarmChunkRoutes"] == 24 and report["verifiedMeasuredChunkRoutes"] == expected // 100
    cpu = report["sharedCpuConfiguration"]
    assert expected_cpu_count in (2, 4) and len(cpu["threadSiblings"]) == expected_cpu_count
    assert cpu["mysql"]["cpuMax"] == "200000 100000"
    assert all(cpu[role]["effectiveCpuList"] == cpu["processAffinity"] for role in ("app", "kafka", "redis"))
    mysql_cpu_prefix = "-Dcampaign.delivery.mysqlCpuSet="
    mysql_cpu_flags = [flag for flag in launch["flags"] if flag.startswith(mysql_cpu_prefix)]
    if mysql_cpu_flags:
        flag, = mysql_cpu_flags
        assert flag == mysql_cpu_prefix + launch["mysqlResources"]["mysql"]["cpuSet"]
        assert mysql_cpu_flags == [option for option in launch["peerExperimentFlags"] if option.startswith(mysql_cpu_prefix)]
        assert cpu["mysql"]["effectiveCpuList"] == flag.removeprefix(mysql_cpu_prefix)
    else:
        assert cpu["mysql"]["effectiveCpuList"] == cpu["processAffinity"]
    measured, warm, realtime = report["verifiedTargetMappings"], report["warmVerifiedMappings"], report["verifiedRealtimeMappings"]
    assert measured == report["targets"] == expected and warm == 2400 and realtime == report["mixedProbes"] + 50
    campaign, live = reconcile(evidence, measured, warm, realtime, request_partitions=request_partitions)
    workers = evidence["workers"]
    assert set(workers) == {"campaign-a", "campaign-b"} and sum(row["completed"] for row in workers.values()) == measured + warm
    work_by_process = {}
    for name, row in workers.items():
        prior = report["workerBefore"][name]
        assert row["pid"] == prior["pid"] and row["settings"]["consumers"] == 2
        assert row["httpLimits"] == dict(responseTimeoutMs=1000, deadlineMs=3000)
        partitions = sorted(p for member, assigned in report["ownershipBefore"]["requests"].items()
                            if member.startswith(name + "-") for p in assigned)
        work_by_process[name] = dict(requestPartitions=partitions,
                                     completed=row["completed"] - prior["completed"],
                                     providerCalls=row["stages"]["worker.provider"]["count"] - prior["stages"]["worker.provider"]["count"])
    assert sorted(p for row in work_by_process.values() for p in row["requestPartitions"]) == list(range(request_partitions))
    assert sum(row["completed"] for row in work_by_process.values()) == measured
    before = topic_counts(report["warmOffsetsBeforeBaseline"], "campaign", request_partitions)
    assert before["requested"] >= 24 and all(before[k] <= campaign[k] for k in before)
    ms = evidence["acceptanceMillis"]
    assert ms["p95Target"] == math.ceil(.95 * measured) and 0 < ms["first"] <= ms["p95"] <= ms["last"]
    timing = report["apiRequestTiming"]
    samples = sorted(row["clientMillis"] for row in timing["rows"] if row["window"] == "MIXED")
    assert len(samples) == report["mixedProbes"] == evidence["mixedApiMillis"]["count"] and not timing["pending"]
    p95 = samples[math.ceil(0.95 * len(samples)) - 1]
    assert math.isclose(p95, evidence["mixedApiMillis"]["p95"], abs_tol=0.001)
    console = (case / "console.log").read_text()
    for status, count in (("successful", 1), ("failed", 0), ("aborted", 0), ("skipped", 0)):
        assert re.search(r"\[\s*" + str(count) + r" tests " + status + r"\s*\]", console), status
    return dict(scope="Local Linux scheduled campaign without an injected timeout, one trial",
                startedUtc=launch["startedUtc"], finishedUtc=finish["finishedUtc"], images=read(case.parent / "environment.json")["images"],
                runtime=binary_manifest(runtime), cpuSet=launch["cpuSet"], mysqlCpuMax=cpu["mysql"]["cpuMax"],
                workerProcesses=2, consumers=4, campaignRequestPartitions=request_partitions, routing=report["campaignPartitionRouting"],
                measuredWorkByProcess=work_by_process, campaignRate=launch["campaignRate"], profile=report["campaignProfile"], mockConfiguration=evidence["mockConfiguration"],
                measured=measured, warm=warm, realtime=realtime, warmCampaignOffsets=before,
                campaignOffsets=campaign, realtimeOffsets=live, partitionOffsets=evidence["campaignOffsets"] + evidence["realtimeOffsets"],
                lag=0, events=evidence["events"], deliveries=evidence["deliveries"], httpAudit=evidence["httpAudit"], mockStats=evidence["mockStats"],
                acceptanceMs={k: ms[k] for k in ("first", "p95", "last")}, acceptedPerSecond=measured * 1000 / ms["last"],
                mixedRealtimeApi=evidence["mixedApiMillis"], junit=dict(passed=1, failed=0, skipped=0),
                rawReportSha256=hashlib.sha256(raw.read_bytes()).hexdigest(), checkpointSha256=hashlib.sha256(checkpoint.read_bytes()).hexdigest())
