"""Verify the durable snapshot from the isolated 6-partition, one-delayed-response diagnostic."""
import hashlib
import re

from .summarize_campaign_processes import binary_manifest, read


def topic_counts(rows, lane, request_partitions):
    totals = {}
    for kind, partitions in (("requested", request_partitions), ("retry", 3), ("dlq", 3)):
        name = "partition-pilot." + kind + (".campaign" if lane == "campaign" else "")
        selected = [row for row in rows if row["topic"] == name]
        assert sorted(row["partition"] for row in selected) == list(range(partitions)), name
        assert all(row["committed"] == row["end"] >= 0 for row in selected), name
        totals[kind] = sum(row["end"] for row in selected)
    assert len(rows) == request_partitions + 6
    return totals


def summarize(case, runtime):
    if not __debug__:
        raise RuntimeError("Evidence verification requires Python assertions")
    raw, = case.rglob("result.json")
    snapshot, = case.rglob("retry-evidence.json")
    d = read(raw)
    e = read(snapshot)
    finish, launch = read(case / "finish.json"), read(case / "launch.json")
    assert d["result"] == "PASS" and finish["exitCode"] == 0 and not finish["oomKilled"]
    log = (case / "console.log").read_text()
    for result, count in (("successful", 1), ("failed", 0), ("aborted", 0), ("skipped", 0)):
        assert re.search(r"\[\s*" + str(count) + r" tests " + result + r"\s*\]", log)
    assert d["retryEvidence"] == e and e["captureErrors"] == {}
    assert "-Dcampaign.delivery.delayOneReply=true" in launch["flags"]
    cpu = d["sharedCpuConfiguration"]
    assert len(cpu["threadSiblings"]) == 4 and cpu["mysql"]["cpuMax"] == "200000 100000"
    assert all(cpu[role]["effectiveCpuList"] == cpu["processAffinity"] for role in ("app", "mysql", "kafka", "redis"))
    assert d["redisQuotaPolicy"]["campaignRate"] == launch["campaignRate"] == 1000
    assert d["campaignRequestPartitions"] == 6 and d["campaignRoundRobinEnabled"]
    assert d["campaignPartitionRouting"] == "ordinal-round-robin" and d["campaignProfile"] == "campaign-flexible"
    assert d["preparedAtUtc"] < d["scheduledAtUtc"] < d["finishedAtUtc"]
    assert d["workerProcesses"] == d["consumersPerWorkerProcess"] == 2 and d["totalCampaignConsumers"] == 4
    assert d["workerProcessesExitedCleanly"] and d["ownershipBefore"] == d["ownershipAfter"]
    assert set(d["warmTargetsByAssignedConsumer"].values()) == {600} and len(d["warmTargetsByAssignedConsumer"]) == 4
    assert d["partitionTopicPreparation"]["allInitialEndOffsetsZero"]
    assert d["verifiedMeasuredChunkRoutes"] == 100 and d["verifiedWarmChunkRoutes"] == d["warmFixtureRoutedBeforeBaseline"] == 24
    main, warm, realtime = d["verifiedTargetMappings"], d["warmVerifiedMappings"], d["verifiedRealtimeMappings"]
    assert main == d["targets"] == 10000 and warm == 2400 and realtime == d["mixedProbes"] + 50
    total = main + warm + realtime

    before = topic_counts(d["warmOffsetsBeforeBaseline"], "campaign", 6)
    campaign = topic_counts(e["campaignOffsets"], "campaign", 6)
    live = topic_counts(e["realtimeOffsets"], "realtime", 3)
    assert before == dict(requested=24, retry=0, dlq=0)
    assert campaign == dict(requested=124, retry=1, dlq=0) and live == dict(requested=realtime, retry=0, dlq=0)
    scan = e["retryRecords"]
    assert scan["available"] == scan["read"] == scan["matchingTargetAndOutbox"] == scan["matchedDistinctOutboxEvents"] == 1
    location, = scan["matchingLocations"]
    assert any(row["topic"] == "partition-pilot.retry.campaign" and row["partition"] == location["partition"]
               and row["committed"] == location["offset"] + 1 == 1 for row in e["campaignOffsets"])

    db = e["database"]
    assert db["campaignStatuses"] == [dict(status="PROVIDER_ACCEPTED", total=main)]
    assert db["attemptsPerTarget"] == [dict(attempts=1, total=main - 1), dict(attempts=2, total=1)]
    assert db["targetFinalStatus"] == "PROVIDER_ACCEPTED" and db["targetRetryGeneration"] == 1
    assert db["dbReceiptMatchesFirstReply"] and db["totalAttempts"] == total + 1
    assert db["targetAttempts"] == [dict(attempt=1, outcome="RETRYABLE_FAILURE", errorCode="HTTP_UNKNOWN_TIMEOUT"),
                                    dict(attempt=2, outcome="PROVIDER_ACCEPTED", errorCode="")]
    retry, = db["targetRetryOutbox"]
    assert retry["generation"] == 1 and retry["status"] == "PUBLISHED"
    assert e["injectedResponse"]["dueObservedWhilePending"] and e["injectedResponse"]["scheduleReadError"] == ""
    assert retry["publishedAfterDueUs"] >= 0 and retry["secondAttemptAfterDueUs"] >= 0
    assert db["campaignOutbox"] == [dict(eventType="CAMPAIGN_CHUNK_REQUESTED", status="PUBLISHED", total=124),
                                    dict(eventType="NOTIFICATION_RETRY", status="PUBLISHED", total=1)]
    assert db["laneStatuses"] == [dict(lane="CAMPAIGN", status="PROVIDER_ACCEPTED", total=main + warm),
                                  dict(lane="REALTIME", status="PROVIDER_ACCEPTED", total=realtime)]
    mock, store, audit = e["mockStats"], e["mockStore"], e["httpAudit"]
    assert mock["requests"] == total + 1 and mock["idempotencyReplays"] == 1
    assert mock["storedAcceptances"] == mock["accepted"] == store["totalRows"] == total
    assert store["targetRows"] == 1 and store["receiptMatchesFirstReply"]
    assert all(mock[k] == 0 for k in ("rateLimited", "serverErrors", "permanentFailures", "busy", "active"))
    assert audit["uniqueWarm"] == warm and audit["uniqueRealtime"] == realtime and audit["uniqueCampaign"] == main
    # HTTP responses observed after the client's timeout may depend on when the servlet notices the disconnect.
    assert audit["invalid"] == 0 and audit["duplicates"] in (0, 1)
    injected = e["injectedResponse"]
    assert injected["ordinal"] == 1 and injected["targetAcceptedReplies"] == 2 and injected["sameReceiptOnReplay"]
    assert injected["plannedDelayMs"] == 2000 and injected["firstReplyHeldMs"] >= injected["plannedDelayMs"]
    workers = e["workers"]
    assert set(workers) == {"campaign-a", "campaign-b"} and sum(v["completed"] for v in workers.values()) == warm + main
    assert sum(v["stages"]["worker.provider"]["count"] for v in workers.values()) == warm + main + 1
    for name, v in workers.items():
        assert v["pid"] == d["workerBefore"][name]["pid"] and v["settings"] == d["workerBefore"][name]["settings"]
        assert v["httpLimits"] == dict(responseTimeoutMs=1000, deadlineMs=3000)
    client_drops = sum(v["discardedHttpSamples"].get("CLIENT_TO_HEADERS", 0) for v in workers.values())
    assert client_drops == sum(sum(v["discardedHttpSamples"].values()) for v in workers.values()) == 1
    return dict(scope="Local Linux HTTP Mock, one synthetic campaign response delayed after acceptance",
                startedUtc=launch["startedUtc"], finishedUtc=finish["finishedUtc"], cpuSet=launch["cpuSet"],
                workerProcesses=2, consumers=4, campaignRequestPartitions=6, routing=d["campaignPartitionRouting"],
                images=read(case.parent/"environment.json")["images"], runtime=binary_manifest(runtime),
                measured=main, warm=warm, realtime=realtime, target=injected, workerResponseTimeoutMs=1000,
                workerDeadlineMs=3000, campaignOffsetsAfterWarmup=before, campaignOffsetsFinal=campaign,
                realtimeOffsetsFinal=live, lag=0, retryRecord=scan, database=db, mockStats=mock,
                mockStore=store, observedHttpResponses=audit, clientSamplesWithoutHeaders=client_drops,
                junit=dict(passed=1, failed=0, skipped=0),
                rawReportSha256=hashlib.sha256(raw.read_bytes()).hexdigest(),
                checkpointSha256=hashlib.sha256(snapshot.read_bytes()).hexdigest())
