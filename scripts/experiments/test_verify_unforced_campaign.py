"""Regression fixtures for identifying an extra Kafka record in the observation report."""
import unittest

from .verify_unforced_campaign import reconcile


def fixture(request_partitions=6):
    # Two 100-target chunks (warm and measured), one realtime request, one campaign retry.
    campaign = "partition-pilot."
    requested, retry = campaign + "requested.campaign", campaign + "retry.campaign"
    topic_totals = {requested: 2, retry: 1, campaign + "dlq.campaign": 0,
                   campaign + "requested": 1, campaign + "retry": 0, campaign + "dlq": 0}
    def offsets(suffix, request_partitions):
        return [dict(topic=campaign + kind + suffix, partition=i,
                     committed=topic_totals[campaign + kind + suffix] if i == 0 else 0,
                     end=topic_totals[campaign + kind + suffix] if i == 0 else 0)
                for kind in ("requested", "retry", "dlq")
                for i in range(request_partitions if kind == "requested" else 3)]
    target = dict(cohort="measured", ordinal=1, attempts=2, generation=1, receiptMatched=True,
                  history=[dict(attempt=1, outcome="RETRYABLE_FAILURE", errorCode="HTTP_UNKNOWN_TIMEOUT"),
                           dict(attempt=2, outcome="PROVIDER_ACCEPTED", errorCode="")])
    record = dict(cohort="measured", ordinal=1, generation=1, matched=True, repeatedEvent=False,
                  eventType="NOTIFICATION_RETRY", topic=retry, partition=0, offset=0)
    return dict(campaignOffsets=offsets(".campaign", request_partitions), realtimeOffsets=offsets("", 3),
                deliveries=dict(dbByCohort=dict(measured=100, warm=100, realtime=1), h2Rows=201,
                                matchedReceipts=201, h2WithoutNotification=0, invalidAttemptHistories=0,
                                nonAccepted=0, multiAttemptTargets=[target], attempts=202),
                events=dict(outbox=4, distinctMatched=4, unpublished=0, available=4, read=4,
                            unmatchedRecords=0, repeatedEvents=0, byTopic=topic_totals, details=[record]),
                mockStats=dict(accepted=201, storedAcceptances=201, active=0, requests=202, idempotencyReplays=1,
                               rateLimited=0, serverErrors=0, permanentFailures=0, busy=0),
                httpAudit=dict(uniqueCampaign=100, uniqueWarm=100, uniqueRealtime=1, duplicates=1, invalid=0))


class UnforcedReconciliationTest(unittest.TestCase):
    def test_campaign_request_offsets_must_cover_the_configured_partitions(self):
        sample = fixture(request_partitions=4)
        campaign, _ = reconcile(sample, 100, 100, 1, request_partitions=4)
        self.assertEqual(campaign, dict(requested=2, retry=1, dlq=0))
        with self.assertRaises(AssertionError):
            reconcile(sample, 100, 100, 1, request_partitions=6)

    def test_acceptance_replay_and_two_attempts_match_one_retry(self):
        campaign, _ = reconcile(fixture(), 100, 100, 1)
        self.assertEqual(campaign, dict(requested=2, retry=1, dlq=0))

    def test_republished_request_is_separate_from_second_provider_call(self):
        sample = fixture()
        topic = "partition-pilot.requested.campaign"
        events = sample["events"]
        events.update(available=5, read=5, repeatedEvents=1)
        events["byTopic"][topic] += 1
        events["details"].append(dict(topic=topic, partition=0, offset=2, matched=True, repeatedEvent=True,
                                      eventType="CAMPAIGN_CHUNK_REQUESTED", cohort="measured", ordinal=1, generation=0))
        sample["campaignOffsets"][0].update(committed=3, end=3)
        campaign, _ = reconcile(sample, 100, 100, 1)
        self.assertEqual(campaign["requested"], 3)
        self.assertEqual(sample["mockStats"]["requests"], 202)

    def test_misattribution_missing_receipt_and_uncommitted_offset_fail(self):
        for change in (lambda e: e["events"]["details"][0].update(ordinal=2),
                       lambda e: e["events"]["details"][0].update(generation=2),
                       lambda e: e["events"]["details"][0].update(matched=False),
                       lambda e: e["deliveries"]["multiAttemptTargets"][0].update(receiptMatched=False),
                       lambda e: e["deliveries"].update(matchedReceipts=200),
                       lambda e: e["campaignOffsets"][0].update(committed=1)):
            sample = fixture()
            change(sample)
            with self.assertRaises(AssertionError):
                reconcile(sample, 100, 100, 1)
