import unittest

from .compare_receipt_group_timing import GROUP, HEADER, MEMBER
from .summarize_campaign_slow_receipts import inspect_requests
from .summarize_worker_window import MS, epoch_ns


def utc(ms):
    return f"2026-01-01T00:00:00.{ms:03}Z"


class SlowReceiptEvidenceTest(unittest.TestCase):
    def setUp(self):
        def group(number, write, checkpoint, durable):
            return dict(sequence=number, size=1, writerThread=number, writeUtc=utc(write),
                        checkpointUtc=utc(checkpoint), durableUtc=utc(durable))
        trace = dict(snapshotUtc=utc(21), tryingUtc=utc(1), acquiredUtc=utc(10), joinedUtc=utc(11),
                     releasedUtc=utc(18), ownGroup=group(2, 13, 14, 17), waitCount=1,
                     waits=[[utc(11), utc(13)]], foreignHistoryCovered=True, foreignWritesDuringWait=[group(1, 4, 5, 9)])
        sample = dict(elapsedNs=20 * MS, status=202, serverEnteredUtc=utc(0), serverExitedUtc=utc(20),
                      serverThread=2, receiptWait=trace, acceptedUtc=utc(19))
        self.raw = dict(limit=10, campaignAttempts=1, campaignHttp202=1, mixedAttempts=1,
                        unclassified=0, activeAtSnapshot=[], slowest=[sample])
        self.data = (HEADER.pack(b"NRG1", 2, 2) + GROUP.pack(1, MS, 4 * MS) + MEMBER.pack(0, 0, 0, 0)
                     + GROUP.pack(1, MS, 3 * MS) + MEMBER.pack(epoch_ns(utc(19)), 9 * MS, 2 * MS, MS))
        self.counts = dict(byGroupSize={1: 2}, checkpointSyncs=2, campaignAndMixedReceipts=2, preCampaignReceipts=0)
        self.proof = dict(measured=1, mixedRealtimeApi=dict(count=1), measuredWorkByProcess={"a": dict(providerCalls=1)},
                          mockStats=dict(requests=2), deliveries=dict(attempts=2, matchedReceipts=2))

    def test_separates_previous_writers_from_own_checkpoint(self):
        result = inspect_requests(self.raw, self.data, self.counts, self.proof)
        row, = result["slowest"]
        self.assertEqual(row["acceptanceRank"], 1)
        self.assertEqual(row["phasesMs"]["initialMonitor"], 9)
        self.assertEqual(row["phasesMs"]["checkpoint"], 3)
        self.assertEqual(row["foreignWriteWhileBlockedMs"], 5)

    def test_timestamp_must_match_same_group(self):
        self.raw["slowest"][0]["acceptedUtc"] = utc(18)
        # A real, in-bounds group with a different audit timestamp cannot establish the join.
        with self.assertRaisesRegex(AssertionError, "same member"):
            inspect_requests(self.raw, self.data, self.counts, self.proof)

    def test_empty_top_list_cannot_pass_completed_run(self):
        self.raw["slowest"] = []
        with self.assertRaises(AssertionError):
            inspect_requests(self.raw, self.data, self.counts, self.proof)

    def test_other_group_at_the_right_timestamp_cannot_join(self):
        wait = self.raw["slowest"][0]["receiptWait"]
        wait["foreignWritesDuringWait"] = []
        wait["ownGroup"]["sequence"] = 1
        with self.assertRaisesRegex(AssertionError, "same member"):
            inspect_requests(self.raw, self.data, self.counts, self.proof)
