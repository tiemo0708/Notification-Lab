import unittest

from .compare_receipt_group_timing import GROUP, HEADER, MEMBER, campaign_stats, paired_effect, read_groups


class ReceiptGroupTimingTest(unittest.TestCase):
    def setUp(self):
        self.counts = dict(byGroupSize={1: 1, 2: 1}, checkpointSyncs=2, campaignAndMixedReceipts=3)
        self.rows = [(10, 1, 9, 3), (0, 2, 2, 1), (20, 2, 7, 1)]

    def data(self):
        a, b, c = self.rows
        return (HEADER.pack(b"NRG1", 2, 3) + GROUP.pack(2, 12, 30) + MEMBER.pack(*a) + MEMBER.pack(*b)
                + GROUP.pack(1, 8, 20) + MEMBER.pack(*c))

    def test_one_shared_checkpoint_is_counted_once_and_each_receipt_has_its_own_wait(self):
        receipts, mixed, groups = read_groups(self.data(), 5, self.counts)
        self.assertEqual(mixed, 1)
        self.assertEqual([r.fill for r in receipts], [9, 7])
        self.assertEqual(groups["checkpoint"]["count"], 2)
        self.assertAlmostEqual(groups["checkpoint"]["sumMs"], 50 / 1e6)
        self.assertAlmostEqual(groups["collection"]["sumMs"], 16 / 1e6)
        self.assertAlmostEqual(campaign_stats(receipts)["observedPath"]["sumMs"], (55 + 38) / 1e6)

    def test_refuses_dropped_bytes_and_mismatched_group_count(self):
        with self.assertRaises(AssertionError):
            read_groups(self.data()[:-1], 5, self.counts)
        self.counts["byGroupSize"] = {1: 3}
        with self.assertRaises(AssertionError):
            read_groups(self.data(), 5, self.counts)

    def test_later_member_cannot_have_longer_collection_time(self):
        self.rows[1] = (0, 2, 15, 1)
        with self.assertRaises(AssertionError):
            read_groups(self.data(), 5, self.counts)

    def test_paired_effect_uses_the_single_control_in_either_order(self):
        single = dict(status="completed", receiptSyncBatchSize=1, acceptanceMs={"last": 100}, mixedRealtimeApi={"p95": 15},
                      receiptSync={"receiptsPerSync": 1})
        group = dict(status="completed", receiptSyncBatchSize=5, acceptanceMs={"last": 103}, mixedRealtimeApi={"p95": 13},
                     receiptSync={"receiptsPerSync": 2})
        self.assertEqual(paired_effect([group, single]), paired_effect([single, group]))
        self.assertEqual(paired_effect([group, single])["groupedMinusSingleLastMs"], 3)
        self.assertEqual(paired_effect([group, single])["fewerCheckpointsPerReceiptPercent"], 50)
        self.assertIsNone(paired_effect([single, {**group, "status": "interrupted"}]))
