import unittest

from .compare_receipt_group_timing import GROUP, HEADER, MEMBER, campaign_stats, compare_tail, paired_effect, read_groups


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

    def test_tail_uses_the_last_three_windows_and_weights_each_jdbc_commit(self):
        windows = []
        for index, (count, mean) in enumerate([(2, 2)] * 7 + [(1, 1), (9, 5), (2, 10)], 1):
            windows.append(dict(through=index * 10_000, elapsedMs=11, mockMsPerReceipt={"write": index, "fill": 1},
                                jdbcCommit={"ADMITTED": {"count": count, "sumMs": count * mean},
                                            "RESULT": {"count": 3, "sumMs": 12}}))
        row = dict(run="01-single", receiptSyncBatchSize=1, status="completed",
                   timing={"windows": windows}, acceptanceMs={"last": 110})
        summary = compare_tail(row)
        self.assertEqual(summary["first70000"]["elapsedMs"], 77)
        tail = summary["last30000"]
        self.assertEqual((tail["targets"], tail["elapsedMs"]), (30_000, 33))
        self.assertEqual((tail["claimCommitCount"], tail["claimMsPerCommit"]), (12, 5.5))
        self.assertEqual(summary["lateToEarlyRatio"],
                         {"mockWriteMsPerReceipt": 2.25, "claimMsPerCommit": 2.75, "resultMsPerCommit": 1})
        windows[-1]["through"] = 90_000
        with self.assertRaises(AssertionError):
            compare_tail(row)

    def test_an_interrupted_run_has_no_complete_tail_estimate(self):
        row = dict(run="02-grouped", receiptSyncBatchSize=5, status="interrupted")
        self.assertEqual(compare_tail(row), row)
