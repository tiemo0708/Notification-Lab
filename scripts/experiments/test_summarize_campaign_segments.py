import unittest

from .summarize_campaign_segments import MS, RECEIPT, RECEIPT_HEADER, SegmentClock, bucket, receipt_windows


class CampaignSegmentTest(unittest.TestCase):
    def test_unsorted_recipients_use_acceptance_order_and_first_window_starts_at_schedule(self):
        data = RECEIPT_HEADER.pack(b"NLS1", 4)
        for t, insert, sync in ((7, 1, 0), (3, 10, 0), (9, 1, 0), (5, 0, 10)):
            data += RECEIPT.pack(t * MS, 0, insert * MS, sync * MS)
        _, boundaries, rows = receipt_windows(data, MS, size=2)
        self.assertEqual(boundaries, [5 * MS, 9 * MS])
        self.assertEqual([r["windowMs"] for r in rows], [4.0, 4.0])
        self.assertEqual(rows[0]["receiptWrite"]["p95Ms"], 10)
        self.assertEqual(rows[0]["receiptCheckpointSync"]["p95Ms"], 10)

    def test_exact_cutoff_and_trailing_commits(self):
        self.assertEqual([bucket(t, 2, [5, 8]) for t in (1, 2, 5, 6, 8, 9)], [-1, 0, 0, 1, 1, 2])

    def test_drift_can_move_a_commit_between_adjacent_windows(self):
        anchors = [(0, 10 * MS, 10), (10 * MS, 20 * MS, 20), (20 * MS, 34 * MS, 12)]
        clock = SegmentClock(anchors)
        tick = 15 * MS
        self.assertEqual(clock.align(tick), 27 * MS)
        cuts = [26 * MS, 40 * MS]
        self.assertEqual([bucket(t, 10 * MS, cuts) for t in
                          (tick + clock.earliest, clock.align(tick), tick + clock.latest)], [0, 1, 1])

    def test_rejects_ambiguous_boundary_and_truncated_receipts(self):
        data = RECEIPT_HEADER.pack(b"NLS1", 4) + b"".join(RECEIPT.pack(t, 1, 2, 3) for t in (1, 2, 2, 3))
        for invalid in (data, data[:-1]):
            with self.assertRaises(AssertionError):
                receipt_windows(invalid, 0, size=2)
