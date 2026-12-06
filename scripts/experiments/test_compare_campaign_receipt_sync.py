import unittest

from .compare_campaign_receipt_sync import sync_counts


class ReceiptSyncCountsTest(unittest.TestCase):
    def setUp(self):
        self.row = dict(warmAccepted=2400, campaignAccepted=100_000, mixedRealtimeApi={"count": 10}, matchedReceipts=102_460)
        self.before = {"1": 50, "2": 0, "3": 0, "4": 0, "5": 480}
        self.evidence = dict(sizeLimit=5, waitMs=1, before=self.before,
                             after={**self.before, "1": 60, "5": 20_480}, stored=102_460)

    def test_excludes_warmup_and_counts_a_checkpoint_once_for_all_its_receipts(self):
        values = sync_counts(self.evidence, 5, self.row)
        self.assertEqual(values["checkpointSyncs"], 20_010)
        self.assertEqual(values["campaignAndMixedReceipts"], 100_010)
        self.assertEqual(values["byGroupSize"][5], 20_000)

    def test_rejects_missing_receipt_in_a_reported_group(self):
        self.evidence["after"]["5"] -= 1
        with self.assertRaises(AssertionError):
            sync_counts(self.evidence, 5, self.row)

    def test_configuring_grouping_alone_is_insufficient(self):
        self.evidence["after"] = {**self.before, "1": 100_060}
        with self.assertRaisesRegex(AssertionError, "No receipt coalescing"):
            sync_counts(self.evidence, 5, self.row)
