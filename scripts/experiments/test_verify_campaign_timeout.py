import json
import tempfile
import unittest
from pathlib import Path

from .verify_campaign_timeout import partial_acceptance, verify_witness


class TimeoutAcceptanceTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.cutoff = "2026-12-04T17:00:01.000000003Z"
        self.before = "2026-12-04T17:00:01.000000002Z"
        self.after = "2026-12-04T17:00:01.000000004Z"
        self.partial = dict(cutoffUtc=self.cutoff, targets=100_000, uniqueCampaignAccepted=2, lastAcceptedAtUtc=self.cutoff)
        self.report = dict(result="FAIL", failureType="HttpTimeoutException", targets=100_000,
                           scheduledAtUtc="2026-12-04T17:00:00Z", realtimeTimeoutAtUtc=self.cutoff,
                           partialMockAcceptance=self.partial)

    def write_witness(self, rows):
        path = self.root / "timeout-observations.tsv"
        path.write_text("ordinal\tfirstAcceptedAtUtc\treceiptMatched\n" +
                        "".join(f"{ordinal}\t{stamp}\t{matched}\n" for ordinal, stamp, matched in rows))
        return path

    def test_inclusive_cutoff_out_of_order_and_later_receipt(self):
        (self.root / "partial-mock-acceptance.json").write_text(json.dumps(self.partial))
        witness = self.write_witness([(12, self.after, "true"), (2, self.cutoff, "true"), (98, self.before, "true")])
        actual = verify_witness(witness, partial_acceptance(self.report, self.root))
        self.assertEqual((actual["matchedReceiptsAtOrBeforeCutoff"], actual["observedAfterCutoff"]), (2, 1))

    def test_different_recipients_can_share_a_timestamp(self):
        witness = self.write_witness([(11, self.cutoff, "true"), (22, self.cutoff, "true")])
        self.assertEqual(verify_witness(witness, self.partial)["matchedReceiptsAtOrBeforeCutoff"], 2)

    def test_replayed_ordinal_missing_receipt_and_incorrect_last_are_detected(self):
        for rows in ([(2, self.cutoff, "true"), (2, self.before, "true")],
                     [(2, self.cutoff, "false"), (3, self.before, "true")],
                     [(5, self.before, "true"), (3, self.before, "true")]):
            with self.subTest(rows=rows), self.assertRaises(AssertionError):
                verify_witness(self.write_witness(rows), self.partial)

    def test_zero_and_unknown_are_distinct(self):
        self.assertIsNone(partial_acceptance({"result": "FAIL"}, self.root))
        self.partial.update(uniqueCampaignAccepted=0, lastAcceptedAtUtc=None)
        (self.root / "partial-mock-acceptance.json").write_text(json.dumps(self.partial))
        witness = self.write_witness([(73, self.after, "true")])
        self.assertEqual(verify_witness(witness, partial_acceptance(self.report, self.root))["matchedReceiptsAtOrBeforeCutoff"], 0)
        del self.report["partialMockAcceptance"]
        with self.assertRaises(AssertionError):
            partial_acceptance(self.report, self.root)
