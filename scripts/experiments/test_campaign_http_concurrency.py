import unittest

from . import test_campaign_write_limits as db_fixture
from .compare_campaign_http_concurrency import CAMPAIGN_HTTP_LIMIT, measured_http_worker, verify_settings


class CampaignHttpConcurrencyTest(unittest.TestCase):
    def test_worker_limit_is_the_only_flag_change(self):
        common = ["--reference-flag"]
        reference = dict(flags=common, peerFlags=common, probeSpacingMs=200)
        option = CAMPAIGN_HTTP_LIMIT + "3"
        actual = dict(reference, flags=[*common, option], peerFlags=[*common, option])
        verify_settings(actual, reference, 3)
        with self.assertRaises(AssertionError):
            verify_settings(dict(actual, peerFlags=common), reference, 3)
        with self.assertRaises(AssertionError):
            verify_settings(dict(actual, probeSpacingMs=100), reference, 3)

    def test_observed_peak_excludes_warmup_and_reconciles_calls_with_worker_timer(self):
        before, after = db_fixture.CampaignWriteLimitTest().boundaries(1)
        for snapshot, counts in ((before, [3, 2, 1]), (after, [4, 9, 1])):
            snapshot["campaignHttpCalls"] = dict(
                limit=3, queueLimit=10, active=0, queued=0, startsByConcurrency=counts, finished=sum(counts),
            )
            snapshot["stages"]["worker.provider"] = {"count": sum(counts)}
        row = measured_http_worker(before, after, 3)
        self.assertEqual([1, 7, 0], row["startsByConcurrency"])
        self.assertEqual(2, row["peak"])
        after["stages"]["worker.provider"]["count"] -= 1
        with self.assertRaises(AssertionError):
            measured_http_worker(before, after, 3)
