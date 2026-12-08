import unittest

from scripts.experiments.analyze_campaign_shared_disk import api_phases, api_summary, mysql_sync_change


class SharedDiskAnalysisTest(unittest.TestCase):
    def test_assigns_servlet_start_to_closed_upper_bound_and_keeps_outside_requests(self):
        requests = [dict(startAfterMillis=t, clientMillis=ms)
                    for t, ms in [(9, 1), (10, 1), (13, 50), (14, 51), (17, 5), (18, 1000)]]

        windows, outside = api_phases(requests, [3_000_000, 7_000_000], drain_start=10)

        self.assertEqual(windows, [requests[1:3], requests[3:5]])
        self.assertEqual(outside, [requests[0], requests[-1]])
        self.assertEqual(api_summary(windows[0], 50), dict(count=2, p95Ms=50, overBudget=0))
        self.assertEqual(api_summary(windows[1], 50), dict(count=2, p95Ms=51, overBudget=1))
        self.assertEqual(api_summary(requests, 50)["overBudget"], 2)

    def test_decomposes_fewer_syncs_and_slower_calls_without_dropping_the_negative_term(self):
        keys = ("innodb_log_file", "binlog", "innodb_data_file")
        first = {"syncs": {key: dict(callsPer10000=10, meanMs=1, sumMsPer10000=10) for key in keys}}
        last = {"syncs": {key: dict(callsPer10000=8, meanMs=3, sumMsPer10000=24) for key in keys}}

        change = mysql_sync_change(first, last)

        self.assertEqual(change["countEffectMsPer10000"], -12)
        self.assertEqual(change["durationEffectMsPer10000"], 54)
        self.assertEqual(change["totalMsPer10000"], 42)
