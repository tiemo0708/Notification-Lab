import unittest

from .summarize_direct_timeout_io import MS, longest_force_overlap, mysql_bins, period, timed_mysql_spans


class DirectTimeoutIoTest(unittest.TestCase):
    def test_cutoff_excludes_later_mysql_bin_and_clips_h2_still_in_flight(self):
        clock = [(i * MS, i * MS + 2) for i in (0, 200, 400, 600)]
        marks = [{"timerEndPs": t} for t in (1, 201, 401, 601)]
        mysql = mysql_bins({"binlog": [[160, 201, 41], [250, 370, 120], [300, 460, 160]],
                            "innodb_log_file": []}, marks)
        fields = ["writes", "writeMs", "inFlight", "busyMs", "weightedIoMs", "flushes", "flushMs"]
        disk = [{"devices": {"254:0": [3*i, 4*i, i, 6*i, 8*i, None, None]}} for i in range(4)]
        r = period(100*MS, 490*MS, [(450*MS, 550*MS, 4)], 4, disk, clock, clock, mysql, fields)
        self.assertEqual(r["h2"]["completed"]["count"], 0)
        self.assertEqual(r["h2"]["sameServletThreadOverlap"]["maxMs"], 40)
        self.assertEqual(r["mysql"]["binlog"]["completedInside"]["count"], 1)
        self.assertEqual(r["mysql"]["binlog"]["possiblyInside"]["count"], 3)
        self.assertEqual(r["diskIntervals"], 1)
        self.assertEqual(r["diskCoveredMs"], 200)
        self.assertEqual(r["devices"]["254:0"]["writes"], 3)
        self.assertEqual(r["devices"]["254:0"]["busyPercent"], 3)
        self.assertIsNone(r["devices"]["254:0"]["flushes"])

    def test_sync_ending_after_timeout_and_work_after_servlet_exit(self):
        clock = [(i*MS, i*MS+2) for i in (0, 200, 400, 600, 800)]
        marks = [{"timerEndPs": i+1} for i in (0, 200, 400, 600, 800)]
        raw = {"binlog": [[2, 751, 749]], "innodb_log_file": []}
        disks = [{"devices": {}} for _ in clock]
        r = period(250*MS, 500*MS, [(330*MS, 370*MS, 4), (401*MS, 480*MS, 4)], 4,
                   disks, clock, clock, mysql_bins(raw, marks), [], servlet=(300*MS, 350*MS),
                   mysql_spans=timed_mysql_spans(raw, marks, clock))
        self.assertEqual(r["h2"]["sameServletThreadOverlap"]["maxMs"], 20)
        self.assertEqual(r["mysql"]["binlog"]["completedInside"]["count"], 0)
        self.assertEqual(r["mysql"]["binlog"]["possiblyOverlapping"]["count"], 1)
        self.assertEqual(r["mysql"]["binlog"]["certainlySpanningWindow"], 1)

    def test_mysql_marker_order_and_tail_bounds_are_required(self):
        with self.assertRaises(AssertionError):
            mysql_bins({"binlog": [], "innodb_log_file": []}, [{"timerEndPs": 5}, {"timerEndPs": 3}])
        with self.assertRaises(AssertionError):
            mysql_bins({"binlog": [[5, 11, 6]], "innodb_log_file": []}, [{"timerEndPs": 4}, {"timerEndPs": 10}])

    def test_no_complete_sample_is_distinct_from_zero_observed_wait(self):
        clock = [(0, 3), (1100*MS, 1150*MS)]
        marks = [{"timerEndPs": 1}, {"timerEndPs": 100}]
        raw = {"binlog": [[40, 60, 20]], "innodb_log_file": []}
        disk = [{"devices": {"254:0": [1, 2, 3, 0]}} for _ in clock]
        result = period(100*MS, 1050*MS, [], None, disk, clock, clock, mysql_bins(raw, marks),
                        ["writes", "busyMs", "weightedIoMs", "inFlight"])
        self.assertEqual(result["mysqlCoverageBoundsMs"], [0, 0])
        self.assertIsNone(result["mysql"]["binlog"]["completedInside"]["maxMs"])
        self.assertEqual(result["mysql"]["binlog"]["possiblyInside"]["count"], 1)
        self.assertIsNone(result["devices"]["254:0"]["writes"])

    def test_common_io_is_clipped_to_client_and_to_conservative_clock_bounds(self):
        mysql = {"binlog": [((0, 60), (250, 300), 270)], "innodb_log_file": [((10, 80), (270, 300), 260)]}
        out = longest_force_overlap(40, 240, [(50, 260, 9)], mysql, 7)
        self.assertFalse(out["sameServletThread"])
        self.assertEqual(out["overlapMs"], 190/MS)
        self.assertEqual(out["mysql"]["binlog"]["overlapAtLeastMs"], 180/MS)
        self.assertEqual(out["commonWithBothLogsAtLeastMs"], 160/MS)
