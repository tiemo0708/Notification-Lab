from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from scripts.experiments.summarize_campaign_commit_file_overlap import (
    FLAG, JUNIT, RECORD, check_options, overlaps, read_trace, timer_bounds, union_ms, witness,
)


class CampaignCommitFileOverlapTest(unittest.TestCase):
    def test_only_the_test_wall_clock_limit_may_differ_from_the_reference(self):
        reference = {"flags":[JUNIT+"10m","-Dquota=1000"], "peerFlags":["-Dquota=1000"]}
        self.assertEqual(check_options([JUNIT+"20m", FLAG, "-Dquota=1000"], [FLAG,"-Dquota=1000"], reference), "20m")
        with self.assertRaises(AssertionError):
            check_options([JUNIT+"20m", FLAG, "-Dquota=1200"], [FLAG,"-Dquota=1000"], reference)

    def test_witness_preserves_event_endpoint_uncertainty_and_background_ownership(self):
        clock = ([0,10,20,30,40], [1,11,21,31,41], [100,200,300,400,500])
        report = {"commitFileOverlap":{"scheduledNanos":0,"commitSpans":[(5,35,9,0)]}}
        row = {"probe":1, "commitMs":30/1e6, "commitStartAfterScheduleMs":5/1e6}
        files = [(180,410,"redo",0), (300,400,"binlog",9)]
        data = witness(report, clock, files, row)["files"]
        self.assertEqual(data["redo"]["startAfterScheduleRangeMs"], [0,11/1e6])
        self.assertEqual(data["redo"]["endAfterScheduleRangeMs"], [30/1e6,41/1e6])
        self.assertEqual(data["redo"]["overlapAtLeastMs"], 200/1e9)
        self.assertTrue(data["redo"]["background"])
        self.assertTrue(data["binlog"]["sameSession"])

    def test_rejects_gap_between_retained_mysql_batches(self):
        meta = dict(stopped=True, pendingAtLastCommitFence=0, marks=3, syncs=1, retainedBatches=2)
        events = [(b"A",10,12,100), (b"A",30,32,300), (b"R",180,220,0), (b"W",100,300,1),
                  (b"A",50,52,500), (b"W",300,500,2)]
        with TemporaryDirectory() as tmp:
            path = Path(tmp) / "trace.bin"
            path.write_bytes(b"".join(RECORD.pack(*row) for row in events))
            self.assertEqual(read_trace(path, meta)[2]["validatedBatches"], 2)
            events[-1] = (b"W", 301, 500, 2)
            path.write_bytes(b"".join(RECORD.pack(*row) for row in events))
            with self.assertRaises(AssertionError):
                read_trace(path, meta)

    def test_marker_query_latency_is_included_in_endpoint_bounds(self):
        clock = ([10, 30, 50], [15, 35, 55], [100, 200, 300])
        self.assertEqual(timer_bounds(clock, 32), (100, 300))
        self.assertEqual(timer_bounds(clock, 45), (200, 300))
        with self.assertRaises(AssertionError):
            timer_bounds(clock, 56)

    def test_relation_is_conservative_for_every_possible_clock_mapping(self):
        for start, end in [((10, 20), (30, 40)), ((10, 30), (20, 40)), ((10, 30), (10, 30))]:
            windows = [(a,b) for a in range(start[0], start[1]+1)
                       for b in range(end[0], end[1]+1) if a < b]
            for a in range(5, 46, 5):
                for b in range(a+1, 47, 5):
                    with self.subTest(start=start, end=end, event=(a,b)):
                        cases = [a < y and b > x for x,y in windows]
                        states, lower, _ = overlaps(start, end, [(a,b,"redo",0)], 7)
                        if states["either"] == "definite":
                            self.assertTrue(all(cases))
                        elif states["either"] == "none":
                            self.assertFalse(any(cases))
                        self.assertLessEqual(lower * 1e9, min(max(0,min(b,y)-max(a,x)) for x,y in windows))

    def test_union_counts_overlapping_files_once_and_checks_session(self):
        events = [(130,160,"redo",0), (140,170,"binlog",7), (150,175,"binlog",9),
                  (100,105,"redo",-1), (195,195,"binlog",7)]
        states, lower, own = overlaps((100,120), (180,200), events, 7)
        self.assertEqual(states["sameSessionBinlog"], "definite")
        self.assertEqual(states["backgroundRedo"], "definite")
        self.assertAlmostEqual(lower * 1e9, 45)
        self.assertAlmostEqual(own * 1e9, 30)
        states, _, _ = overlaps((100,120), (180,200), [(100,105,"binlog",7),(200,205,"redo",0)], 7)
        self.assertEqual(states["sameSessionBinlog"], "possibleOnly")
        self.assertEqual(states["redo"], "none")
        self.assertEqual(union_ms([]), 0)
