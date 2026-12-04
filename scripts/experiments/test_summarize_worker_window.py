import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from .summarize_worker_window import (
    ANCHOR,
    HEADER,
    RECORD,
    RESULT_SQL_KINDS,
    CommonClock,
    Span,
    distribution,
    epoch_ns,
    load_trace,
    read_monotonic_trace,
    result_sql_breakdown,
    sweep,
)


class WorkerWindowTest(unittest.TestCase):
    @staticmethod
    def read_sample(version, records):
        anchors = [(0, 10_000, 5), (100, 10_100, 5), (1000, 11_000, 5)]
        data = HEADER.pack(version, len(records), 0, len(anchors))
        data += b"".join(ANCHOR.pack(*row) for row in anchors)
        data += b"".join(RECORD.pack(*row) for row in records)
        with TemporaryDirectory() as directory:
            path = Path(directory) / "worker.bin"
            path.write_bytes(data)
            return load_trace(path)[0]

    def test_versions_distinguish_batch_size_and_sql_kind(self):
        records = [(3, 0, 5, 0, 100, 220), (3, 2, 0, 0, 102, 150)]
        legacy = self.read_sample(b"NLW1", records)
        self.assertEqual(legacy[0].batch, 5)
        self.assertIsNone(legacy[1].sql_kind)
        self.assertIsNone(result_sql_breakdown(legacy, 0, 20_000, 1))
        tagged = self.read_sample(b"NLW2", records + [(3, 2, 2, 0, 150, 170)])
        self.assertEqual(
            (tagged[0].batch, tagged[1].sql_kind, tagged[2].sql_kind), (5, "OTHER", "TASK_LOCK")
        )
        self.assertEqual(tagged[2].batch, 0)
        for version, record in ((b"NLW1", (3, 2, 1)), (b"NLW2", (3, 2, 5)), (b"NLW2", (1, 2, 1))):
            with self.subTest(version=version, record=record), self.assertRaises(AssertionError):
                self.read_sample(version, [(*record, 0, 100, 200)])

    def test_monotonic_duration_survives_wall_clock_step_but_overlap_rejects_it(self):
        anchors = [(0, 10_000, 5), (100, 10_100, 5), (1000, 2_011_000, 5)]
        data = HEADER.pack(b"NLW2", 1, 0, len(anchors))
        data += b"".join(ANCHOR.pack(*row) for row in anchors)
        data += RECORD.pack(3, 2, 3, 0, 110, 160)
        with TemporaryDirectory() as directory:
            path = Path(directory) / "worker.bin"
            path.write_bytes(data)
            with self.assertRaisesRegex(AssertionError, "Clock moved"):
                load_trace(path)
            spans, _, trace = read_monotonic_trace(path)
        self.assertEqual(trace["dropped"], 0)
        self.assertEqual(spans[0].sql_kind, "NOTIFICATION_UPDATE")
        row = distribution(spans, None, None, 1)
        self.assertEqual(row["totalMs"], 0.00005)
        self.assertNotIn("insideWindowMs", row)

    def test_result_queries_reconcile_counts_and_keep_unknown_or_failed_work(self):
        spans = [
            Span("RESULT", "SQL", 0, n, sql_kind=k)
            for k, n in zip(RESULT_SQL_KINDS[1:], (10, 20, 30, 40))
        ]
        spans.append(Span("ADMITTED", "SQL", 0, 200))
        summary = result_sql_breakdown(spans, 0, 30, 1)
        self.assertTrue(summary["matchesFourStatementBaseline"])
        update = summary["statements"]["ATTEMPT_UPDATE"]
        self.assertAlmostEqual(update["shareOfResultSqlPercent"], 40.0)
        self.assertAlmostEqual(update["insideWindowMs"] * 1e6, 30)
        self.assertAlmostEqual(update["p99Ms"] * 1e6, 40)
        spans.append(Span("RESULT", "SQL", 0, 7, failed=True, sql_kind="OTHER"))
        summary = result_sql_breakdown(spans, 0, 50, 1)
        self.assertFalse(summary["matchesFourStatementBaseline"])
        self.assertEqual(summary["otherCalls"], 1)
        self.assertEqual(summary["statements"]["OTHER"]["failures"], 1)
        with self.assertRaises(AssertionError):
            result_sql_breakdown(spans + [Span("RESULT", "SQL", 0, 10)], 0, 50, 1)

    def test_coincident_events_clipping_and_overlapping_transactions(self):
        spans = [
            Span("HTTP", "CALL", -5, 2),
            Span("HTTP", "CALL", 1, 4),
            Span("HTTP", "CALL", 2, 3),
            Span("HTTP", "CALL", 2, 3),
            Span("HTTP", "CALL", 2, 3),
            Span("HTTP", "CALL", 8, 12),
            Span("ADMITTED", "CALL", 3, 7),
            Span("ADMITTED", "COMMIT", 5, 7),
            Span("RESULT", "CALL", 4, 7),
            Span("RESULT", "SQL", 4, 6),
        ]
        data = sweep(spans, 0, 10)
        rows = data["bins"]
        self.assertEqual([round(r["durationMs"] * 1e6) for r in rows], [4, 4, 1, 0, 1])
        self.assertAlmostEqual(data["meanHttpConcurrency"], 1)
        zero = rows[0]["overlapMs"]
        self.assertEqual(round(zero["anyDbTransaction"] * 1e6), 3)
        self.assertEqual(round(zero["anySql"] * 1e6), 2)
        self.assertEqual(round(zero["anyCommit"] * 1e6), 2)
        self.assertEqual(round(zero["sqlOrCommit"] * 1e6), 3)

    def test_rejects_fifth_simultaneous_request_and_uncovered_commit(self):
        with self.assertRaises(AssertionError):
            sweep([Span("HTTP", "CALL", 1, 3)] * 5, 0, 4)
        with self.assertRaises(AssertionError):
            sweep([Span("RESULT", "COMMIT", 1, 3)], 0, 4)

    def test_independent_monotonic_origins_align_to_epoch_and_clock_step_fails(self):
        wall = epoch_ns("2026-12-04T00:00:00.123456789Z")
        self.assertEqual(wall, epoch_ns("2026-12-04T09:00:00.123456789+09:00"))
        for origin in (0, 34000000000):
            clock = CommonClock([(origin, wall, 60), (origin + 1000, wall + 1002, 70)])
            self.assertEqual(clock.epoch(origin + 500), wall + 501)
        with self.assertRaises(AssertionError):
            CommonClock([(0, wall, 60), (1000, wall + 2000000, 70)])

    def test_long_wait_after_warmup_is_outside_active_clock_drift_check(self):
        wall = epoch_ns("2026-12-04T00:00:00Z")
        first = 110_000_000_000
        last = first + 10_000_000_000
        anchors = [
            (0, wall, 84),
            (first, wall + first + 1_100_000, 84),
            (last, wall + last + 1_300_000, 84),
        ]
        clock = CommonClock(anchors, warm_checkpoint=True)
        self.assertEqual(max(clock.capture_offsets) - min(clock.capture_offsets), 200_000)
        self.assertEqual(clock.epoch(first), wall + first + 1_100_000)
        with self.assertRaises(AssertionError):
            CommonClock([*anchors[:2], (last, wall + last + 2_200_000, 84)], warm_checkpoint=True)
