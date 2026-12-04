import unittest

from .summarize_worker_window import CommonClock, Span, epoch_ns, sweep


class WorkerWindowTest(unittest.TestCase):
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
