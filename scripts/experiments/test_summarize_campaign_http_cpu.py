import unittest

from .summarize_campaign_http_cpu import calls_without_stages, check_nested, cpu_window, duration_stats


class CampaignHttpCpuTest(unittest.TestCase):
    def test_timeout_remains_in_all_calls_even_when_its_headers_were_never_observed(self):
        self.assertEqual(calls_without_stages([2, 2, 1200], [2, 2], {"CLIENT_TO_HEADERS": 1}), [1200])
        with self.assertRaises(AssertionError):
            calls_without_stages([2, 1200], [2, 2], {})
        with self.assertRaises(AssertionError):
            calls_without_stages([2, 1200], [2], {})

    def window(self):
        initial = dict(
            usage_usec=200,
            cpu_some_usec=50,
            cpu_full_usec=4,
            io_some_usec=1,
            nr_throttled=0,
            nr_periods=0,
            throttled_usec=0,
        )
        final = dict(
            usage_usec=2_000_200,
            cpu_some_usec=250_050,
            cpu_full_usec=100_004,
            io_some_usec=50_001,
            nr_throttled=2,
            nr_periods=10,
            throttled_usec=70_000,
        )
        return {
            "start": {
                "fromUtc": "2026-12-04T00:00:00Z",
                "toUtc": "2026-12-04T00:00:00.002Z",
                "fromNanos": 0,
                "toNanos": 2_000_000,
                "groups": {"app": initial.copy(), "mysql": initial.copy()},
            },
            "end": {
                "fromUtc": "2026-12-04T00:00:01Z",
                "toUtc": "2026-12-04T00:00:01.002Z",
                "fromNanos": 1_000_000_000,
                "toNanos": 1_002_000_000,
                "groups": {"app": final.copy(), "mysql": final.copy()},
            },
        }

    def test_counter_deltas_use_monotonic_elapsed_and_microsecond_units(self):
        out = cpu_window(self.window(), "2026-12-04T00:00:00Z", {"first": 10, "last": 995})
        self.assertEqual(out["elapsedMs"], 1000)
        self.assertEqual(out["endReadMsAfterLastAcceptance"], 5)
        self.assertEqual(out["readBracketsMs"], [2, 2])
        cpu = out["groups"]["mysql"]
        self.assertEqual(
            (cpu["averageCores"], cpu["cpuSomePercent"], cpu["cpuFullPercent"], cpu["ioSomePercent"]),
            (2, 25, 10, 5),
        )
        self.assertEqual(cpu["counterDeltas"]["nr_throttled"], 2)

    def test_rejects_counter_reset_and_window_ending_before_last_receipt(self):
        samples = self.window()
        with self.assertRaisesRegex(AssertionError, "misses acceptances"):
            cpu_window(samples, "2026-12-04T00:00:00Z", {"first": 10, "last": 1001})
        samples["end"]["groups"]["app"]["cpu_some_usec"] = 0
        with self.assertRaisesRegex(AssertionError, "counter reset"):
            cpu_window(samples, "2026-12-04T00:00:00Z", {"first": 10, "last": 995})

    def test_aligned_request_rows_and_nearest_rank(self):
        check_nested({"servlet": [5, 10], "lock": [2, 4], "delay": [3, 5]}, "servlet", "lock", "delay")
        # Averages alone hide one row that exceeds its parent.
        with self.assertRaises(AssertionError):
            check_nested(
                {"servlet": [5, 10], "lock": [5, 1], "delay": [1, 1]}, "servlet", "lock", "delay"
            )
        stats = duration_stats([n * 1_000_000 for n in range(1, 21)])
        self.assertEqual(
            (stats["p50Ms"], stats["p95Ms"], stats["p99Ms"], stats["meanMs"]), (10, 19, 20, 10.5)
        )
