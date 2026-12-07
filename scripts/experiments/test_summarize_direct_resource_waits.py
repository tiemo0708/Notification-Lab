import unittest

from .summarize_direct_resource_waits import flush_stats, linux_window, period


def sample(io, cpu):
    return {"mock": {"stallUs": {"some": io, "full": 0}, "devices": {},
                     "cpuStallUs": {"some": cpu, "full": 0},
                     "cpuStat": {"usage_usec": cpu * 2, "nr_throttled": 0, "throttled_usec": 0}}}


class DirectResourceWaitsTest(unittest.TestCase):
    def test_pressure_uses_elapsed_time_and_flush_mean_uses_counts(self):
        a, b, c = sample(0, 0), sample(500, 250), sample(500, 1750)
        rows = [{"linuxIntervalMs": ms, "linux": {"mock": linux_window(left, right, "mock", ms)},
                 "fileSync": {"h2Ledger": force, "innodb_data_file": flush_stats(0, 0)}}
                for left, right, ms, force in [(a, b, 1, flush_stats(1, 9)), (b, c, 3, flush_stats(3, 3))]]
        result = period(rows)
        self.assertEqual(result["linux"]["mock"]["ioSomePercent"], 12.5)
        self.assertEqual(result["linux"]["mock"]["cpuSomePercent"], 43.75)
        self.assertEqual(result["fileSync"]["h2Ledger"], {"count": 4, "totalMs": 12, "meanMs": 3})
        self.assertIsNone(result["fileSync"]["innodb_data_file"]["meanMs"])

    def test_counter_reset_is_rejected(self):
        with self.assertRaises(AssertionError):
            linux_window(sample(100, 100), sample(90, 120), "mock", 10)
