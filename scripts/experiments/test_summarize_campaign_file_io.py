import unittest

from .summarize_campaign_file_io import FILES, history_delta, linux_delta, period


class FileIoTest(unittest.TestCase):
    def test_only_syncs_count_and_unseen_events_remain_visible(self):
        zero = dict.fromkeys(FILES, 0)
        first = {"cursor": 10, "beforeFileCounts": zero, "afterFileCounts": zero}
        end = {**zero, FILES[0]: 7}
        last = {"cursor": 15, "beforeFileCounts": end, "afterFileCounts": end,
                "history": {"previousCursorRows": 1, "files": {
                    FILES[0]: {"events": 6, "syncs": 2, "syncPicoseconds": 1000}}}}
        row = history_delta(first, last)[FILES[0]]
        self.assertEqual((row["events"], row["syncs"], row["outsideReference"]), (6, 2, 1))
        last["history"]["previousCursorRows"] = 0
        with self.assertRaises(AssertionError):
            history_delta(first, last)

    def test_device_layers_and_pressure_are_separate(self):
        before = {"mock": {"stallUs": {"some": 1_000, "full": 400}, "devices": {"8:0": {"wbytes": 100}}}}
        after = {"mock": {"stallUs": {"some": 6_000, "full": 1_400},
                          "devices": {"8:0": {"wbytes": 300}, "253:0": {"wbytes": 200}}}}
        delta = linux_delta(before, after, "mock", 100)
        self.assertEqual(delta["somePercent"], 5.0)
        self.assertEqual(delta["fullPercent"], 1.0)
        self.assertEqual(delta["devices"], {"8:0": {"wbytes": 200}, "253:0": {"wbytes": 200}})

    def test_period_weights_syncs_by_calls_and_pressure_by_observed_time(self):
        def window(elapsed, calls, sync_ms, stall_us):
            return {"durationMs": elapsed, "linuxIntervalMs": elapsed,
                    "linux": {r: {"stallUs": {"some": stall_us}} for r in ("mock", "mysql")},
                    "h2FileForce": {"count": calls, "totalMs": sync_ms},
                    "mysqlFileWaits": {k.split("/")[-1]: {"syncs": calls, "syncTotalMs": sync_ms} for k in FILES}}
        result = period([window(10, 1, 4, 1_000), window(30, 9, 6, 9_000)])
        self.assertEqual(result["syncs"]["binlog"]["meanMs"], 1)
        self.assertEqual(result["linuxSomePercent"]["mock"], 25)
