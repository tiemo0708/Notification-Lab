import unittest

from .summarize_mock_memory import COMPOSITION, COUNTERS, profile


def tick(ms, values, width=1):
    def utc(t):
        return f"2026-12-04T00:00:{t // 1000:02}.{t % 1000:03}Z"

    return {"fromUtc": utc(ms), "toUtc": utc(ms + width), "values": values}


def gauges(anon, events):
    return {
        **dict.fromkeys(COMPOSITION, 0),
        **dict.fromkeys(COUNTERS, 0),
        "anon": anon,
        "event.max": events,
        "memory.peak": 1000,
    }


class MockMemoryTest(unittest.TestCase):
    def setUp(self):
        first, last = gauges(100, 17), gauges(40, 22)
        last.update({"pgsteal": 256, "pgsteal_direct": 128, "psi.some": 15000, "psi.full": 4500})
        for row in first, last:
            row.update(
                {
                    "kernelPageBytes": 4096,
                    "heap.used": 1,
                    "heap.committed": 2,
                    "heap.max": 3,
                }
            )
        self.window = {
            "start": {**tick(10, first), "mockMemory": first},
            "end": {**tick(310, last), "mockMemory": last},
        }
        self.samples = [
            tick(0, gauges(999, 100)),
            tick(100, gauges(80, 20)),
            tick(200, gauges(50, 20)),
            tick(320, gauges(999, 100)),
        ]

    def test_lower_gauges_lifetime_peak_and_counter_deltas(self):
        result = profile(self.window, self.samples, 300)
        self.assertEqual(result["counterDeltas"]["event.max"], 5)
        self.assertEqual(result["directReclaimedMiB"], 0.5)
        self.assertEqual(result["totalReclaimedMiB"], 1)
        self.assertEqual(result["memorySomePercent"], 5)
        self.assertEqual(result["memoryFullPercent"], 1.5)
        summary = result["timeline"]
        self.assertEqual(summary["interiorSamples"], 2)
        self.assertEqual(summary["intervalsWithLimitEvents"], 2)
        self.assertEqual(summary["atEndOfIntervalsWithLimitEventsBytes"]["anon"]["median"], 60)
        self.assertEqual(summary["atEndOfIntervalsWithoutLimitEventsBytes"]["anon"]["median"], 50)
        self.assertEqual(summary["allObservedBytes"]["anon"]["max"], 100)
        self.assertNotIn("memory.peak", summary["allObservedBytes"])

    def test_excludes_a_sample_straddling_the_final_boundary(self):
        self.samples.insert(3, tick(305, gauges(999, 999), width=7))
        self.assertEqual(profile(self.window, self.samples, 300)["timeline"]["interiorSamples"], 2)

    def test_rejects_resets_even_between_matching_endpoint_totals(self):
        self.samples[2]["values"]["event.max"] = 19
        with self.assertRaisesRegex(AssertionError, "counter reset"):
            profile(self.window, self.samples, 300)

    def test_reports_long_gaps_without_attributing_their_events(self):
        with self.assertRaisesRegex(AssertionError, "No complete"):
            profile(self.window, self.samples[:1], 300)
        self.window["end"].update(tick(850, self.window["end"]["mockMemory"]))
        result = profile(self.window, self.samples[:3], 840)
        self.assertEqual(result["counterDeltas"]["event.max"], 5)
        t = result["timeline"]
        self.assertEqual(t["excludedLongIntervals"], [{"spanMs": 651, "limitEvents": 2}])
        self.assertEqual(t["limitEventsInEligibleIntervals"], 3)

    def test_no_event_intervals_are_distinct_from_zero_memory(self):
        for t in self.samples:
            t["values"]["event.max"] = 17
        self.window["end"]["mockMemory"]["event.max"] = 17
        timeline = profile(self.window, self.samples, 300)["timeline"]
        self.assertEqual(timeline["intervalsWithLimitEvents"], 0)
        self.assertEqual(timeline["atEndOfIntervalsWithLimitEventsBytes"], {})
