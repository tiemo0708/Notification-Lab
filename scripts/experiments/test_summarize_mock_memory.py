import hashlib
import json
from pathlib import Path
import tempfile
import unittest

from .summarize_mock_memory import (
    COMPOSITION,
    COUNTERS,
    PROFILE_FLAG,
    check_peer_flags,
    profile,
    profile_evidence,
    profile_pairs,
)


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

    def test_disabled_profile_requires_no_trace_or_boundary_gauges(self):
        disabled = {side: {} for side in ("start", "end")}
        with tempfile.TemporaryDirectory() as directory:
            case = Path(directory)
            self.assertEqual(profile_evidence(case, disabled, 300, [], False), (None, {}))
            with self.assertRaisesRegex(AssertionError, "boundary"):
                profile_evidence(case, {**disabled, "end": self.window["end"]}, 300, [], False)
            (case / "mock-memory-samples.json").write_text("[]")
            with self.assertRaisesRegex(AssertionError, "traces"):
                profile_evidence(case, disabled, 300, [], False)

    def test_enabled_profile_checks_setting_trace_and_both_boundaries(self):
        with tempfile.TemporaryDirectory() as directory:
            case = Path(directory)
            payload = json.dumps(self.samples).encode()
            (case / "mock-memory-samples.json").write_bytes(payload)
            memory, checksums = profile_evidence(case, self.window, 300, [PROFILE_FLAG], True)
            self.assertEqual(memory["timeline"]["interiorSamples"], 2)
            self.assertEqual(checksums["memorySamples"], hashlib.sha256(payload).hexdigest())
            with self.assertRaisesRegex(AssertionError, "flag"):
                profile_evidence(case, self.window, 300, [], True)
            with self.assertRaisesRegex(AssertionError, "boundary"):
                profile_evidence(case, {**self.window, "start": {}}, 300, [PROFILE_FLAG], True)

    def test_boundaries_only_keeps_counter_deltas_without_inventing_samples(self):
        with tempfile.TemporaryDirectory() as directory:
            case = Path(directory)
            memory, checksums = profile_evidence(case, self.window, 300, [], False, require_boundaries=True)
            self.assertEqual(memory["counterDeltas"]["event.max"], 5)
            self.assertEqual(memory["directReclaimedMiB"], 0.5)
            self.assertNotIn("timeline", memory)
            self.assertEqual(checksums, {})
            with self.assertRaisesRegex(AssertionError, "boundary"):
                profile_evidence(case, {**self.window, "end": {}}, 300, [], False, require_boundaries=True)
            (case / "mock-memory-samples.json").write_text("[]")
            with self.assertRaisesRegex(AssertionError, "traces"):
                profile_evidence(case, self.window, 300, [], False, require_boundaries=True)

    def test_null_or_empty_periodic_trace_does_not_pass_as_boundaries_only(self):
        with tempfile.TemporaryDirectory() as directory:
            case = Path(directory)
            for payload in ("null", "[]"):
                with self.subTest(payload=payload):
                    (case / "mock-memory-samples.json").write_text(payload)
                    with self.assertRaisesRegex(AssertionError, "periodic"):
                        profile_evidence(
                            case, self.window, 300, [PROFILE_FLAG], True, require_boundaries=True
                        )

    def test_peer_flags_keep_mock_boundaries_and_worker_settings_in_both_modes(self):
        workload = "-Dcampaign.delivery.campaignRate=1000"
        peers = [PROFILE_FLAG, workload]
        check_peer_flags(peers, ["-Xmx768m", workload])
        check_peer_flags(peers, ["-Xmx768m", PROFILE_FLAG, workload])
        with self.assertRaisesRegex(AssertionError, "boundary"):
            check_peer_flags([workload], [workload])
        with self.assertRaisesRegex(AssertionError, "workload"):
            check_peer_flags(peers, ["-Dcampaign.delivery.campaignRate=200"])

    def test_adjacent_pairs_use_the_off_run_as_denominator_in_both_orders(self):
        rows = [
            {
                "run": str(i),
                "memoryProfileEnabled": on,
                "acceptanceMs": {"last": last, "p95": last - 1},
                "mixedRealtimeApi": {"p95": api},
            }
            for i, (on, last, api) in enumerate(
                ((False, 20, 10), (True, 30, 12), (True, 8, 6), (False, 10, 7)), 1
            )
        ]
        a, b = profile_pairs(rows)
        self.assertEqual((a["offRun"], a["onRun"], a["lastChangePercent"]), ("1", "2", 50))
        self.assertEqual((b["offRun"], b["onRun"], b["lastChangePercent"]), ("4", "3", -20))
        self.assertEqual((a["apiP95OnMinusOffMs"], b["apiP95OnMinusOffMs"]), (2, -1))
        with self.assertRaises(AssertionError):
            profile_pairs([rows[1], rows[0], *rows[2:]])
