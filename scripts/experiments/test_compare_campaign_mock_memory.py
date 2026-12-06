import unittest

from .compare_campaign_mock_memory import ORDER, paired_differences


class MockMemoryOrderTest(unittest.TestCase):
    def trials(self):
        return [{"run": str(i), "mockRamMiB": mib, "status": "completed", "acceptanceMs": {"last": elapsed}}
                for i, (mib, elapsed) in enumerate(zip(ORDER, (130_000, 119_000, 127_000, 121_000)), 1)]

    def test_signed_difference_always_subtracts_the_adjacent_control(self):
        pairs = paired_differences(self.trials())
        self.assertEqual([p["largerMinusControlLastMs"] for p in pairs], [-11_000, 6_000])
        self.assertEqual([(p["control"], p["larger"]) for p in pairs], [("1", "2"), ("4", "3")])

    def test_an_interrupted_control_keeps_its_pair_unscored(self):
        trials = self.trials()
        trials[3].update(status="interrupted", acceptanceMs=None)
        self.assertEqual([p["largerMinusControlLastMs"] for p in paired_differences(trials)], [-11_000, None])
