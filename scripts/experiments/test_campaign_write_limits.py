import unittest
from copy import deepcopy

from .compare_campaign_write_limits import COUNTERS, LEAD, OPTION, measured_gate, verify_options


def snapshot(limit):
    gate = dict.fromkeys(COUNTERS, 0)
    gate.update(limit=limit, active=0, waiting=0)
    bins = {str(size): 0 for size in range(1, 6)}
    return dict(
        campaignWrites=gate,
        completed=0,
        claimCommitsBySize=bins.copy(),
        groupedResultCommitsBySize=bins.copy(),
        stages={
            name: {"count": 0}
            for name in ("worker.complete", "worker.claim.admitted", "worker.claim.initial")
        },
    )


class CampaignWriteLimitTest(unittest.TestCase):
    def boundaries(self, limit):
        before = snapshot(limit)
        before["campaignWrites"]["enteredAtOne"] = before["campaignWrites"]["committed"] = 10
        before["campaignWrites"]["groupedClaims"] = 10
        before["claimCommitsBySize"]["5"] = 10
        after = deepcopy(before)
        after["campaignWrites"].update(
            enteredAtOne=14,
            committed=14,
            groupedClaims=12,
            groupedResults=2,
            readOnly=4,
            contended=2,
            waitNanos=2_000_000,
        )
        after["claimCommitsBySize"]["5"] += 2
        after["groupedResultCommitsBySize"]["5"] = 2
        after["completed"] = 10
        for stage in after["stages"].values():
            stage["count"] = 2
        return before, after

    def test_uses_measured_window_and_physical_batch_counters(self):
        row = measured_gate(*self.boundaries(1), 1)
        self.assertEqual(
            (4, 1, 0.5), (row["committed"], row["observedPeak"], row["meanAdmissionWaitMsPerWrite"])
        )
        self.assertEqual(1, row["meanContendedWaitMs"])

    def test_over_limit_or_unbalanced_permits_cannot_pass(self):
        before, after = self.boundaries(1)
        after["campaignWrites"].update(enteredAtOne=13, enteredAtTwo=1)
        with self.assertRaises(AssertionError):
            measured_gate(before, after, 1)
        before, after = self.boundaries(2)
        after["campaignWrites"]["active"] = 1
        with self.assertRaises(AssertionError):
            measured_gate(before, after, 2)

    def test_missing_result_transaction_is_detected_independently(self):
        before, after = self.boundaries(1)
        after["groupedResultCommitsBySize"]["5"] = 1
        with self.assertRaises(AssertionError):
            measured_gate(before, after, 1)

    def test_worker_and_coordinator_must_match_the_only_changed_option(self):
        prior_flags = ["repeatable", LEAD + "140"]
        prior = dict(flags=prior_flags, peerFlags=prior_flags, probeSpacingMs=200)
        flags = ["repeatable", LEAD + "240", OPTION + "1"]
        new = {**prior, "flags": flags, "peerFlags": flags}
        verify_options(new, prior, 1)
        with self.assertRaises(AssertionError):
            verify_options({**new, "peerFlags": ["repeatable", LEAD + "240", OPTION + "2"]}, prior, 1)
        with self.assertRaises(AssertionError):
            verify_options({**new, "flags": ["repeatable", LEAD + "140", OPTION + "1"]}, prior, 1)
        with self.assertRaises(AssertionError):
            verify_options({**new, "probeSpacingMs": 100}, prior, 1)
