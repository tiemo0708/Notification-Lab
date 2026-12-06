import unittest

from .compare_receipt_group_timing import Receipt
from .summarize_direct_receipt_groups import MS, acceptance_windows


class DirectReceiptWindowTest(unittest.TestCase):
    def test_group_crossing_cutoff_is_counted_once_and_each_receipt_keeps_its_wait(self):
        groups = [0, 1, 1, 1, 0, 2, 2, 2]
        sync = [5, 2, 8]
        rows = [Receipt((i + 1) * MS, 0, 0, 0, MS, sync[g] * MS, g) for i, g in enumerate(groups)]
        result = acceptance_windows(rows, 0, window=4, split=1)
        first, last = result["windows"]
        self.assertEqual((first["assignedGroupMembers"], last["assignedGroupMembers"]), (3, 5))
        self.assertEqual(last["groupsBySize"], {1: 0, 2: 1, 3: 1, 4: 0, 5: 0})
        self.assertEqual((first["checkpointPerGroup"]["meanMs"], last["checkpointPerGroup"]["meanMs"]), (2, 6.5))
        self.assertEqual((first["writePerReceipt"]["meanMs"], last["writePerReceipt"]["meanMs"]), (3.75, 8.25))
        self.assertEqual(result["spanningGroups"], 1)
        self.assertEqual(result["all"]["checkpointPerGroup"]["sumMs"], 15)
        self.assertEqual((first["intervalMs"], last["intervalMs"], last["cumulativeMs"]), (4, 4, 8))

    def test_equal_acceptance_times_on_a_boundary_are_reported(self):
        rows = [Receipt(t, 0, 0, 0, 1, 2, i) for i, t in enumerate((1, 2, 2, 3))]
        result = acceptance_windows(rows, 0, window=2, split=1)
        self.assertEqual(result["boundaryTies"], 1)
        self.assertEqual(result["spanningGroups"], 0)
        self.assertEqual([w["groups"] for w in result["windows"]], [2, 2])

    def test_write_finishing_across_a_boundary_does_not_invent_an_earlier_group(self):
        rows = [Receipt(t, 0, 0, 0, 1, 2, 0) for t in (1, 2)]
        first, second = acceptance_windows(rows, 0, window=1, split=1)["windows"]
        self.assertEqual((first["groups"], first["meanGroupSize"]), (0, None))
        self.assertEqual((second["groups"], second["meanGroupSize"]), (1, 2))
