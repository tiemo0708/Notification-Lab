import unittest

from .direct_receipt_wait import analyze_wait
from .compare_receipt_group_timing import Receipt
from .summarize_direct_receipt_groups import slowest_receipt_stages
from .summarize_worker_window import epoch_ns


def utc(ms):
    return f"2026-12-07T00:00:{ms // 1000:02d}.{ms % 1000:03d}Z"


def group(seq, writer, start, checkpoint, end):
    return dict(sequence=seq, size=2, writerThread=writer, writeUtc=utc(start), checkpointUtc=utc(checkpoint),
                durableUtc=utc(end) if end is not None else None)


def sample():
    return dict(startedUtc=utc(0), cutoffUtc=utc(1000), serverEnteredUtc=utc(1), serverExitedUtc=utc(1160),
                serverThread=3, receiptWait=dict(snapshotUtc=utc(1400), tryingUtc=utc(2), acquiredUtc=utc(102),
                joinedUtc=utc(105), releasedUtc=utc(1155), ownGroup=group(2, 4, 110, 130, 1150), waitCount=1,
                waits=[[utc(107), utc(1154)]], foreignHistoryCovered=True, foreignWritesDuringWait=[group(1, 5, 0, 1, 101)]))


def force(start, end, thread):
    return epoch_ns(utc(start)), epoch_ns(utc(end)), thread


class DirectReceiptWaitTest(unittest.TestCase):
    def test_completed_run_uses_stages_of_the_same_slowest_receipt(self):
        rows = [Receipt(10, 9_000_000, 0, 0, 0, 0, 2), Receipt(20, 5_000_000, 0, 0, 0, 6_000_000, 8)]
        result = slowest_receipt_stages(rows)
        self.assertEqual((result["groupSequence"], result["observedMs"], result["initialMonitorMs"]), (9, 11, 5))

    def test_follower_wait_clips_its_writer_and_foreign_monitor_owner_at_cutoff(self):
        r = analyze_wait(sample(), [force(20, 90, 5), force(150, 1100, 4), force(200, 850, 9)])
        self.assertEqual(r["ownGroup"]["fileForceWhileRequestWaitedMs"], 850)
        self.assertFalse(r["ownGroup"]["writerIsRequest"])
        self.assertEqual(r["foreignGroups"][0]["fileForceWhileRequestWaitedMs"], 70)
        self.assertEqual(r["objectWaitInCallMs"], 893)
        self.assertEqual(sum(r["phasesInCallMs"].values()), 1000)

    def test_writer_and_multiple_events_are_counted_only_over_the_matching_group(self):
        q = sample()
        q["receiptWait"].update(ownGroup=group(2, 3, 110, 130, 1150), waits=[[utc(106), utc(109)]])
        r = analyze_wait(q, [force(108, 125, 3), force(145, 165, 3), force(160, 190, 3), force(50, 80, 3)])
        self.assertTrue(r["ownGroup"]["writerIsRequest"])
        self.assertEqual(r["ownGroup"]["fileForceInCallMs"], 60)
        self.assertEqual(r["ownGroup"]["checkpointFileForceInCallMs"], 45)
        self.assertEqual(r["ownGroup"]["fileForceWhileRequestWaitedMs"], 0)

    def test_response_delay_after_durability_does_not_count_other_groups(self):
        q = sample()
        q["receiptWait"].update(ownGroup=group(2, 4, 106, 108, 115), releasedUtc=utc(119),
                                waits=[[utc(105), utc(118)]])
        r = analyze_wait(q, [force(110, 114, 4), force(200, 950, 4)])
        self.assertEqual(r["ownGroup"]["fileForceWhileRequestWaitedMs"], 4)
        self.assertEqual(r["phasesInCallMs"]["afterStoreReturn"], 881)

    def test_pending_monitor_or_write_remains_incomplete(self):
        q = sample()
        q["serverExitedUtc"] = None
        q["receiptWait"].update(acquiredUtc=None, joinedUtc=None, releasedUtc=None, ownGroup=None, waits=[], waitCount=0)
        r = analyze_wait(q, [force(10, 80, 5)])
        self.assertIsNone(r["ownGroup"])
        self.assertEqual(r["phasesInCallMs"]["initialMonitor"], 998)
        q["receiptWait"].update(acquiredUtc=utc(102), joinedUtc=utc(104), ownGroup=group(2, 4, 110, 130, None),
                                waits=[[utc(107), None]], waitCount=1)
        r = analyze_wait(q, [])
        self.assertFalse(r["ownGroup"]["durableObserved"])
        self.assertFalse(r["objectWaitComplete"])
        self.assertAlmostEqual(r["phasesInCallMs"]["checkpoint"], 870)
        self.assertEqual(analyze_wait({}, []), {"matchedReceiptTrace": False})

    def test_invalid_lifecycle_is_rejected(self):
        q = sample()
        q["receiptWait"]["releasedUtc"] = utc(150)
        with self.assertRaises(AssertionError):
            analyze_wait(q, [])

    def test_later_group_of_same_writer_is_not_the_group_blocking_initial_entry(self):
        q = sample()
        q["receiptWait"].update(acquiredUtc=utc(1050), joinedUtc=utc(1052), ownGroup=group(2, 5, 1055, 1060, 1100),
                                releasedUtc=utc(1110), waitCount=0, waits=[],
                                foreignWritesDuringWait=[group(1, 5, 0, 10, 1040)])
        r = analyze_wait(q, [force(12, 1030, 5), force(1061, 1098, 5)])
        self.assertEqual(r["ownGroup"]["fileForceInCallMs"], 0)
        self.assertEqual(r["foreignGroups"][0]["fileForceWhileRequestWaitedMs"], 988)
        self.assertEqual(r["phasesInCallMs"]["initialMonitor"], 998)
