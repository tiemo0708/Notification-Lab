from datetime import datetime, timedelta, timezone
import unittest

from .compare_campaign_first_repeat_io import validate_schedule


def schedule():
    start = datetime(2026, 1, 1, tzinfo=timezone.utc)

    def stamp(seconds):
        return (start + timedelta(seconds=seconds)).isoformat()

    waits, rounds = [], []
    for pair, beginning in ((1, 0), (2, 330)):
        waits.append(dict(pair=pair, startedUtc=stamp(beginning), finishedUtc=stamp(beginning + 120),
                          before=dict(btime=1), after=dict(btime=1), elapsedSeconds=120))
        for name, offset in (("first", 121), ("repeat", 224)):
            rounds.append(dict(pair=pair, position=name, directory=f"pair-{pair}-{name}", exitCode=0,
                               startedUtc=stamp(beginning + offset), finishedUtc=stamp(beginning + offset + 100)))
    return dict(restSeconds=120, conditioning=waits, rounds=rounds)


class PairedScheduleTest(unittest.TestCase):
    def test_accepts_two_conditioned_pairs_on_one_vm(self):
        validate_schedule(schedule())

    def test_rejects_short_rest_or_vm_restart(self):
        for field, value in (("elapsedSeconds", 110), ("before", dict(btime=2))):
            with self.subTest(field=field):
                series = schedule()
                series["conditioning"][1][field] = value
                with self.assertRaises(AssertionError):
                    validate_schedule(series)

    def test_rejects_repeat_starting_before_first_ends(self):
        series = schedule()
        series["rounds"][1]["startedUtc"] = series["rounds"][0]["startedUtc"]
        with self.assertRaises(AssertionError):
            validate_schedule(series)
