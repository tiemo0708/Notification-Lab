import unittest

from .summarize_campaign_session_waits import (
    COND,
    FILE,
    HANDLER,
    PS_PER_MS,
    attribute,
    statement_times,
    summarize_group,
)


def history(events):
    return {"retained": len(events), "oldestId": min((e[0] for e in events), default=0), "events": events}


def session_row():
    return dict(
        probe=1,
        connectionId=17,
        threadId=210,
        statementId=10,
        endEventId=18,
        lookupNs=[10_000_000, 12_000_000],
        statementPs=70 * PS_PER_MS,
        stages=history([[11, 10, "STATEMENT", HANDLER, "", 65 * PS_PER_MS]]),
        waits=history(
            [
                [12, 11, "STAGE", COND, "wait", 50 * PS_PER_MS],
                [14, 11, "STAGE", FILE + "sql/binlog", "sync", 5 * PS_PER_MS],
                [15, 11, "STAGE", FILE + "sql/binlog", "write", PS_PER_MS],
            ]
        ),
    )


class SessionWaitTest(unittest.TestCase):
    slots = {"stages": 32, "waits": 128}

    def test_handler_stage_is_not_an_extra_wait(self):
        status, times = statement_times(session_row(), 75, self.slots)
        self.assertEqual("complete", status)
        self.assertEqual(65, times["handlerStageMs"])
        d = times["durationMs"]
        self.assertEqual(
            (50, 5, 1, 14),
            tuple(
                d[k]
                for k in (
                    "groupCompletionWait",
                    "directBinlogSync",
                    "otherTimedWait",
                    "serverWithoutTimedLeaf",
                )
            ),
        )
        self.assertEqual(70, sum(d.values()))
        self.assertEqual(5, times["jdbcMinusStatementMs"])

    def test_server_statement_and_driver_use_independent_boundaries(self):
        status, times = statement_times(session_row(), 68, self.slots)
        self.assertEqual("complete", status)
        self.assertEqual(-2, times["jdbcMinusStatementMs"])
        self.assertEqual(70, sum(times["durationMs"].values()))

    def test_generic_stage_cannot_establish_group_wait(self):
        row = session_row()
        row["waits"] = history([])
        _, times = statement_times(row, 75, self.slots)
        self.assertEqual(0, times["durationMs"]["groupCompletionWait"])
        self.assertEqual(70, times["durationMs"]["serverWithoutTimedLeaf"])

    def test_inconsistent_timers_exclude_only_the_affected_statement(self):
        for field, excess in (("waits", 76), ("stages", 80)):
            with self.subTest(field=field):
                row = session_row()
                row[field]["events"][0][-1] = excess * PS_PER_MS
                rejected, evidence = statement_times(row, 85, self.slots)
                valid, measured = statement_times(session_row(), 75, self.slots)
                result = summarize_group([
                    dict(probe=1, clientMs=90, commitMs=85, status=rejected, **evidence),
                    dict(probe=2, clientMs=90, commitMs=75, status=valid, **measured),
                ])
                self.assertEqual({"timerDisagreement": 1, "complete": 1}, result["coverage"])
                self.assertEqual(160, result["allJdbcMs"])
                self.assertEqual(70, result["coveredStatementMs"])
                self.assertEqual(50, result["timeByCategory"]["groupCompletionWait"]["totalMs"])
                example, = result["timerDisagreementExamples"]
                self.assertEqual(70, example["serverMs"])
                self.assertEqual(excess + 6 if field == "waits" else 56, example["leafTotalMs"])
                self.assertEqual(excess if field == "stages" else 65, example["handlerStageMs"])

    def test_evicted_or_unlinked_history_is_unattributed(self):
        row = session_row()
        row["waits"]["retained"] = 128
        self.assertEqual(("historyTruncated", None), statement_times(row, 75, self.slots))
        row = session_row()
        row["waits"]["events"][0][1] = 9
        self.assertEqual(("unlinkedParent", None), statement_times(row, 75, self.slots))
        del row["endEventId"]
        self.assertEqual(("statementMissing", None), statement_times(row, 75, self.slots))

    def test_nested_wait_is_counted_once(self):
        row = session_row()
        row["waits"]["events"][0] = [12, 11, "STAGE", COND, "wait", 10 * PS_PER_MS]
        row["waits"]["events"][1][1:3] = [12, "WAIT"]
        _, times = statement_times(row, 75, self.slots)
        self.assertEqual(0, times["durationMs"]["groupCompletionWait"])
        self.assertEqual(5, times["durationMs"]["directBinlogSync"])

    def test_only_lookup_inside_the_same_jdbc_call_can_name_a_statement(self):
        row = session_row()
        meta = dict(
            started=2, lookups=3, crossedBoundaries=1, liveMatches=1, under25ms=0, pending=False, rows=[row]
        )
        report = {
            "commitFileOverlap": {
                "sessionWaits": meta,
                "commitSpans": [[0, 75_000_000, 17, 0], [100_000_000, 160_000_000, 17, 0]],
            }
        }
        linked = [dict(probe=1, commitMs=75, clientMs=90), dict(probe=2, commitMs=60, clientMs=100)]
        group = attribute(report, linked, self.slots)["over50msCommitMajority"]
        self.assertEqual({"complete": 1, "missedLive": 1}, group["coverage"])
        self.assertEqual(75, group["coveredJdbcMs"])
        self.assertEqual(135, group["allJdbcMs"])
        self.assertEqual(1, group["timeByCategory"]["groupCompletionWait"]["majorityOfStatement"])
        self.assertEqual(1, group["directAndGroupWait"]["both"])
        row["lookupNs"] = [74_000_000, 81_000_000]
        group = attribute(report, linked, self.slots)["over50msCommitMajority"]
        self.assertEqual({"outsideTimedSpan": 1, "missedLive": 1}, group["coverage"])
        self.assertEqual(0, group["coveredJdbcMs"])

    def test_empty_cohort_has_no_percentage(self):
        self.assertIsNone(
            summarize_group([])["timeByCategory"]["directBinlogSync"]["shareOfCoveredStatementPct"]
        )
