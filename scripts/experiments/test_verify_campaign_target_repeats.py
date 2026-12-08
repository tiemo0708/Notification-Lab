import unittest

from scripts.experiments.verify_campaign_target_repeats import slow_api


class SlowApiTest(unittest.TestCase):
    def test_uses_one_requests_client_time_and_excludes_exactly_50_ms(self):
        def row(client, server, commit, sql):
            return {"clientMillis": client, "serverMillis": server,
                    "parts": {"COMMIT": {"millis": commit}, "EXECUTE": {"millis": sql}, "ACQUIRE": {"millis": 0.1}}}

        rows = [
            row(50, 49, 40, 1),
            row(52, 50, 30, 4),
            row(60, 55, 10, 40),
            row(100, 40, 25, 5),
            row(80, 75, 40, 31),
        ]
        self.assertEqual(slow_api(rows), dict(jdbcCommit=1, sqlExecute=1, acquire=0,
                                              outsideServlet=1, noSingleMajority=1))
