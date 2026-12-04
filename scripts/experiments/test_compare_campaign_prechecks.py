import unittest

from .compare_campaign_prechecks import expected_completions


class CompletionOwnershipTest(unittest.TestCase):
    def test_only_final_measured_retry_moves_completion(self):
        # Ordinal 201 starts on B, retries on B, then succeeds on A.
        proof = {
            "measured": 400, "campaignRequestPartitions": 4,
            "measuredWorkByProcess": {"a": {"requestPartitions": [0, 1]}, "b": {"requestPartitions": [2, 3]}},
            "events": {"details": [
                {"eventType": "NOTIFICATION_RETRY", "cohort": "measured", "ordinal": 201, "generation": 1, "partition": 2},
                {"eventType": "NOTIFICATION_RETRY", "cohort": "measured", "ordinal": 201, "generation": 2, "partition": 0},
                {"eventType": "NOTIFICATION_RETRY", "cohort": "realtime", "ordinal": 1, "generation": 1, "partition": 2},
            ]},
            "deliveries": {"multiAttemptTargets": [
                {"cohort": "measured", "ordinal": 201, "generation": 2},
                {"cohort": "measured", "ordinal": 1, "generation": 0},
                {"cohort": "realtime", "ordinal": 1, "generation": 1},
            ]},
        }
        owners = {"retries": {"a-0": [0], "a-1": [1], "b-0": [2], "b-1": []}}
        self.assertEqual(expected_completions(proof, owners), {"a": 201, "b": 199})
