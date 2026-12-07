import struct
import unittest

from .compare_direct_worker_mysql import commit_bins


def trace(lanes):
    data = bytearray(struct.pack(">4sI", b"NDC1", len(lanes)))
    for commits in lanes:
        data += struct.pack(">I", len(commits))
        for end, duration in commits:
            data += struct.pack(">qq", end, duration)
    return bytes(data)


class DirectWorkerMysqlTest(unittest.TestCase):
    def test_boundary_and_post_acceptance_work_are_counted_once(self):
        data = trace([[(10, 1), (11, 2), (20, 3), (22, 4)], [(7, 1), (10, 2), (18, 3), (20, 4)]])
        bins, tail = commit_bins(data, [10, 20], 0, [4, 4], 4)
        self.assertEqual([b["claim"]["count"] for b in bins], [2, 2, 0])
        self.assertEqual([b["result"]["count"] for b in bins], [1, 2, 1])
        self.assertEqual(tail, 2 / 1_000_000)

    def test_session_commits_must_match_trace(self):
        with self.assertRaises(AssertionError):
            commit_bins(trace([[(10, 1), (12, 1)]]), [11], 0, [1], 2)
