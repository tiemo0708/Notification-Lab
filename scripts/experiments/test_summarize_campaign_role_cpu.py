import unittest

from .summarize_campaign_role_cpu import MEMORY, MIB, pool, validate_topology


class RoleCpuComparisonTest(unittest.TestCase):
    def topology(self):
        return {
            k: {
                "inode": i,
                "pid": i if k != "mysql" else 0,
                "cpus": "0-3",
                "memoryMax": str(limit * MIB),
                "quota": "200000 100000" if k == "mysql" else "max 100000",
                "weight": "100",
            }
            for i, (k, limit) in enumerate(MEMORY.items(), 1)
        }

    def check(self, topology, mock_mib=256, **options):
        exits = {
            k: {"Status": "exited", "ExitCode": 0, "OOMKilled": False}
            for k in ("mock", "campaign-a", "campaign-b")
        }
        validate_topology(topology, {"campaign-a": 3, "campaign-b": 4}, 1, exits, mock_mib, **options)

    def test_role_cpu_requires_distinct_cgroups_and_the_actual_worker_pids(self):
        roles = self.topology()
        self.check(roles)
        roles["mock"]["inode"] = roles["campaign-a"]["inode"]
        with self.assertRaisesRegex(AssertionError, "overlap"):
            self.check(roles)
        roles = self.topology()
        roles["campaign-a"]["pid"] = 90
        with self.assertRaises(AssertionError):
            self.check(roles)

    def test_extra_cpu_or_memory_fails_the_comparison(self):
        for field, override in (("cpus", "0-4"), ("memoryMax", str(2048 * MIB))):
            with self.subTest(field=field):
                roles = self.topology()
                roles["mock"][field] = override
                with self.assertRaises(AssertionError):
                    self.check(roles)

    def test_reallocating_to_mock_requires_the_matching_coordinator_reduction(self):
        roles = self.topology()
        roles["mock"]["memoryMax"] = str(384 * MIB)
        with self.assertRaises(AssertionError):
            self.check(roles, 384)
        roles["app"]["memoryMax"] = str(768 * MIB)
        self.check(roles, 384)

    def test_adding_mock_memory_retains_the_fixed_coordinator_limit(self):
        roles = self.topology()
        roles["mock"]["memoryMax"] = str(768 * MIB)
        roles["app"]["memoryMax"] = str(384 * MIB)
        with self.assertRaises(AssertionError):
            self.check(roles, 768, coordinator_mib=768)
        roles["app"]["memoryMax"] = str(768 * MIB)
        self.check(roles, 768, coordinator_mib=768)

    def test_pool_uses_total_time_and_raw_api_samples(self):
        trials = [
            {
                "run": name,
                "acceptanceMs": {"last": last},
                "mixedRealtimeApi": {"p95": p95},
                "verified": {
                    "dbByCohort": {"measured": 10_000},
                    "matchedReceipts": 10_050,
                    "attempts": 10_051,
                },
            }
            for name, last, p95 in (("02", 10_000, 10), ("03", 30_000, 51))
        ]
        result = pool(trials, [10] * 19 + [51])
        self.assertEqual((result["acceptedPerSecond"], result["mixedP95Ms"]), (500, 10))
        self.assertEqual(result["runsMeetingBoth"], ["02"])
        self.assertEqual((result["matchedReceipts"], result["attempts"]), (20_100, 20_102))
