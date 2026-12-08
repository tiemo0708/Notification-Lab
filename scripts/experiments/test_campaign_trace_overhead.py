import unittest

from scripts.run_shared_cpu_comparison import JUNIT_LIMIT, MOCK_CHECKPOINT_LIMIT, mysql_flags
from .compare_campaign_trace_overhead import LEAD, OPTION, TRACE_FLAGS, verify_mysql_options, verify_settings


class CampaignTraceSettingsTest(unittest.TestCase):
    def settings(self, tracing, include_timeout_override):
        forwarded = [LEAD + "240", OPTION + "1"]
        if tracing:
            forwarded.extend(TRACE_FLAGS)
        if include_timeout_override:
            forwarded.append(MOCK_CHECKPOINT_LIMIT)
        return dict(
            flags=[JUNIT_LIMIT + "20m", *forwarded],
            peerFlags=forwarded,
            mysqlDurability={"syncBinlog": 1},
        )

    def test_both_modes_match_the_same_reference(self):
        reference = self.settings(True, False)
        verify_settings(self.settings(False, True), reference, False)
        verify_settings(self.settings(True, True), reference, True)

    def test_rejects_leftover_tracing_or_a_shorter_checkpoint(self):
        reference = self.settings(True, False)
        off = self.settings(False, True)
        off["peerFlags"].append(TRACE_FLAGS[0])
        with self.assertRaises(AssertionError):
            verify_settings(off, reference, False)
        off = self.settings(False, True)
        off["flags"][-1] = MOCK_CHECKPOINT_LIMIT.replace("=15", "=8")
        with self.assertRaises(AssertionError):
            verify_settings(off, reference, False)

    def test_mysql_durability_and_container_attachment_are_independent_controls(self):
        launch = dict(mysqlOptions=mysql_flags(False), testAttachTimeoutSeconds=1320)
        verify_mysql_options(launch, False)
        with self.assertRaises(AssertionError):
            verify_mysql_options(dict(launch, testAttachTimeoutSeconds=780), False)
        launch["mysqlOptions"].append("--sync-binlog=0")
        with self.assertRaises(AssertionError):
            verify_mysql_options(launch, False)
