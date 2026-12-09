import json
import unittest
from unittest.mock import patch

from .run_campaign_ebs import disk_window, ebs_disk, verify_placement


class CampaignEbsTest(unittest.TestCase):
    def test_mount_partition_is_resolved_to_its_ebs_volume(self):
        tree = {"blockdevices": [{"name": "nvme0n1p1", "type": "part", "children": [
            {"name": "nvme0n1", "type": "disk", "model": "Amazon Elastic Block Store",
             "serial": "vol00000000000000001"},
        ]}]}
        with patch("scripts.experiments.run_campaign_ebs.command", side_effect=["259:1 ext4", json.dumps(tree)]):
            self.assertEqual(dict(name="nvme0n1", volume="vol-00000000000000001", mountDevice="259:1", filesystem="ext4"),
                             ebs_disk("/mnt/receipts"))

    def test_two_partitions_of_one_ebs_do_not_count_as_two_volumes(self):
        mysql = dict(volume="vol-test-1", filesystem="ext4", mountDevice="259:0")
        another_partition = dict(mysql, mountDevice="259:1")
        with self.assertRaises(ValueError):
            verify_placement(mysql, mysql, another_partition)
        verify_placement(mysql, mysql, dict(another_partition, volume="vol-test-2"))

    def test_write_await_counts_each_completion_and_brackets_the_acceptance_window(self):
        def sample(second, writes, ms):
            counters = [0] * 11
            counters[4], counters[7] = writes, ms
            return dict(wallNs=second * 10**9, monotonicNs=second * 10**9, disks={"nvme0n1": counters})

        rows = [sample(1, 300, 600), sample(2, 310, 630), sample(3, 330, 670), sample(4, 360, 720)]
        disks = {"shared": {"name": "nvme0n1"}}
        data = disk_window(rows, 1_900_000_000, 2_600_000_000, disks)
        self.assertEqual(900, data["leadMs"])
        self.assertEqual(400, data["tailMs"])
        self.assertEqual(30, data["disks"]["shared"]["writes"])
        self.assertAlmostEqual(70 / 30, data["disks"]["shared"]["writeAwaitMs"])
        with self.assertRaises(ValueError):
            disk_window(rows, 1_900_000_000, 5_000_000_000, disks)
        rows[2]["disks"]["nvme0n1"][4] = 4
        with self.assertRaises(ValueError):
            disk_window(rows, 1_900_000_000, 2_600_000_000, disks)
