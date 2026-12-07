import unittest

from .compare_direct_receipt_storage import check_storage, jdbc_period, paired, write_devices


class ReceiptStorageTest(unittest.TestCase):
    def test_volume_must_cover_the_receipt_file(self):
        db = dict(file="/var/lib/mysql/ibdata1", writable=True, mountPoint="/var/lib/mysql",
                  dockerMount="volume", volumeDriver="local")
        h2 = dict(file="/lab/.mock-data/acceptances.mv.db", writable=True, mountPoint="/lab/shared",
                  dockerMount="volume", volumeDriver="local")
        storage = dict(layout="volume", engineDriver="overlay2", h2=h2, mysql=db)
        with self.assertRaises(AssertionError):
            check_storage(storage, "volume")
        h2["mountPoint"] = "/lab/.mock-data"
        check_storage(storage, "volume")
        with self.assertRaises(AssertionError):
            check_storage(storage, "layer")

    def test_shared_block_device_and_weighted_commit_means(self):
        devices = {"0:1": {"rbytes": 1024}, "254:0": {"wios": 1}, "254:1": {"wbytes": 0}}
        window = {"linux": {"mock": {"io": {"devices": devices}}}}
        self.assertEqual(write_devices([window, window], "mock"), ["254:0"])
        windows = [{k: {"count": n, "sumMs": t} for k in ("claim", "result")} for n, t in ((1, 8), (3, 4))]
        self.assertEqual(jdbc_period(windows)["claim"], dict(count=4, sumMs=12, meanMs=3))

    def test_paired_change_always_subtracts_the_layer(self):
        def run(values):
            return {"periods": {k: {"acceptance": {"intervalMs": v}}
                                for k, v in zip(("early", "late", "all"), values, strict=True)}}
        result = paired(run((10, 30, 40)), run((20, 15, 35)))
        self.assertEqual(result["late"]["volumeMinusLayer"], -15)
        self.assertEqual(result["late"]["changePercent"], -50)
        self.assertEqual(result["all"]["volumeMinusLayer"], -5)
