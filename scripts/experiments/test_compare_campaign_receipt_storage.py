import unittest

from .compare_campaign_receipt_storage import (
    TAIL_COSTS, adjacent_pairs, distinct_writes, pair, pool, tail_comparison, verify_mount,
)
from .compare_receipt_group_timing import Receipt
from .summarize_worker_window import MS


class CampaignReceiptStorageTest(unittest.TestCase):
    def test_tail_counts_shared_write_once_across_acceptance_boundary(self):
        def receipt(group, insert, sync):
            return Receipt(accepted=0, lock=0, fill=0, resume=0, insert=insert * MS, sync=sync * MS, group_index=group)
        a, b, c = receipt(0, 1, 2), receipt(1, 3, 6), receipt(2, 1, 18)
        tail = distinct_writes([a, b, b, b, c], 3)
        self.assertEqual((tail["count"], tail["groupsAlsoInEarly"]), (2, 1))
        self.assertEqual(tail["write"]["meanMs"], 14)
        self.assertEqual(tail["checkpoint"]["sumMs"], 24)

    def test_volume_requires_the_generated_database_on_its_own_mount(self):
        name = "0dd6642a-da48-4c7a-8ddd-e063ddfe643c.mv.db"
        h2 = dict(file="/lab/.mock-data/" + name, writable=True, mountPoint="/lab/.mock-data",
                  dockerMount="volume", volumeDriver="local")
        db = dict(file="/var/lib/mysql/ibdata1", writable=True, mountPoint="/var/lib/mysql",
                  dockerMount="volume", volumeDriver="local")
        data = dict(layout="volume", engineDriver="overlay2", h2=h2, mysql=db)
        self.assertEqual(verify_mount(data, "volume").version, 4)
        h2["file"] = "/lab/shared/" + name
        with self.assertRaises(AssertionError):
            verify_mount(data, "volume")
        h2.update(file="/lab/.mock-data/" + name, mountPoint="/")
        with self.assertRaises(AssertionError):
            verify_mount(data, "volume")

    def test_pooled_means_use_their_own_counts_and_p95_uses_raw_clients(self):
        def row(commits, cost, probes, group_count):
            window = dict(elapsedMs=100, mockMsPerReceipt=dict(write=cost, fill=1),
                          jdbcCommit={k: dict(count=commits, sumMs=commits * cost) for k in ("ADMITTED", "RESULT")})
            return dict(status="completed", windows=[window] * 3, acceptanceMs=dict(last=1000),
                        mixedRealtimeApi=dict(count=probes),
                        tailDistinctH2Writes=dict(write=dict(count=group_count, sumMs=group_count * cost)),
                        meetsLastAcceptance=True, meetsRealtimeP95=True, meetsBoth=True, campaignAccepted=100_000,
                        matchedReceipts=101_000, retryReconciliation=dict(extraAttempts=0), idempotencyReplays=0)
        result = pool([row(1, 10, 1, 3), row(3, 2, 20, 1)], [100] + [1] * 20)
        self.assertEqual(result["tail"]["claimMsPerCommit"], 4)
        self.assertEqual(result["tail"]["mockWriteMsPerReceipt"], 6)
        self.assertEqual(result["h2MsPerDistinctTailGroup"], 8)
        self.assertEqual(result["mixedApi"]["pooledP95Ms"], 1)

    def test_interrupted_slot_has_no_paired_performance_delta(self):
        layer = dict(run="04-layer", layout="layer", status="interrupted")
        volume = dict(run="03-volume", layout="volume", status="completed")
        self.assertEqual(pair(layer, volume), dict(layerRun="04-layer", volumeRun="03-volume", status="incomplete"))

    def test_reverse_order_keeps_volume_minus_layer_sign_for_both_pairs(self):
        def row(slot, cost):
            tail = dict.fromkeys(TAIL_COSTS, cost)
            return dict(run=slot, layout=slot.split("-")[1], status="completed",
                        tail=dict(last30000=dict(elapsedMs=cost, **tail)),
                        acceptanceMs=dict(last=cost), mixedRealtimeApi=dict(p95=cost))

        pairs = adjacent_pairs([row("01-volume", 2), row("02-layer", 5), row("03-layer", 3), row("04-volume", 8)])
        self.assertEqual([(p["layerRun"], p["volumeRun"]) for p in pairs],
                         [("02-layer", "01-volume"), ("03-layer", "04-volume")])
        pools = {label: dict(tail=dict.fromkeys(TAIL_COSTS, cost)) for label, cost in (("volume", 5), ("layer", 4))}
        summary = tail_comparison(dict(pairs=pairs, byLayout=pools))
        for cost in summary.values():
            self.assertEqual(cost["pairVolumeMinusLayerMs"], [-3, 5])
            self.assertEqual(cost["volumeFasterPairs"], 1)
            self.assertEqual(cost["pooled"]["volumeMinusLayer"], 1)

    def test_tail_comparison_retains_an_interruption_and_does_not_count_a_tie_as_faster(self):
        completed = {m: dict(volumeMinusLayer=0) for m in TAIL_COSTS}
        summary = tail_comparison(dict(pairs=[dict(status="incomplete"), dict(status="completed", **completed)]))
        for cost in summary.values():
            self.assertEqual(cost, dict(pairVolumeMinusLayerMs=[None, 0], completedPairs=1, volumeFasterPairs=0))
