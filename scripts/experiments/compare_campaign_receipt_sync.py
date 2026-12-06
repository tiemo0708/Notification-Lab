"""Compare two nonoverlapping durable receipt runs and independently reconcile the acknowledged receipts."""
import argparse
import json
from pathlib import Path

from .compare_campaign_mock_memory import API_P95_MS, LAST_MS, trial
from .summarize_campaign_processes import binary_manifest, read
from .summarize_worker_window import epoch_ns


def sync_counts(evidence, limit, row):
    assert (evidence["sizeLimit"], evidence["waitMs"]) == (limit, 1)
    sizes = range(1, limit + 1)
    before, after = evidence["before"], evidence["after"]
    assert set(before) == set(after) == {str(size) for size in sizes}
    assert all(0 <= before[key] <= after[key] for key in before)
    measured = {size: after[str(size)] - before[str(size)] for size in sizes}
    warm_and_baseline = sum(size * before[str(size)] for size in sizes)
    during = sum(size * measured[size] for size in sizes)
    calls = sum(measured.values())
    assert warm_and_baseline == row["warmAccepted"] + 50
    assert during == row["campaignAccepted"] + row["mixedRealtimeApi"]["count"]
    assert evidence["stored"] == row["matchedReceipts"] == warm_and_baseline + during
    if limit > 1:
        assert any(count > 0 and size > 1 for size, count in measured.items()), "No receipt coalescing observed"
    return dict(waitMs=1, preCampaignReceipts=warm_and_baseline, campaignAndMixedReceipts=during,
                checkpointSyncs=calls, receiptsPerSync=during / calls, byGroupSize=measured,
                fullProcessByGroupSize=after)


def compare(root, runtime, restart):
    if not __debug__:
        raise RuntimeError("Run the verifier with Python assertions enabled")
    common = None
    rows = []
    recovery = []
    for name, limit in (("01-single", 1), ("02-grouped", 5)):
        directory = root / name
        settings, row = trial(directory, runtime, 768)
        flag = f"-Dcampaign.delivery.receiptSyncBatchSize={limit}"
        for key in ("flags", "peerFlags"):
            assert settings[key].count(flag) == 1
            settings[key].remove(flag)
        if common is not None:
            assert settings == common, "Other workload or infrastructure settings differ"
            assert epoch_ns(rows[-1]["finishedUtc"]) < epoch_ns(row["startedUtc"])
        common = settings
        row["receiptSyncBatchSize"] = limit
        if row["status"] == "completed":
            case, = directory.glob("01-*")
            row["receiptSync"] = sync_counts(read(case / "receipt-sync.json"), limit, row)
        rows.append(row)
        restart_proof = read(restart / f"{limit}.json")
        assert restart_proof["sizeLimit"] == limit and restart_proof["waitMs"] == 1
        assert restart_proof["system"] == "Linux" and restart_proof["architecture"] == common["environment"]["docker"]["architecture"]
        assert restart_proof["cgroup"] == {"memory.max": str(768 * 1024**2), "memory.swap.max": str(384 * 1024**2),
                                           "cpuset.cpus.effective": "0-3"}
        assert restart_proof["freshJvm"] and restart_proof["firstProcessExit"] == -9
        assert restart_proof["acked"] == restart_proof["restoredBeforeRetry"] == restart_proof["sameReceiptReplays"] == limit
        groups = restart_proof["checkpointGroupsBeforeKill"]
        assert set(groups) == {str(size) for size in range(1, limit + 1)} and all(count >= 0 for count in groups.values())
        assert sum(int(size) * count for size, count in groups.items()) == limit
        if limit > 1:
            assert any(int(size) > 1 and count > 0 for size, count in groups.items()), "Restart burst did not coalesce"
        assert restart_proof["newAcceptancesAfterRestart"] == 0 and restart_proof["changedPayloadStatus"] == 409
        recovery.append(restart_proof)
    images = read(restart.parent / "images.json")
    jre = common["environment"]["images"]["app"]
    assert images[jre] == common["environment"]["imageIds"]["app"]
    return dict(restartImages=images, conditions=common, runtime=binary_manifest(runtime), targetsPerRun=100_000,
                thresholds=dict(lastAcceptanceMs=LAST_MS, mixedRealtimeP95Ms=API_P95_MS),
                runs=rows, mockRestarts=recovery)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for argument in ("runs", "runtime", "restart", "output"):
        parser.add_argument(argument, type=Path)
    args = parser.parse_args()
    args.output.write_text(json.dumps(compare(args.runs, args.runtime, args.restart), indent=2, allow_nan=False) + "\n")
