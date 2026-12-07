"""Compare 100k full-path campaigns by H2 receipt mount, optionally reversing the previous four runs."""
import argparse
from hashlib import sha256
import json
from math import isclose
from pathlib import Path, PurePosixPath
from uuid import UUID

from .compare_campaign_mock_memory import API_P95_MS, LAST_MS, trial
from .compare_direct_receipt_storage import ORDER, check_storage, timings
from .compare_receipt_group_timing import phase_cost, read_groups
from .summarize_campaign_processes import binary_manifest, p95, read
from .summarize_campaign_segments import stats
from .summarize_campaign_slow_receipts import FLAG, add_receipt_evidence
from .summarize_worker_window import epoch_ns


REVERSE_ORDER = ("01-volume", "02-layer", "03-layer", "04-volume")
TAIL_COSTS = ("mockWriteMsPerReceipt", "claimMsPerCommit", "resultMsPerCommit")


def verify_mount(storage, layout):
    path = PurePosixPath(storage["h2"]["file"])
    db_id = UUID(path.name.removesuffix(".mv.db"))
    check_storage(storage, layout, h2_file=f"/lab/.mock-data/{db_id}.mv.db")
    assert db_id.version == 4
    return db_id


def distinct_writes(receipts, tail_count):
    # A cross-boundary group counts once if it contains any of the final unique campaign receipts.
    assert 0 < tail_count <= len(receipts)
    early = {r.group_index for r in receipts[:-tail_count]}
    groups = {r.group_index: (r.insert, r.sync) for r in receipts[-tail_count:]}
    return dict(count=len(groups), groupsAlsoInEarly=len(early.intersection(groups)),
                insert=stats(i for i, _ in groups.values()), checkpoint=stats(s for _, s in groups.values()),
                write=stats(i + s for i, s in groups.values()))


def read_run(directory, runtime, layout):
    settings, row = trial(directory, runtime, 768)
    case, = directory.glob("01-*")
    storage_file = case / "storage.json"
    storage = read(storage_file)
    db_id = verify_mount(storage, layout)
    row["layout"] = layout
    row["storage"] = dict(engineDriver=storage["engineDriver"], mysql=storage["mysql"],
                          h2={k: v for k, v in storage["h2"].items() if k != "file"},
                          rawSha256=sha256(storage_file.read_bytes()).hexdigest())
    add_receipt_evidence(directory, row, traced=True)
    samples = []
    if row["status"] == "completed":
        proof = read(directory / "summary.json")
        row["verifiedCohorts"] = proof["deliveries"]["dbByCohort"]
        row["h2Rows"] = proof["deliveries"]["h2Rows"]
        row["httpRequests"] = proof["mockStats"]["requests"]
        assert row["h2Rows"] == sum(row["verifiedCohorts"].values()) == row["matchedReceipts"]
        receipts, _, _ = read_groups((case / "receipt-groups.bin").read_bytes(), 5, row["receiptSync"])
        deadline = epoch_ns(row["scheduledUtc"]) + LAST_MS * 1_000_000
        row["acceptedByDeadline"] = sum(r.accepted <= deadline for r in receipts)
        assert row["meetsLastAcceptance"] == (row["acceptedByDeadline"] == row["campaignAccepted"])
        row["tailDistinctH2Writes"] = distinct_writes(receipts, 30_000)
        report = read(next((case / "reports").rglob("result.json")))
        samples = [r["clientMillis"] for r in report["apiRequestTiming"]["rows"] if r["window"] == "MIXED"]
        assert len(samples) == row["mixedRealtimeApi"]["count"] and isclose(p95(samples), row["mixedRealtimeApi"]["p95"])
        assert row["meetsBoth"] == (row["acceptanceMs"]["last"] <= LAST_MS and p95(samples) <= API_P95_MS)
    return settings, row, samples, db_id


def pair(layer, volume):
    assert layer["layout"] == "layer" and volume["layout"] == "volume"
    out = dict(layerRun=layer["run"], volumeRun=volume["run"])
    if any(r["status"] != "completed" for r in (layer, volume)):
        return dict(**out, status="incomplete")
    a, b = (r["tail"]["last30000"] for r in (layer, volume))
    for metric in ("elapsedMs", *TAIL_COSTS):
        out[metric] = timings(a[metric], b[metric])
    out["lastAcceptanceMs"] = timings(layer["acceptanceMs"]["last"], volume["acceptanceMs"]["last"])
    out["mixedApiP95Ms"] = timings(layer["mixedRealtimeApi"]["p95"], volume["mixedRealtimeApi"]["p95"])
    return dict(**out, status="completed")


def pool(rows, api_samples):
    completed = [r for r in rows if r["status"] == "completed"]
    out = dict(completedRuns=len(completed), scheduledRuns=len(rows))
    if not completed:
        return out
    n = len(completed)
    tail = phase_cost([w for r in completed for w in r["windows"][-3:]])
    tail_groups = [r["tailDistinctH2Writes"]["write"] for r in completed]
    total_ms = sum(r["acceptanceMs"]["last"] for r in completed)
    accepted = sum(r["campaignAccepted"] for r in completed)
    group_ms = sum(g["sumMs"] for g in tail_groups)
    group_count = sum(g["count"] for g in tail_groups)
    assert len(api_samples) == sum(r["mixedRealtimeApi"]["count"] for r in completed)
    return dict(**out, meanLastMs=total_ms / n, acceptedPerSecond=accepted * 1000 / total_ms,
                meanTailMs=tail["elapsedMs"] / n, tail=tail, h2MsPerDistinctTailGroup=group_ms / group_count,
                mixedApi=dict(count=len(api_samples), pooledP95Ms=p95(api_samples)),
                meetsLast=sum(r["meetsLastAcceptance"] for r in completed),
                meetsApi=sum(r["meetsRealtimeP95"] for r in completed), meetsBoth=sum(r["meetsBoth"] for r in completed),
                accepted=accepted, matchedReceipts=sum(r["matchedReceipts"] for r in completed),
                extraAttempts=sum(r["retryReconciliation"]["extraAttempts"] for r in completed),
                idempotencyReplays=sum(r["idempotencyReplays"] for r in completed))


def adjacent_pairs(rows):
    assert len(rows) == 4
    pairs = []
    for first, second in ((rows[0], rows[1]), (rows[2], rows[3])):
        layer, volume = (first, second) if first["layout"] == "layer" else (second, first)
        pairs.append(pair(layer, volume))
    return pairs


def tail_comparison(series):
    result = {}
    for metric in TAIL_COSTS:
        deltas = [p[metric]["volumeMinusLayer"] if p["status"] == "completed" else None for p in series["pairs"]]
        costs = dict(pairVolumeMinusLayerMs=deltas, completedPairs=sum(d is not None for d in deltas),
                     volumeFasterPairs=sum(d < 0 for d in deltas if d is not None))
        if all(delta is not None for delta in deltas):
            pools = series["byLayout"]
            costs["pooled"] = timings(pools["layer"]["tail"][metric], pools["volume"]["tail"][metric])
        result[metric] = costs
    return result


def compare(root, runtime, prior, *, reverse=False):
    if not __debug__:
        raise RuntimeError("Enable assertions for evidence verification")
    reference = read(prior)
    manifest = binary_manifest(runtime)
    assert manifest == reference["runtime" if reverse else "finalRuntime"]
    if reverse:
        assert reference["order"] == list(ORDER) and reference["targetsPerRun"] == 100_000
        assert [r["run"] for r in reference["runs"]] == reference["order"]
        assert reference["thresholds"] == {"lastAcceptanceMs": LAST_MS, "mixedRealtimeP95Ms": API_P95_MS}
    order = REVERSE_ORDER if reverse else ORDER
    rows, seen = [], set()
    api_samples = {"volume": [], "layer": []}
    conditions = None
    for slot in order:
        layout = slot.split("-")[1]
        settings, row, samples, db_id = read_run(root / slot, runtime, layout)
        if conditions is None:
            conditions = settings
            previous = settings.copy()
            if reverse:
                last = reference["runs"][-1]
                assert epoch_ns(last["finishedUtc"]) < epoch_ns(row["startedUtc"])
                assert row["storage"]["mysql"] == last["storage"]["mysql"]
                assert row["storage"]["engineDriver"] == last["storage"]["engineDriver"]
            else:
                for field in ("flags", "peerFlags"):
                    assert settings[field].count(FLAG) == 1
                    previous[field] = [f for f in settings[field] if f != FLAG]
            assert previous == reference["conditions"]
        assert settings == conditions, "Campaign, infrastructure or instrumentation changed"
        assert db_id not in seen, "H2 database reused between trials"
        if rows:
            assert epoch_ns(rows[-1]["finishedUtc"]) < epoch_ns(row["startedUtc"])
            assert row["storage"]["engineDriver"] == rows[0]["storage"]["engineDriver"]
            assert row["storage"]["mysql"] == rows[0]["storage"]["mysql"]
        seen.add(db_id)
        rows.append(row)
        api_samples[layout].extend(samples)
    result = dict(targetsPerRun=100_000, order=list(order), conditions=conditions, runtime=manifest,
                  thresholds=reference["thresholds"], referenceFile=prior.name,
                  referenceSha256=sha256(prior.read_bytes()).hexdigest(), runs=rows, pairs=adjacent_pairs(rows),
                  byLayout={k: pool([r for r in rows if r["layout"] == k], v) for k, v in api_samples.items()})
    if reverse:
        result["tailComparison"] = dict(previous=tail_comparison(reference), current=tail_comparison(result))
    return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--reverse", action="store_true",
                        help="Run analysis in volume/layer/layer/volume order against the previous storage comparison")
    for name in ("runs", "runtime", "prior", "output"):
        parser.add_argument(name, type=Path)
    args = parser.parse_args()
    result = compare(args.runs, args.runtime, args.prior, reverse=args.reverse)
    args.output.write_text(json.dumps(result, indent=2, allow_nan=False) + "\n")
