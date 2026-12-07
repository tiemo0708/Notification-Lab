"""Pair a direct-only Mock run with a matched direct run with worker MySQL transactions."""
import argparse
from bisect import bisect_left
from hashlib import sha256
import json
from math import isclose
from pathlib import Path
import struct

from .summarize_campaign_segments import stats
from .summarize_direct_receipt_groups import TARGETS, WARM, summarize
from .summarize_worker_window import MS, epoch_ns


def commit_bins(data, cuts, start, sessions, per_lane, *, clock_reversals=None):
    magic, lanes = struct.unpack_from(">4sI", data)
    assert magic == b"NDC1" and 0 < lanes == len(sessions)
    assert all(a < b for a, b in zip([start, *cuts[:-1]], cuts, strict=True))
    buckets = [dict(claim=[], result=[]) for _ in range(len(cuts) + 1)]
    offset = 8
    last = start
    for lane in range(lanes):
        count, = struct.unpack_from(">I", data, offset)
        offset += 4
        assert count == sessions[lane] == per_lane and count % 2 == 0
        previous = start
        for i in range(count):
            end, duration = struct.unpack_from(">qq", data, offset)
            offset += 16
            assert end >= start and duration > 0
            phase = "claim" if i % 2 == 0 else "result"
            bucket = bisect_left(cuts, end)
            if end < previous:
                # UTC timestamps can step back on the VM. JDBC durations use nanoTime.
                # Keep the raw times and accept the bucket only if either order gives the same assignment.
                assert clock_reversals is not None and bucket == bisect_left(cuts, previous), "Ambiguous commit boundary"
                left = start if bucket == 0 else cuts[bucket - 1]
                clock_reversals.append(dict(lane=lane, commit=i + 1, phase=phase, bucket=bucket + 1,
                        reversalMs=(previous - end) / MS, afterLowerBoundMs=(end - left) / MS,
                        beforeUpperBoundMs=(cuts[bucket] - previous) / MS if bucket < len(cuts) else None))
            buckets[bucket][phase].append(duration)
            previous = max(previous, end)
        last = max(last, previous)
    assert offset == len(data)
    return [{phase: stats(values) for phase, values in row.items()} for row in buckets], (last - cuts[-1]) / MS


def rates(before, after):
    return dict(directOnly=before, withMysql=after, delta=after - before, deltaPercent=100 * (after / before - 1))


def compare_window(before, after):
    assert before["through"] == after["through"] and before["receipts"] == after["receipts"]
    return dict(through=after["through"], receipts=after["receipts"],
                intervalMs=rates(before["intervalMs"], after["intervalMs"]),
                cumulativeMs=rates(before["cumulativeMs"], after["cumulativeMs"]),
                checkpointMeanMs=rates(before["checkpointPerGroup"]["meanMs"], after["checkpointPerGroup"]["meanMs"]),
                checkpointP95Ms=rates(before["checkpointPerGroup"]["p95Ms"], after["checkpointPerGroup"]["p95Ms"]),
                meanWriteMsPerReceipt=rates(before["writePerReceipt"]["meanMs"], after["writePerReceipt"]["meanMs"]),
                checkpoints=dict(directOnly=before["groups"], withMysql=after["groups"]),
                meanGroupSize=dict(directOnly=before["meanGroupSize"], withMysql=after["meanGroupSize"]))


def compare(directory, control, previous_directory):
    baseline = json.loads(control.read_bytes())
    full = control.with_name(baseline["fullReference"])
    assert sha256(full.read_bytes()).hexdigest() == baseline["fullReferenceSha256"]
    for filename, key in (("report.json", "rawReportSha256"), ("receipt-groups.bin", "receiptTraceSha256")):
        assert sha256((previous_directory / filename).read_bytes()).hexdigest() == baseline[key]
    # Recompute both windows from the original per-receipt traces, including checkpoint groups crossing a boundary.
    previous = summarize(previous_directory, full)
    normalized = json.loads(json.dumps(previous))
    assert normalized == baseline
    run = summarize(directory, full, mysql_load=True)
    return dict(control=control.name, controlSha256=sha256(control.read_bytes()).hexdigest(),
                **compare_runs(directory, baseline, run, full))


def worker_commits(directory, run, full):
    setup = run["launch"]["workerMysql"]
    assert setup["jdbcLanes"] == 4 and setup["batchSize"] == 5 and setup["cpus"] == 2 and setup["ramMiB"] == 2048
    assert setup["imageId"] == json.loads(full.read_bytes())["conditions"]["environment"]["imageIds"]["mysql"]
    db_raw = (directory / "db-report.json").read_bytes()
    db = json.loads(db_raw)
    assert db["matchedWarm"] == WARM and db["matchedCampaign"] == TARGETS and db["totalAttempts"] == WARM + TARGETS
    assert db["batchSize"] == 5 and db["sessionComCommitDeltas"] == [10_000] * 4
    assert int(db["mysql"]["logBin"]) == int(db["mysql"]["flushAtCommit"]) == int(db["mysql"]["syncBinlog"]) == 1
    assert int(db["mysql"]["bufferPoolBytes"]) == 512 * 2**20
    start = epoch_ns(run["startedUtc"])
    measured = run["measurement"]
    cuts = [start + round(row["cumulativeMs"] * MS) for row in measured["windows"]]
    trace = (directory / "db-commits.bin").read_bytes()
    clock_reversals = []
    bins, tail = commit_bins(trace, cuts, start, db["sessionComCommitDeltas"], 10_000, clock_reversals=clock_reversals)
    if clock_reversals:
        db["sameWindowClockReversals"] = clock_reversals
    assert all(bucket[phase]["count"] > 0 for bucket in bins[:-1] for phase in ("claim", "result"))
    assert all(sum(bucket[phase]["count"] for bucket in bins) * db["batchSize"] == TARGETS
               for phase in ("claim", "result"))
    for phase in ("claim", "result"):
        db[phase + "CommitsThroughLastAcceptance"] = sum(row[phase]["count"] for row in bins[:-1])
    db.update(commitsAfterLastAcceptance=bins[-1], lastResultMinusLastAcceptanceMs=tail,
              traceSha256=sha256(trace).hexdigest(), rawReportSha256=sha256(db_raw).hexdigest())
    return db, bins[:-1]


def compare_runs(directory, baseline, run, full):
    for key in ("runtime", "imageId", "cpus", "network", "targets", "warm", "clientProcesses", "sendersPerClient",
                "mockRamMiB", "mockSwapMiB", "mockMaxHeapMiB", "receiptSyncBatchSize", "receiptSyncWaitMs"):
        assert run["launch"][key] == baseline["launch"][key]
    assert run["java"] == baseline["java"] and run["limits"] == baseline["limits"]
    assert run["httpAudit"] == baseline["httpAudit"] and run["reopenedStore"] == baseline["reopenedStore"]
    db, bins = worker_commits(directory, run, full)
    measured = run["measurement"]
    windows = []
    for before, after, overlap in zip(baseline["measurement"]["windows"], measured["windows"], bins, strict=True):
        windows.append(dict(**compare_window(before, after), mysqlCommits=overlap))
    comparisons = {key: compare_window(baseline["measurement"][key], measured[key]) for key in ("early", "late", "all")}
    assert isclose(sum(row["intervalMs"]["delta"] for row in windows[7:]), comparisons["late"]["intervalMs"]["delta"])
    return dict(windows=windows, **comparisons, db=db,
                measured={k: v for k, v in run.items() if k not in ("fullGrouped", "goal", "fullReference", "fullReferenceSha256")})


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("directory", "control", "previous_directory", "output"):
        parser.add_argument(name, type=Path)
    args = parser.parse_args()
    result = compare(args.directory, args.control, args.previous_directory)
    args.output.write_text(json.dumps(result, indent=2, allow_nan=False) + "\n")
