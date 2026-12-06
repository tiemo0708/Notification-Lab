"""Reconcile 100k receipt-sync trials in execution order and compare Mock writes with worker commits."""
import argparse
from collections import Counter, defaultdict
from dataclasses import dataclass
from hashlib import sha256
import json
from math import isclose
from pathlib import Path
import struct

from .compare_campaign_mock_memory import trial
from .compare_campaign_receipt_sync import sync_counts
from .summarize_campaign_processes import binary_manifest, read
from .summarize_campaign_segments import stats, worker_windows
from .summarize_worker_window import MS, epoch_ns, read_monotonic_trace

HEADER = struct.Struct(">4sII")
GROUP = struct.Struct(">Bqq")
MEMBER = struct.Struct(">qqqq")
PHASES = ("INITIAL", "ADMITTED", "RESULT")
FLAGS = ("-Dcampaign.delivery.receiptGroupTiming=true", "-Dcampaign.delivery.segmentTiming=true")


@dataclass(frozen=True, slots=True)
class Receipt:
    accepted: int
    lock: int
    fill: int
    resume: int
    insert: int
    sync: int
    group_index: int = -1


def read_groups(data, limit, counts):
    magic, groups, total = HEADER.unpack_from(data)
    expected = {int(k): v for k, v in counts["byGroupSize"].items()}
    assert magic == b"NRG1" and total == counts["campaignAndMixedReceipts"] and groups == counts["checkpointSyncs"]
    assert len(data) == HEADER.size + groups * GROUP.size + total * MEMBER.size
    offset = HEADER.size
    histogram = Counter()
    campaign = []
    live = 0
    group_open, inserts, syncs = [], [], []
    for group_index in range(groups):
        size, insert, sync = GROUP.unpack_from(data, offset)
        assert 1 <= size <= limit and min(insert, sync) >= 0
        offset += GROUP.size
        histogram[size] += 1
        inserts.append(insert)
        syncs.append(sync)
        previous_fill = None
        for _ in range(size):
            stamp, lock, fill, resume = MEMBER.unpack_from(data, offset)
            offset += MEMBER.size
            assert min(stamp, lock, fill, resume) >= 0
            if previous_fill is None:
                group_open.append(fill)
            else:
                assert previous_fill >= fill, "A later admission cannot have waited longer for the same write"
            previous_fill = fill
            if stamp:
                campaign.append(Receipt(stamp, lock, fill, resume, insert, sync, group_index))
            else:
                live += 1
    assert offset == len(data) and histogram == Counter(expected)
    assert len(campaign) + live == total
    campaign.sort(key=lambda r: r.accepted)
    actual = dict(collection=stats(group_open), insert=stats(inserts), checkpoint=stats(syncs),
                  write=stats(i + s for i, s in zip(inserts, syncs, strict=True)))
    return campaign, live, actual


def campaign_stats(receipts):
    # A group spends its write time once, while each participating request experiences that same interval.
    return dict(lock=stats(r.lock for r in receipts), fill=stats(r.fill for r in receipts),
                insert=stats(r.insert for r in receipts), checkpoint=stats(r.sync for r in receipts),
                write=stats(r.insert + r.sync for r in receipts), resume=stats(r.resume for r in receipts),
                observedPath=stats(r.lock + r.fill + r.insert + r.sync + r.resume for r in receipts))


def commit_totals(case, report, traces):
    durations = defaultdict(list)
    for name in traces:
        records, _, _ = read_monotonic_trace(case / f"window-{name}.bin")
        for record in records:
            if record.part == "COMMIT":
                assert record.phase in PHASES and not record.failed
                durations[record.phase].append(record.end - record.start)
    result = {phase: stats(durations[phase]) for phase in PHASES}
    for phase in PHASES:
        assert result[phase]["count"] == sum(t["counts"][phase + ".COMMIT"] for t in traces.values())
    initial = sum(w["initialCommits"]["totalMillis"] - report["workerBefore"][name]["initialCommits"]["totalMillis"]
                  for name, w in report["retryEvidence"]["workers"].items())
    assert isclose(initial, result["INITIAL"]["sumMs"], rel_tol=1e-7, abs_tol=0.01)
    return result


def timing(case, report, row):
    raw = (case / "receipt-groups.bin").read_bytes()
    receipts, live, group = read_groups(raw, row["receiptSyncBatchSize"], row["receiptSync"])
    start = epoch_ns(report["scheduledAtUtc"])
    assert len(receipts) == row["campaignAccepted"] == 100_000 and live == row["mixedRealtimeApi"]["count"]
    for rank, metric in ((1, "first"), (95_000, "p95"), (100_000, "last")):
        assert isclose((receipts[rank - 1].accepted - start) / MS, row["acceptanceMs"][metric], rel_tol=0, abs_tol=1e-6)

    chunks = [receipts[i:i + 10_000] for i in range(0, len(receipts), 10_000)]
    boundaries = [chunk[-1].accepted for chunk in chunks]
    by_window, before, after, traces = worker_windows(case, report, start, boundaries)
    windows = []
    previous = start
    for chunk, cutoff, worker in zip(chunks, boundaries, by_window, strict=True):
        assert previous < chunk[0].accepted <= cutoff
        measured = campaign_stats(chunk)
        windows.append(dict(through=(len(windows) + 1) * 10_000, elapsedMs=(cutoff - previous) / MS,
                            mockMsPerReceipt={k: measured[k]["meanMs"] for k in measured},
                            jdbcCommit={p: {k: worker[p + ".COMMIT"][k] for k in ("count", "meanMs", "sumMs", "p95Ms")}
                                        for p in PHASES}))
        previous = cutoff
    commits = commit_totals(case, report, traces)
    for phase, all_calls in commits.items():
        key = phase + ".COMMIT"
        n = before.get(key, {}).get("count", 0) + after.get(key, {}).get("count", 0)
        assert sum(w["jdbcCommit"][phase]["count"] for w in windows) + n == all_calls["count"]
    return dict(receiptTraceSha256=sha256(raw).hexdigest(), workerTraces=traces,
                physicalGroups=group, campaignReceipt=campaign_stats(receipts), workerJdbcCommit=commits,
                windows=windows, commitsBeforeSchedule={p: before.get(p + ".COMMIT", {}).get("count", 0) for p in PHASES},
                commitsAfterLastAcceptance={p: after.get(p + ".COMMIT", {}).get("count", 0) for p in PHASES})


def paired_effect(rows):
    if any(r["status"] != "completed" for r in rows):
        return None
    by_limit = {r["receiptSyncBatchSize"]: r for r in rows}
    single, group = by_limit[1], by_limit[5]
    delta = group["acceptanceMs"]["last"] - single["acceptanceMs"]["last"]
    return dict(groupedMinusSingleLastMs=delta, groupedMinusSingleLastPercent=100 * delta / single["acceptanceMs"]["last"],
                groupedMinusSingleApiP95Ms=group["mixedRealtimeApi"]["p95"] - single["mixedRealtimeApi"]["p95"],
                fewerCheckpointsPerReceiptPercent=100 * (1 - single["receiptSync"]["receiptsPerSync"] /
                                                         group["receiptSync"]["receiptsPerSync"]))


def measured_pair(root, runtime, conditions, order):
    rows = []
    mode_names = {1: "single", 5: "grouped"}
    for position, limit in enumerate(order, 1):
        directory = root / f"{position:02}-{mode_names[limit]}"
        settings, row = trial(directory, runtime, 768)
        for key in ("flags", "peerFlags"):
            for flag in (*FLAGS, f"-Dcampaign.delivery.receiptSyncBatchSize={limit}"):
                assert settings[key].count(flag) == 1
                settings[key].remove(flag)
        assert settings == conditions, "Workload, infrastructure or non-diagnostic flags changed"
        if rows:
            assert epoch_ns(rows[-1]["finishedUtc"]) < epoch_ns(row["startedUtc"])
        row["receiptSyncBatchSize"] = limit
        if row["status"] == "completed":
            case, = directory.glob("01-*")
            row["receiptSync"] = sync_counts(read(case / "receipt-sync.json"), limit, row)
            report = read(next((case / "reports").rglob("result.json")))
            row["timing"] = timing(case, report, row)
        rows.append(row)
    return rows


def compare(root, runtime, prior):
    if not __debug__:
        raise RuntimeError("Run the comparison with assertions enabled")
    forward = read(prior)
    assert [(r["receiptSyncBatchSize"], r["status"]) for r in forward["runs"]] == [(1, "completed"), (5, "completed")]
    assert forward["targetsPerRun"] == 100_000
    manifest = binary_manifest(runtime)
    assert manifest["lib"] == forward["runtime"]["lib"]
    rows = measured_pair(root, runtime, forward["conditions"], (5, 1))
    return dict(pairedEffects=dict(forward=paired_effect(forward["runs"]), reverse=paired_effect(rows)),
                conditions=forward["conditions"], extraTimingFlags=list(FLAGS), targetsPerRun=100_000,
                runtime=manifest, forwardRuntime=forward["runtime"], thresholds=forward["thresholds"],
                forwardFile=prior.name, forwardSha256=sha256(prior.read_bytes()).hexdigest(),
                forward=[{k: r[k] for k in ("receiptSyncBatchSize", "acceptanceMs", "mixedRealtimeApi", "receiptSync",
                                             "meetsBoth", "workerStages")} for r in forward["runs"]], reverse=rows)


def phase_cost(windows):
    # Every window has 10,000 unique receipts. JDBC group sizes can change between windows.
    elapsed = sum(w["elapsedMs"] for w in windows)
    costs = dict(targets=len(windows) * 10_000, elapsedMs=elapsed,
                 mockWriteMsPerReceipt=sum(w["mockMsPerReceipt"]["write"] for w in windows) / len(windows),
                 mockFillMsPerReceipt=sum(w["mockMsPerReceipt"]["fill"] for w in windows) / len(windows))
    for phase, name in (("ADMITTED", "claim"), ("RESULT", "result")):
        measurements = [w["jdbcCommit"][phase] for w in windows]
        count = sum(m["count"] for m in measurements)
        assert count > 0
        costs[name + "CommitCount"] = count
        costs[name + "MsPerCommit"] = sum(m["sumMs"] for m in measurements) / count
    return costs


def compare_tail(row):
    summary = {k: row[k] for k in ("run", "receiptSyncBatchSize", "status")}
    if row["status"] != "completed":
        return summary
    windows = row["timing"]["windows"]
    assert [w["through"] for w in windows] == list(range(10_000, 100_001, 10_000))
    early, late = phase_cost(windows[:7]), phase_cost(windows[7:])
    assert isclose(early["elapsedMs"] + late["elapsedMs"], row["acceptanceMs"]["last"], rel_tol=0, abs_tol=1e-6)
    ratio = {metric: late[metric] / early[metric]
             for metric in ("mockWriteMsPerReceipt", "claimMsPerCommit", "resultMsPerCommit")}
    summary.update(first70000=early, last30000=late, lateToEarlyRatio=ratio)
    return summary


def forward_repeat(root, runtime, prior):
    if not __debug__:
        raise RuntimeError("Run the comparison with assertions enabled")
    baseline = read(prior)
    reverse = baseline["reverse"]
    assert [(r["receiptSyncBatchSize"], r["status"]) for r in reverse] == [(5, "completed"), (1, "completed")]
    assert baseline["targetsPerRun"] == 100_000 and baseline["extraTimingFlags"] == list(FLAGS)
    assert binary_manifest(runtime) == baseline["runtime"], "The instrumented classes or dependencies changed"
    forward = measured_pair(root, runtime, baseline["conditions"], (1, 5))
    assert epoch_ns(reverse[-1]["finishedUtc"]) < epoch_ns(forward[0]["startedUtc"])
    return dict(targetsPerRun=100_000, conditions=baseline["conditions"], thresholds=baseline["thresholds"],
                extraTimingFlags=list(FLAGS), runtime=baseline["runtime"], priorReverseFile=prior.name,
                priorReverseSha256=sha256(prior.read_bytes()).hexdigest(), forward=forward,
                phaseComparison=dict(priorReverse=[compare_tail(r) for r in reverse],
                                     forward=[compare_tail(r) for r in forward]),
                pairedEffects=dict(priorReverse=paired_effect(reverse), forward=paired_effect(forward)))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--forward-repeat", action="store_true",
                        help="Compare single→grouped against an instrumented grouped→single report")
    for name in ("runs", "runtime", "prior", "output"):
        parser.add_argument(name, type=Path)
    args = parser.parse_args()
    aggregate = forward_repeat if args.forward_repeat else compare
    args.output.write_text(json.dumps(aggregate(args.runs, args.runtime, args.prior), indent=2, allow_nan=False) + "\n")
