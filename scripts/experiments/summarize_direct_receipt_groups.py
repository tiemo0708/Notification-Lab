"""Reconcile a 100k local direct-HTTP trial and aggregate receipt groups by server acceptance order."""
import argparse
from collections import Counter, defaultdict
from hashlib import sha256
import json
from math import isclose
from pathlib import Path

from .compare_receipt_group_timing import read_groups
from .summarize_campaign_processes import read
from .summarize_campaign_segments import stats
from .summarize_worker_window import MS, epoch_ns

TARGETS = 100_000
WARM = 2400
WINDOW = 10_000


def group_cost(receipts, groups):
    sizes = Counter(size for size, _, _ in groups)
    members = sum(size * count for size, count in sizes.items())
    return dict(receipts=len(receipts), groups=len(groups), assignedGroupMembers=members,
                groupsBySize={k: sizes[k] for k in range(1, 6)}, meanGroupSize=members / len(groups) if groups else None,
                checkpointPerGroup=stats(sync for _, _, sync in groups),
                writePerGroup=stats(insert + sync for _, insert, sync in groups),
                checkpointPerReceipt=stats(r.sync for r in receipts),
                writePerReceipt=stats(r.insert + r.sync for r in receipts),
                collectionPerReceipt=stats(r.fill for r in receipts))


def slowest_receipt_stages(receipts):
    def total(r):
        return r.lock + r.fill + r.insert + r.sync + r.resume
    slow = max(receipts, key=total)
    return dict(groupSequence=slow.group_index + 1, observedMs=total(slow)/MS, initialMonitorMs=slow.lock/MS,
                collectionMs=slow.fill/MS, insertMs=slow.insert/MS, checkpointMs=slow.sync/MS, resumeMs=slow.resume/MS)


def acceptance_windows(receipts, start, window=WINDOW, split=7):
    assert len(receipts) % window == 0 and 0 < split < len(receipts) // window
    assert start <= receipts[0].accepted and all(a.accepted <= b.accepted for a, b in zip(receipts, receipts[1:]))
    members = defaultdict(list)
    for rank, receipt in enumerate(receipts):
        assert receipt.group_index >= 0
        members[receipt.group_index].append(rank)
    # A group can deliver 202 responses on opposite sides of a window boundary.
    # Attribute its single physical write to the window in which its last member was accepted.
    bins = [[] for _ in range(len(receipts) // window)]
    spanning = 0
    for ranks in members.values():
        last = receipts[ranks[-1]]
        bins[ranks[-1] // window].append((len(ranks), last.insert, last.sync))
        spanning += ranks[0] // window != ranks[-1] // window

    def aggregate(first_bin, end_bin):
        batch = receipts[first_bin * window:end_bin * window]
        groups = [g for b in bins[first_bin:end_bin] for g in b]
        previous = start if first_bin == 0 else receipts[first_bin * window - 1].accepted
        end = batch[-1].accepted
        return dict(through=end_bin * window, intervalMs=(end - previous) / MS,
                    cumulativeMs=(end - start) / MS, **group_cost(batch, groups))

    windows = [aggregate(i, i + 1) for i in range(len(bins))]
    assert sum(r["groups"] for r in windows) == len(members)
    assert sum(r["assignedGroupMembers"] for r in windows) == len(receipts)
    assert isclose(sum(r["intervalMs"] for r in windows), windows[-1]["cumulativeMs"], abs_tol=1e-6)
    return dict(windows=windows, spanningGroups=spanning,
                boundaryTies=sum(receipts[i - 1].accepted == receipts[i].accepted for i in range(window, len(receipts), window)),
                early=aggregate(0, split), late=aggregate(split, len(bins)), all=aggregate(0, len(bins)))


def summarize(directory, reference, *, mysql_load=False):
    if not __debug__:
        raise RuntimeError("Evidence checks require Python assertions")
    launch, finish, report = (read(directory / name) for name in ("launch.json", "finish.json", "report.json"))
    full = read(reference)
    assert launch["runtime"] == full["runtime"] and launch["imageId"] == full["conditions"]["environment"]["imageIds"]["app"]
    assert launch["localUnixSocket"] and launch["network"] == "none + shared loopback" and launch["roles"] == ["mock", "0", "1"]
    assert launch["targets"] == TARGETS and launch["warm"] == WARM
    assert launch["clientProcesses"] == launch["sendersPerClient"] == 2
    assert ("workerMysql" in launch) == mysql_load
    expected_states = set(launch["roles"]) | ({"db-load", "mysql"} if mysql_load else set())
    assert set(finish["states"]) == expected_states
    assert all(s == {"Status": "exited", "ExitCode": 0, "OOMKilled": False} for s in finish["states"].values())
    assert launch["receiptSyncBatchSize"] == report["sync"]["sizeLimit"] == 5
    assert launch["receiptSyncWaitMs"] == report["sync"]["waitMs"] == 1
    limits = report["limits"]
    assert limits["cpus"] == launch["cpus"] == "0-3" and limits["memoryBytes"] == launch["mockRamMiB"] * 2**20 == 768 * 2**20
    assert limits["swapBytes"] == launch["mockSwapMiB"] * 2**20 == 384 * 2**20
    assert 0 < limits["heapBytes"] <= launch["mockMaxHeapMiB"] * 2**20 == 128 * 2**20
    audit, ledger = report["httpAudit"], report["reopenedStore"]
    assert audit == dict(uniqueCampaign=TARGETS, uniqueWarm=WARM, uniqueRealtime=0, duplicates=0, invalid=0)
    n = TARGETS + WARM
    assert ledger == dict(httpResponses=n, rows=n, matchingKeyAndReceipt=n, missing=0, duplicateAcceptances=0)
    for state, count in ((report["before"], WARM), (report["after"], n)):
        assert state["requests"] == state["accepted"] == state["storedAcceptances"] == count
        assert not any(state[k] for k in ("idempotencyReplays", "serverErrors", "permanentFailures", "busy", "rateLimited", "active"))
    assert report["after"]["maxActive"] == 4
    before, after = (report["sync"][k] for k in ("before", "after"))
    assert set(before) == set(after) == {str(i) for i in range(1, 6)}
    histogram = {int(k): after[k] - before[k] for k in before}
    assert all(0 <= before[k] <= after[k] for k in before)
    assert sum(int(k) * v for k, v in before.items()) == WARM
    assert sum(k * v for k, v in histogram.items()) == TARGETS and histogram[5] == 0
    data = (directory / "receipt-groups.bin").read_bytes()
    evidence = dict(byGroupSize=histogram, checkpointSyncs=sum(histogram.values()), campaignAndMixedReceipts=TARGETS)
    receipts, live, physical = read_groups(data, 5, evidence)
    assert live == 0 and len(receipts) == TARGETS
    start = epoch_ns(report["startedUtc"])
    ms = report["acceptanceMs"]
    assert ms["p95Target"] == 95_000
    for k, rank in (("first", 1), ("p95", 95_000), ("last", TARGETS)):
        assert isclose((receipts[rank - 1].accepted - start) / MS, ms[k], abs_tol=1e-6, rel_tol=0)
    grouped = acceptance_windows(receipts, start)
    assert grouped["all"]["groupsBySize"] == histogram and grouped["all"]["checkpointPerGroup"] == physical["checkpoint"]
    control, = (r for r in full["forward"] if r["receiptSyncBatchSize"] == 5 and r["status"] == "completed")
    phase, = (r for r in full["phaseComparison"]["forward"] if r["receiptSyncBatchSize"] == 5)
    target = full["thresholds"]["lastAcceptanceMs"]
    required_rate = TARGETS * 1000 / target
    return dict(launch=launch, finish=finish, limits=limits, java=report["java"], startedUtc=report["startedUtc"],
                acceptanceMs=ms, directPerSecond=TARGETS * 1000 / ms["last"], httpAudit=audit,
                afterWarmup=report["before"], afterMeasurement=report["after"], reopenedStore=ledger,
                syncCounters=report["sync"], receiptTraceSha256=sha256(data).hexdigest(),
                rawReportSha256=sha256((directory / "report.json").read_bytes()).hexdigest(), measurement=grouped,
                **({"slowestReceiptStages": slowest_receipt_stages(receipts)} if "receiptWait" in launch else {}),
                fullReference=reference.name, fullReferenceSha256=sha256(reference.read_bytes()).hexdigest(),
                fullGrouped=dict(acceptanceMs=control["acceptanceMs"], acceptedPerSecond=control["acceptedPerSecond"],
                                 mixedApiP95Ms=control["mixedRealtimeApi"]["p95"], phases=phase),
                goal=dict(targets=1_000_000, seconds=1200, requiredPerSecond=required_rate, full100kTargetMs=target,
                          full100kGapMs=control["acceptanceMs"]["last"] - target,
                          fullThroughputIncreasePercent=100 * (required_rate / control["acceptedPerSecond"] - 1),
                          fullRealtimeP95ThresholdMs=full["thresholds"]["mixedRealtimeP95Ms"]))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("directory", "reference", "output"):
        parser.add_argument(name, type=Path)
    args = parser.parse_args()
    args.output.write_text(json.dumps(summarize(args.directory, args.reference), indent=2, allow_nan=False) + "\n")
