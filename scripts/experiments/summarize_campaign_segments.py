"""Align 10,000-receipt windows with the two campaign workers' monotonic JDBC measurements."""

import argparse
from bisect import bisect_left, bisect_right
from collections import Counter, defaultdict
from hashlib import sha256
import json
from math import ceil, isclose
from pathlib import Path
import struct

from .compare_campaign_mock_memory import trial
from .summarize_campaign_processes import read
from .summarize_worker_window import MS, epoch_ns, read_monotonic_trace

RECEIPT_HEADER = struct.Struct(">4sI")
RECEIPT = struct.Struct(">qqqq")
WINDOW = 10_000


def stats(values):
    ordered = sorted(values)
    if not ordered:
        return {"count": 0, "sumMs": 0, "meanMs": None, "p95Ms": None, "p99Ms": None, "maxMs": None}
    total = sum(ordered) / MS
    return {"count": len(ordered), "sumMs": total, "meanMs": total / len(ordered),
            "p95Ms": ordered[ceil(0.95 * len(ordered)) - 1] / MS,
            "p99Ms": ordered[ceil(0.99 * len(ordered)) - 1] / MS, "maxMs": ordered[-1] / MS}


def receipt_windows(data, start, *, size=WINDOW):
    magic, count = RECEIPT_HEADER.unpack_from(data)
    assert magic == b"NLS1" and count > 0 and count % size == 0
    assert len(data) == RECEIPT_HEADER.size + count * RECEIPT.size
    receipts = sorted(RECEIPT.iter_unpack(memoryview(data)[RECEIPT_HEADER.size:]))
    assert all(t >= start and min(wait, insert, sync) >= 0 for t, wait, insert, sync in receipts)
    boundaries, rows = [], []
    previous = start
    for offset in range(0, count, size):
        group = receipts[offset:offset + size]
        cutoff = group[-1][0]
        assert cutoff > previous
        if offset:
            assert group[0][0] > previous, "Equal acceptance times straddle a window boundary"
        gaps = [b[0] - a[0] for a, b in zip(group, group[1:])]
        gaps.append(group[0][0] - previous)
        elapsed = cutoff - previous
        rows.append({
            "acceptedThrough": offset + size, "windowMs": elapsed / MS, "elapsedMs": (cutoff - start) / MS,
            "perSecond": size * 1_000_000_000 / elapsed, "longestAcceptanceGapMs": max(gaps) / MS,
            "mockLockWait": stats(r[1] for r in group), "receiptInsert": stats(r[2] for r in group),
            "receiptCheckpointSync": stats(r[3] for r in group), "receiptWrite": stats(r[2] + r[3] for r in group),
        })
        boundaries.append(cutoff)
        previous = cutoff
    return receipts, boundaries, rows


def bucket(end, start, boundaries):
    # Previous cutoff is exclusive; a commit ending exactly at this cutoff belongs to this window.
    return -1 if end < start else bisect_left(boundaries, end)


class SegmentClock:
    """Interpolate paired samples; test attribution across the full observed offset range."""

    def __init__(self, anchors):
        self.anchors = anchors
        self.ticks = [mono for mono, _, _ in anchors]
        assert len(anchors) >= 3
        assert all(a[0] < b[0] and a[1] < b[1] for a, b in zip(anchors, anchors[1:]))
        assert all(0 <= bracket < MS for _, _, bracket in anchors)
        self.earliest = min(wall - mono - (bracket + 1) // 2 for mono, wall, bracket in anchors)
        self.latest = max(wall - mono + (bracket + 1) // 2 for mono, wall, bracket in anchors)

    def align(self, tick):
        assert self.ticks[0] <= tick <= self.ticks[-1]
        i = min(bisect_right(self.ticks, tick) - 1, len(self.ticks) - 2)
        a, wall, _ = self.anchors[i]
        b, next_wall, _ = self.anchors[i + 1]
        return wall + (tick - a) * (next_wall - wall) // (b - a)


def worker_windows(case, report, start, boundaries):
    groups = [defaultdict(list) for _ in range(len(boundaries) + 2)]
    certain, possible = defaultdict(list), defaultdict(list)
    traces = {}
    for name, worker in report["retryEvidence"]["workers"].items():
        native, anchors, meta = read_monotonic_trace(case / f"window-{name}.bin")
        clock = SegmentClock(anchors)
        phases, batches = Counter(), Counter()
        ambiguous = Counter()
        for span in native:
            assert not span.failed and span.part in ("CALL", "COMMIT")
            key = span.phase + "." + span.part
            index = 1 + bucket(clock.align(span.end), start, boundaries)
            first = 1 + bucket(span.end + clock.earliest, start, boundaries)
            last = 1 + bucket(span.end + clock.latest, start, boundaries)
            assert first <= index <= last
            duration = span.end - span.start
            groups[index][key].append(duration)
            for candidate in range(first, last + 1):
                possible[candidate, key].append(duration)
            if first == last:
                certain[index, key].append(duration)
            else:
                ambiguous[key] += 1
            phases[key] += 1
            if key == "RESULT.CALL":
                batches[span.batch] += 1
        prior = report["workerBefore"][name]
        def stage_count(stage):
            return worker["stages"][stage]["count"] - prior["stages"][stage]["count"]

        assert phases["INITIAL.COMMIT"] == worker["initialCommits"]["count"] - prior["initialCommits"]["count"]
        for phase, stage in (("INITIAL", "worker.claim.initial"), ("ADMITTED", "worker.claim.admitted"),
                             ("RESULT", "worker.complete")):
            assert phases[phase + ".CALL"] == phases[phase + ".COMMIT"] == stage_count(stage)
        assert phases["RESULT.COMMIT"] == sum(batches.values())
        attempts = sum(k * v for k, v in batches.items())
        assert attempts == stage_count("worker.provider")
        grouped_claims = sum(worker["claimCommitsBySize"].values()) - sum(prior["claimCommitsBySize"].values())
        completed = worker["completed"] - prior["completed"]
        assert grouped_claims <= phases["ADMITTED.COMMIT"]
        # The 100k runtime disables the 10k HTTP sample buffer. The independent provider
        # and acceptance counters are reconciled by trial(); these files cover worker DB operations.
        assert phases["HTTP.CALL"] == 0
        traces[name] = {**meta, "anchors": len(anchors), "maxClockBracketNs": max(a[2] for a in anchors),
                        "clockOffsetEnvelopeNs": clock.latest - clock.earliest,
                        "ambiguousAtBoundary": dict(ambiguous), "counts": dict(phases),
                        "completedTargets": completed, "resultAttempts": attempts, "groupedClaims": grouped_claims,
                        "resultCommitsBySize": dict(sorted(batches.items()))}

    summary = [{name: stats(values) for name, values in sorted(group.items())} for group in groups]
    for (index, key), pool in possible.items():
        fixed = certain[index, key]
        # Conservative mean bounds, allowing every ambiguous completion to move independently.
        summary[index].setdefault(key, stats(()))["clockSensitivity"] = {
            "minCount": len(fixed), "maxCount": len(pool), "minMeanMs": sum(fixed) / (MS * len(pool)),
            "maxMeanMs": sum(pool) / (MS * len(fixed)) if fixed else None,
        }
    return summary[1:-1], summary[0], summary[-1], traces


def summarize(directory, runtime):
    if not __debug__:
        raise RuntimeError("Run evidence verification with assertions enabled")
    case, = directory.glob("01-*")
    raw, = (case / "reports").rglob("result.json")
    report = read(raw)
    conditions, run = trial(directory, runtime, 768)
    flag = "-Dcampaign.delivery.segmentTiming=true"
    assert flag in conditions["flags"] and flag in conditions["peerFlags"]
    assert run["status"] == "completed"
    start = epoch_ns(report["scheduledAtUtc"])
    data = (case / "receipt-segments.bin").read_bytes()
    receipts, boundaries, windows = receipt_windows(data, start)
    milestone = report["retryEvidence"]["acceptanceMillis"]
    assert len(receipts) == run["campaignAccepted"] == 100_000
    for rank, metric in ((1, "first"), (95_000, "p95"), (100_000, "last")):
        assert isclose((receipts[rank - 1][0] - start) / MS, milestone[metric], rel_tol=0, abs_tol=1e-6)
    for rank, name in ((1, "firstAcceptedAtUtc"), (95_000, "p95AcceptedAtUtc")):
        assert receipts[rank - 1][0] == epoch_ns(milestone[name])
    by_window, before, after, traces = worker_windows(case, report, start, boundaries)
    retried = [r for r in report["retryEvidence"]["deliveries"]["multiAttemptTargets"] if r["cohort"] == "measured"]
    extra_attempts = sum(r["attempts"] - 1 for r in retried)
    assert sum(t["resultAttempts"] for t in traces.values()) == len(receipts) + extra_attempts
    prior_outcomes = Counter(h["errorCode"] for r in retried for h in r["history"][:-1])
    for window, worker in zip(windows, by_window, strict=True):
        window["worker"] = worker
    return {
        "conditions": {"campaignTargets": 100_000, "windowSize": WINDOW, "partitions": 4,
                       "workers": 2, "consumersPerWorker": 2, "mockRamMiB": 768, "mockSwapMiB": run["mockSwapMiB"],
                       "cpuSet": read(case / "launch.json")["cpuSet"], "redisQuota": conditions["redisQuotaPolicy"],
                       "mysqlDurability": conditions["mysqlDurability"], "profile": report["campaignProfile"],
                       "routing": conditions["routing"], "mock": report["retryEvidence"]["mockConfiguration"],
                       "precheckBatch": True, "maxTargetsPerResultCommit": report["requestedMaxCampaignSuccessesPerCommit"]},
        "run": run, "runtime": read(directory / "summary.json")["runtime"],
        "campaignRetries": {"targetsWithRetries": len(retried), "extraAttempts": extra_attempts,
                            "previousAttemptErrorCodes": dict(prior_outcomes)},
        "windowBasis": "First observed unique campaign HTTP 202, sorted by UTC; worker operations bucketed by end UTC. Durations use the measuring JVM's monotonic clock.",
        "receiptTraceSha256": sha256(data).hexdigest(), "workerTraces": traces, "windows": windows,
        "workerBeforeSchedule": before, "workerAfterLastAcceptance": after,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("directory", "runtime", "output"):
        parser.add_argument(name, type=Path)
    args = parser.parse_args()
    args.output.write_text(json.dumps(summarize(args.directory, args.runtime), indent=2, allow_nan=False) + "\n")
