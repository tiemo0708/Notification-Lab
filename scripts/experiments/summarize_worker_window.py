"""Combine bounded worker intervals on the shared Linux clock and reconcile a scheduled 10k campaign."""

import argparse
from bisect import bisect_right
from collections import Counter, defaultdict
from datetime import datetime
from decimal import Decimal
import hashlib
from itertools import groupby
import json
from math import ceil, isclose
from pathlib import Path
import re
import struct
from statistics import median_low
from typing import NamedTuple

from .summarize_campaign_processes import read
from .verify_unforced_campaign import summarize as reconcile_campaign

PHASES = ("HTTP", "INITIAL", "ADMITTED", "RESULT")
PARTS = ("CALL", "ACQUIRE", "SQL", "COMMIT")
RESULT_SQL_KINDS = ("OTHER", "OWNER_LOCK", "TASK_LOCK", "NOTIFICATION_UPDATE", "ATTEMPT_UPDATE")
DB = PHASES[1:]
HEADER = struct.Struct(">4sIII")
ANCHOR = struct.Struct(">qqq")
RECORD = struct.Struct(">BBBBqq")
MS = 1_000_000


class Span(NamedTuple):
    phase: str
    part: str
    start: int
    end: int
    batch: int = 0
    failed: bool = False
    sql_kind: str | None = None


def epoch_ns(value):
    match = re.fullmatch(r"(.+T\d\d:\d\d:\d\d)(?:\.(\d{1,9}))?(Z|[+-]\d\d:\d\d)", value)
    if not match:
        raise ValueError("Expected an ISO timestamp with an explicit timezone")
    seconds, fraction, zone = match.groups()
    whole = datetime.fromisoformat(seconds + zone.replace("Z", "+00:00"))
    return int(whole.timestamp()) * 1_000_000_000 + int((fraction or "").ljust(9, "0"))


class CommonClock:
    def __init__(self, anchors, *, warm_checkpoint=False):
        assert len(anchors) >= (3 if warm_checkpoint else 2)
        self.anchors = anchors
        self.monotonic = [row[0] for row in anchors]
        self.offsets = [wall - mono for mono, wall, _ in anchors]
        assert all(a[0] < b[0] and a[1] < b[1] for a, b in zip(anchors, anchors[1:]))
        assert all(0 <= bracket < MS for _, _, bracket in anchors)
        # Anchor 0 in NLW1 is taken after warm-up. Anchor 1 is taken at the first captured operation.
        self.capture_offsets = self.offsets[1:] if warm_checkpoint else self.offsets
        assert (
            max(self.capture_offsets) - min(self.capture_offsets) < MS
        ), "Clock moved by at least a millisecond during capture"

    def epoch(self, instant):
        assert self.monotonic[0] <= instant <= self.monotonic[-1], "Span outside clock calibration"
        index = min(bisect_right(self.monotonic, instant) - 1, len(self.monotonic) - 2)
        left, wall, _ = self.anchors[index]
        right, next_wall, _ = self.anchors[index + 1]
        return wall + (instant - left) * (next_wall - wall) // (right - left)


def read_monotonic_trace(path):
    """Decode each interval on the clock that measured it, before any inter-JVM alignment."""
    data = path.read_bytes()
    magic, count, dropped, anchor_count = HEADER.unpack_from(data)
    assert magic in (b"NLW1", b"NLW2") and 0 < count <= 180000 and dropped == 0
    offset = HEADER.size + anchor_count * ANCHOR.size
    assert len(data) == offset + count * RECORD.size
    anchors = list(ANCHOR.iter_unpack(data[HEADER.size : offset]))
    assert len(anchors) >= 3 and all(a[0] < b[0] for a, b in zip(anchors, anchors[1:]))
    spans = []
    for phase, part, detail, failed, start, end in RECORD.iter_unpack(memoryview(data)[offset:]):
        assert phase < len(PHASES) and part < len(PARTS) and failed in (0, 1)
        assert anchors[0][0] <= start <= end <= anchors[-1][0]
        assert phase != 0 or part == 0
        phase_name, part_name = PHASES[phase], PARTS[part]
        batch, kind = 0, None
        if (phase_name, part_name) == ("RESULT", "CALL"):
            assert 1 <= detail <= 5
            batch = detail
        elif magic == b"NLW2" and (phase_name, part_name) == ("RESULT", "SQL"):
            assert detail < len(RESULT_SQL_KINDS), "Unknown result SQL trace code"
            kind = RESULT_SQL_KINDS[detail]
        else:
            assert detail == 0
        spans.append(Span(phase_name, part_name, start, end, batch, bool(failed), kind))
    return (
        spans,
        anchors,
        dict(
            format=magic.decode(),
            dropped=dropped,
            records=count,
            sha256=hashlib.sha256(data).hexdigest(),
        ),
    )


def load_trace(path):
    native, anchors, meta = read_monotonic_trace(path)
    clock = CommonClock(anchors, warm_checkpoint=True)
    fixed_offset = median_low(clock.capture_offsets)
    spans = [s._replace(start=clock.epoch(s.start), end=clock.epoch(s.end)) for s in native]
    alternate_http = [
        s._replace(start=s.start + fixed_offset, end=s.end + fixed_offset)
        for s in native
        if s.phase == "HTTP"
    ]
    return (
        spans,
        alternate_http,
        dict(
            samples=len(anchors),
            offsetSpreadIncludingWarmupNs=max(clock.offsets) - min(clock.offsets),
            captureOffsetSpreadNs=max(clock.capture_offsets) - min(clock.capture_offsets),
            maxBracketNs=max(row[2] for row in anchors),
            dropped=meta["dropped"],
            records=meta["records"],
            sha256=meta["sha256"],
        ),
    )


def sweep(spans, start, end):
    assert end > start
    changes = []
    for span in spans:
        left, right = max(start, span.start), min(end, span.end)
        if left < right:
            changes.extend(((left, span.phase, span.part, 1), (right, span.phase, span.part, -1)))
    active = {(p, k): 0 for p in PHASES for k in PARTS}
    bins = [Counter(duration=0) for _ in range(5)]

    def accrue(delta):
        if not delta:
            return
        h = active["HTTP", "CALL"]
        assert 0 <= h <= 4 and all(n >= 0 for n in active.values())
        row = bins[h]
        row["duration"] += delta
        for phase in DB:
            for part in PARTS[1:]:
                assert (
                    active[phase, part] <= active[phase, "CALL"]
                ), "JDBC subcall escaped its transaction"
            if active[phase, "CALL"]:
                row[phase] += delta
        if any(active[p, "CALL"] for p in DB):
            row["anyDbTransaction"] += delta
        sql = any(active[p, "SQL"] for p in DB)
        commit = any(active[p, "COMMIT"] for p in DB)
        if sql:
            row["anySql"] += delta
        if commit:
            row["anyCommit"] += delta
        if sql or commit:
            row["sqlOrCommit"] += delta

    cursor = start
    for instant, group in groupby(sorted(changes), key=lambda event: event[0]):
        accrue(instant - cursor)
        for _, phase, part, change in group:
            active[phase, part] += change
        cursor = instant
    accrue(end - cursor)
    assert all(n == 0 for n in active.values())
    assert sum(row["duration"] for row in bins) == end - start
    area = sum(i * row["duration"] for i, row in enumerate(bins))
    clipped_http = sum(
        max(0, min(s.end, end) - max(s.start, start)) for s in spans if s.phase == "HTTP"
    )
    assert area == clipped_http
    overlap = ("anyDbTransaction", *DB, "anySql", "anyCommit", "sqlOrCommit")
    return dict(
        windowMs=(end - start) / MS,
        meanHttpConcurrency=area / (end - start),
        bins=[
            dict(
                http=i,
                durationMs=row["duration"] / MS,
                percent=100 * row["duration"] / (end - start),
                overlapMs={k: row[k] / MS for k in overlap},
            )
            for i, row in enumerate(bins)
        ],
    )


def distribution(spans, start, end, targets, *, include_tails=False):
    durations = sorted(s.end - s.start for s in spans)
    count, total = len(durations), sum(durations)
    assert count > 0
    result = dict(count=count, totalMs=total / MS)
    if start is not None or end is not None:
        assert start is not None and end is not None
        clipped = sum(max(0, min(s.end, end) - max(s.start, start)) for s in spans)
        result["insideWindowMs"] = clipped / MS
    result.update(
        msPerTarget=total / (MS * targets),
        meanMs=total / (MS * count),
        p95Ms=durations[ceil(0.95 * count) - 1] / MS,
        maxMs=durations[-1] / MS,
    )
    # HTTP intervals measure client duration. Response outcomes come from the independent receipt audit.
    if spans[0].phase != "HTTP":
        result["failures"] = sum(s.failed for s in spans)
    if include_tails:
        for percentile in (50, 99):
            result[f"p{percentile}Ms"] = durations[ceil(percentile * count / 100) - 1] / MS
    return result


def result_sql_breakdown(spans, start, end, targets):
    by_kind = defaultdict(list)
    for span in spans:
        if (span.phase, span.part) == ("RESULT", "SQL"):
            by_kind[span.sql_kind].append(span)
    if not by_kind or set(by_kind) == {None}:
        return None  # The NLW1 capture only recorded aggregate SQL duration.
    assert None not in by_kind, "Mixed tagged and untagged result SQL"
    total_ns = sum(s.end - s.start for group in by_kind.values() for s in group)
    grouped = {}
    for kind in RESULT_SQL_KINDS:
        if kind in by_kind:
            values = distribution(by_kind[kind], start, end, targets, include_tails=True)
            values["shareOfResultSqlPercent"] = (
                values["totalMs"] * MS * 100 / total_ns if total_ns else 0.0
            )
            grouped[kind] = values
    assert sum(row["count"] for row in grouped.values()) == sum(map(len, by_kind.values()))
    return dict(
        statements=grouped,
        otherCalls=len(by_kind.get("OTHER", ())),
        matchesFourStatementBaseline=set(by_kind) == set(RESULT_SQL_KINDS[1:])
        and all(len(group) == targets for group in by_kind.values()),
    )


def analyze(case, runtime):
    if not __debug__:
        raise RuntimeError("Verification requires Python assertions")
    proof = reconcile_campaign(case, runtime)
    assert read(case.parent / "summary.json") == proof
    assert proof["campaignRequestPartitions"] == proof["consumers"] == 4
    (raw,) = case.rglob("result.json")
    (checkpoint,) = case.rglob("retry-evidence.json")
    report, evidence = read(raw), read(checkpoint)
    milestones = evidence["acceptanceMillis"]
    start = epoch_ns(report["scheduledAtUtc"])

    def duration_ns(key):
        return int(Decimal(str(milestones[key])) * MS)

    end = start + duration_ns("last")
    for key, stamp in (("first", "firstAcceptedAtUtc"), ("p95", "p95AcceptedAtUtc")):
        assert start + duration_ns(key) == epoch_ns(milestones[stamp])

    targets = proof["measured"]
    all_spans, alternate_http, workers = [], [], {}
    for name, work in proof["measuredWorkByProcess"].items():
        (path,) = case.rglob("window-" + name + ".bin")
        spans, fixed_clock_http, clock = load_trace(path)
        alternate_http.extend(fixed_clock_http)
        assert (
            min(s.start for s in spans) >= start
        ), "Pre-schedule worker operations in the measured cohort"
        all_spans.extend(spans)
        counts = Counter((s.phase, s.part) for s in spans)
        before, after = report["workerBefore"][name], evidence["workers"][name]
        timers = {}
        names = ("worker.provider", "worker.claim.initial", "worker.claim.admitted", "worker.complete")
        for phase, timer in zip(PHASES, names, strict=True):
            warm_timer = before["stages"][timer]
            final_timer = after["stages"][timer]
            timers[phase] = dict(
                count=final_timer["count"] - warm_timer["count"],
                totalMs=final_timer["totalMs"] - warm_timer["totalMs"],
            )
            assert counts[phase, "CALL"] == timers[phase]["count"], (
                name,
                phase,
                counts[phase, "CALL"],
                timers[phase],
            )
        for phase in DB:
            assert counts[phase, "COMMIT"] == counts[phase, "ACQUIRE"] == counts[phase, "CALL"]
            assert counts[phase, "SQL"] >= counts[phase, "CALL"]
        admitted = {
            k: val - before["claimCommitsBySize"][k] for k, val in after["claimCommitsBySize"].items()
        }
        assert sum(admitted.values()) == counts["ADMITTED", "COMMIT"]
        assert sum(int(size) * n for size, n in admitted.items()) == work["completed"]
        result_sizes = Counter(s.batch for s in spans if (s.phase, s.part) == ("RESULT", "CALL"))
        assert sum(size * n for size, n in result_sizes.items()) == work["completed"]
        assert counts["HTTP", "CALL"] == work["providerCalls"]
        workers[name] = dict(
            clock=clock,
            applicationTimers=timers,
            measuredWork=work,
            claimCommitsBySize=admitted,
            resultCommitsBySize=dict(sorted(result_sizes.items())),
        )
        per_worker_sql = result_sql_breakdown(spans, start, end, work["completed"])
        if per_worker_sql is not None:
            workers[name]["resultSql"] = per_worker_sql
    grouped = defaultdict(list)
    for span in all_spans:
        grouped[span.phase, span.part].append(span)
    result_ends = [s.end for s in grouped["RESULT", "CALL"]]
    http = grouped["HTTP", "CALL"]
    histogram = sweep(all_spans, start, end)
    alternate = sweep(alternate_http, start, end)
    sensitivity = max(
        abs(a["durationMs"] - b["durationMs"])
        for a, b in zip(histogram["bins"], alternate["bins"], strict=True)
    )
    grouped_stats = {
        p: {
            k: distribution(items, start, end, targets)
            for (phase, k), items in grouped.items()
            if phase == p
        }
        for p in PHASES
    }
    http_in_window = sum(i["http"] * i["durationMs"] for i in histogram["bins"])
    assert isclose(http_in_window, grouped_stats["HTTP"]["CALL"]["insideWindowMs"], abs_tol=0.000001)
    proof_keys = (
        "startedUtc",
        "finishedUtc",
        "runtime",
        "images",
        "cpuSet",
        "mysqlCpuMax",
        "profile",
        "routing",
        "workerProcesses",
        "consumers",
        "campaignRate",
        "mockConfiguration",
        "measured",
        "warm",
        "realtime",
        "lag",
        "campaignOffsets",
        "realtimeOffsets",
        "deliveries",
        "events",
        "mockStats",
        "httpAudit",
        "rawReportSha256",
        "checkpointSha256",
        "junit",
    )
    summary = dict(
        scope="Local scheduled 10k, campaign client HTTP calls and worker database transactions across two JVMs",
        verified={k: proof[k] for k in proof_keys},
        partitions=proof["campaignRequestPartitions"],
        environment=read(case.parent / "environment.json"),
        workers=workers,
        mysqlDurability=report["mysqlDurability"],
        reconciledTopicPartitions=len(proof["partitionOffsets"]),
        acceptanceMs=proof["acceptanceMs"],
        acceptedPerSecond=proof["acceptedPerSecond"],
        mixedRealtimeApi=proof["mixedRealtimeApi"],
        scheduleToLastAcceptance=histogram,
        alternativeClockMaxBinDifferenceMs=sensitivity,
        workerStages=grouped_stats,
        firstHttpStartMs=(min(s.start for s in http) - start) / MS,
        lastClientReturnAfterLastAcceptanceMs=(max(s.end for s in http) - end) / MS,
        lastResultTransactionEndAfterLastAcceptanceMs=(max(result_ends) - end) / MS,
    )
    details = result_sql_breakdown(grouped["RESULT", "SQL"], start, end, targets)
    if details is not None:
        statements = details["statements"].values()
        result_sql = grouped_stats["RESULT"]["SQL"]
        assert sum(row["count"] for row in statements) == result_sql["count"]
        for field in ("totalMs", "insideWindowMs"):
            assert isclose(
                sum(row[field] for row in statements), result_sql[field], rel_tol=0, abs_tol=1e-6
            )
        summary["traceFormat"] = "NLW2"
        summary["resultSql"] = details
    return summary


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("case", type=Path)
    parser.add_argument("runtime", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    data = analyze(args.case, args.runtime)
    args.output.write_text(json.dumps(data, indent=2, allow_nan=False) + "\n")
