"""Reconcile four isolated Mock runs and their cgroup memory samples inside the acceptance window."""

import argparse
from collections import defaultdict
import hashlib
import json
from pathlib import Path
from statistics import median

from .summarize_campaign_http_cpu import trial
from .summarize_campaign_processes import read
from .summarize_campaign_role_cpu import MIB, ROLES, pool, validate_topology
from .summarize_worker_window import epoch_ns

ORDER = (256, 384, 384, 256)
MAX_INTERVAL_MS = 500
COMPOSITION = (
    "memory.current",
    "anon",
    "file",
    "sock",
    "kernel",
    "file_dirty",
    "VmRSS",
    "RssAnon",
    "memory.swap.current",
    "VmSwap",
)
COUNTERS = (
    "pgscan",
    "pgsteal",
    "pgscan_direct",
    "pgsteal_direct",
    "pgscan_kswapd",
    "pgsteal_kswapd",
    "pgmajfault",
    "workingset_refault_file",
    "psi.some",
    "psi.full",
    "event.max",
    "event.sock_throttled",
    "event.oom",
    "event.oom_kill",
)


def bounds(sample):
    start, end = epoch_ns(sample["fromUtc"]), epoch_ns(sample["toUtc"])
    assert start <= end, "Reversed sample bracket"
    return start, end


def observed(gauges):
    result = {}
    for key in COMPOSITION:
        values = [row[key] for row in gauges]
        result[key] = {"min": min(values), "median": median(values), "max": max(values)}
    return result


def profile(window, samples, elapsed_ms):
    start, end = window["start"], window["end"]
    a, b = bounds(start)
    c, d = bounds(end)
    assert b < c and elapsed_ms > 0
    first, last = start["mockMemory"], end["mockMemory"]
    size = first["kernelPageBytes"]
    assert size > 0 and size == last["kernelPageBytes"]
    assert first.keys() == last.keys()
    assert all(first[key] >= 0 and last[key] >= 0 for key in first)
    deltas = {key: last[key] - first[key] for key in COUNTERS}
    assert min(deltas.values()) >= 0, "Counter reset inside dispatch"
    assert deltas["psi.full"] <= deltas["psi.some"] + 1
    assert max(deltas["psi.some"], deltas["psi.full"]) <= elapsed_ms * 1000 + (d - c + b - a) / 1000
    assert first["memory.peak"] <= last["memory.peak"]
    assert all(x["heap.used"] <= x["heap.committed"] <= x["heap.max"] for x in (first, last))

    points = [(a, b, first)]
    coverage = []
    previous = None
    for tick in samples:
        lo, hi = bounds(tick)
        assert previous is None or previous <= lo, "Overlapping or unordered memory samples"
        previous = hi
        if b <= lo and hi <= c:
            values = tick["values"]
            assert all(type(v) is int and v >= 0 for v in values.values())
            coverage.append((hi - lo) / 1e6)
            points.append((lo, hi, values))
    points.append((c, d, last))
    assert coverage, "No complete coordinator sample within dispatch"

    hits, other, gaps = [], [], []
    excluded = []
    for (prev_start, _, prev), (_, sample_end, values) in zip(points, points[1:]):
        span_ms = (sample_end - prev_start) / 1e6
        gaps.append(span_ms)
        change = values["event.max"] - prev["event.max"]
        assert change >= 0, "Memory limit event counter reset"
        if span_ms > MAX_INTERVAL_MS:
            excluded.append({"spanMs": span_ms, "limitEvents": change})
            continue
        (hits if change else other).append(values)
    assert hits or other, "No interval short enough for memory composition"
    return {
        "boundaryStart": first,
        "boundaryEnd": last,
        "counterDeltas": deltas,
        "directReclaimedMiB": deltas["pgsteal_direct"] * size / MIB,
        "totalReclaimedMiB": deltas["pgsteal"] * size / MIB,
        "memorySomePercent": deltas["psi.some"] / (elapsed_ms * 10),
        "memoryFullPercent": deltas["psi.full"] / (elapsed_ms * 10),
        "timeline": {
            "interiorSamples": len(coverage),
            "maxReadMs": max(coverage),
            "maxGapMs": max(gaps),
            "excludedLongIntervals": excluded,
            "limitEventsInEligibleIntervals": deltas["event.max"] - sum(i["limitEvents"] for i in excluded),
            "intervalsWithLimitEvents": len(hits),
            "intervalsWithoutLimitEvents": len(other),
            "allObservedBytes": observed([row for _, _, row in points]),
            "atEndOfIntervalsWithLimitEventsBytes": observed(hits) if hits else {},
            "atEndOfIntervalsWithoutLimitEventsBytes": observed(other) if other else {},
        },
    }


def summarize(root, runtime):
    rows, api = [], defaultdict(list)
    common = None
    for i, mib in enumerate(ORDER, 1):
        directory = root / f"{i:02}"
        cfg, row, mixed = trial(directory, runtime, ROLES)
        (case,) = directory.glob("01-*")
        raw = read(next(case.rglob("result.json")))
        (trace,) = case.rglob("mock-memory-samples.json")
        assert "-Dcampaign.delivery.mockMemoryProfile=true" in cfg["flags"]
        assert "-Dcampaign.delivery.isolatedRoles=true" in cfg["flags"]
        assert int(cfg["sharedCpu"]["app"].pop("memoryMax")) == (1152 - mib) * MIB
        if common is None:
            common = cfg
        assert cfg == common, "Workload, artifacts, host or cgroup settings differ"

        topology = raw["roleCgroups"]
        validate_topology(
            topology,
            {k: s["pid"] for k, s in raw["workerBefore"].items()},
            raw["coordinatorPid"],
            read(case / "peer-exits.json"),
            mib,
        )
        memory = profile(raw["campaignCpuWindow"], read(trace), row["cpu"]["elapsedMs"])
        for group in row["cpu"]["groups"].values():
            assert group["counterDeltas"]["memory_oom"] == group["counterDeltas"]["memory_oom_kill"] == 0
        # The old CPU observer and the new memory detail read memory.events at different instants
        # within the same endpoint brackets. Preserve both counts when comparing repeat measurements.
        cpu = row["cpu"]
        verified = row["verified"]
        assert verified["junit"] == {"passed": 1, "failed": 0, "skipped": 0}
        assert verified["dbByCohort"]["measured"] == 10_000 and verified["dbByCohort"]["warm"] == 2400
        assert verified["lag"] == verified["nonAccepted"] == verified["unmatchedRecords"] == 0
        assert verified["campaignOffsets"]["dlq"] == verified["realtimeOffsets"]["dlq"] == 0
        assert verified["partitions"] == 19
        assert verified["matchedReceipts"] == sum(verified["dbByCohort"].values())
        assert verified["outboxEvents"] == verified["matchedEvents"]
        assert all(w["completed"] == 5000 for w in row["workers"].values())
        api[mib].extend(mixed)
        rows.append(
            {
                **{
                    k: row[k]
                    for k in (
                        "run",
                        "startedUtc",
                        "acceptanceMs",
                        "acceptedPerSecond",
                        "mixedRealtimeApi",
                        "workers",
                        "verified",
                    )
                },
                "mockMiB": mib,
                "roleMemoryLimitsMiB": {k: int(role["memoryMax"]) // MIB for k, role in topology.items()},
                "windowMs": cpu["elapsedMs"],
                "boundaryReadMs": cpu["readBracketsMs"],
                "originalLimitEventDelta": cpu["groups"]["mock"]["counterDeltas"]["memory_max"],
                "cpuSomePercent": {k: v["cpuSomePercent"] for k, v in cpu["groups"].items()},
                "meanHttpMs": {
                    k: row["http"][k]["meanMs"]
                    for k in (
                        "CLIENT_TOTAL",
                        "SERVER_SERVLET",
                        "SERVER_LOCK_WAIT",
                        "SERVER_CHECKPOINT",
                    )
                },
                "memory": memory,
                "checksums": {
                    **row["checksums"],
                    "memorySamples": hashlib.sha256(trace.read_bytes()).hexdigest(),
                },
            }
        )
    return {
        "conditions": common,
        "mockMemoryMiBOrder": list(ORDER),
        "memoryUnits": {
            "gauges": "bytes",
            "psi.some": "microseconds",
            "psi.full": "microseconds",
            "pgscanAndPgsteal": "pages",
            "memory.peak": "peak since cgroup creation, including warm-up",
            "composition": "end of a sampled interval with a limit-event increase, not the allocation instant",
        },
        "timing": {
            "periodicFixedDelayMs": 100,
            "maxCompositionIntervalMs": MAX_INTERVAL_MS,
            "tenThousandLimitMs": 12_000,
            "mixedP95LimitMs": 50,
        },
        "trials": rows,
        "byMockMiB": {
            str(mib): pool([r for r in rows if r["mockMiB"] == mib], samples) for mib, samples in api.items()
        },
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("runs", "runtime", "output"):
        parser.add_argument(name, type=Path)
    args = parser.parse_args()
    report = summarize(args.runs, args.runtime)
    args.output.write_text(json.dumps(report, indent=2, allow_nan=False) + "\n")
