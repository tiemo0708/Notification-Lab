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
PROFILE_ORDER = (False, True, True, False)
PROFILE_FLAG = "-Dcampaign.delivery.mockMemoryProfile=true"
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
    assert first.keys() >= set(COMPOSITION), "Incomplete Mock memory boundary"
    assert all(first[key] >= 0 and last[key] >= 0 for key in first)
    deltas = {key: last[key] - first[key] for key in COUNTERS}
    assert min(deltas.values()) >= 0, "Counter reset inside dispatch"
    assert deltas["psi.full"] <= deltas["psi.some"] + 1
    assert max(deltas["psi.some"], deltas["psi.full"]) <= elapsed_ms * 1000 + (d - c + b - a) / 1000
    assert first["memory.peak"] <= last["memory.peak"]
    assert all(x["heap.used"] <= x["heap.committed"] <= x["heap.max"] for x in (first, last))
    result = {
        "boundaryStart": first,
        "boundaryEnd": last,
        "counterDeltas": deltas,
        "directReclaimedMiB": deltas["pgsteal_direct"] * size / MIB,
        "totalReclaimedMiB": deltas["pgsteal"] * size / MIB,
        "memorySomePercent": deltas["psi.some"] / (elapsed_ms * 10),
        "memoryFullPercent": deltas["psi.full"] / (elapsed_ms * 10),
    }
    if samples is None:
        return result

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
    result["timeline"] = {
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
    }
    return result


def profile_evidence(case, window, elapsed_ms, flags, enabled, *, require_boundaries=False):
    property_name = PROFILE_FLAG.split("=")[0]
    settings = [flag for flag in flags if flag.split("=")[0] == property_name]
    assert settings == ([PROFILE_FLAG] if enabled else []), "Unexpected Mock memory flag"
    traces = list(case.rglob("mock-memory-samples.json"))
    assert len(traces) == int(enabled), "Unexpected number of Mock memory traces"
    for side in ("start", "end"):
        assert ("mockMemory" in window[side]) == (
            enabled or require_boundaries
        ), "Mock memory boundary and flag differ"
    if not enabled:
        return (profile(window, None, elapsed_ms) if require_boundaries else None), {}
    payload = traces[0].read_bytes()
    samples = json.loads(payload)
    assert isinstance(samples, list) and samples, "Missing periodic memory samples"
    return profile(window, samples, elapsed_ms), {"memorySamples": hashlib.sha256(payload).hexdigest()}


def profile_pairs(rows, switch="memoryProfileEnabled"):
    assert tuple(row[switch] for row in rows) == PROFILE_ORDER
    pairs = []
    for off, on in ((rows[0], rows[1]), (rows[3], rows[2])):
        off_last, on_last = (row["acceptanceMs"]["last"] for row in (off, on))
        pairs.append(
            {
                "offRun": off["run"],
                "onRun": on["run"],
                "lastOnMinusOffMs": on_last - off_last,
                "lastChangePercent": 100 * (on_last - off_last) / off_last,
                "acceptanceP95OnMinusOffMs": on["acceptanceMs"]["p95"] - off["acceptanceMs"]["p95"],
                "apiP95OnMinusOffMs": on["mixedRealtimeApi"]["p95"] - off["mixedRealtimeApi"]["p95"],
            }
        )
    return pairs


def check_peer_flags(peers, coordinator):
    name = PROFILE_FLAG.split("=")[0]
    assert [flag for flag in peers if flag.split("=")[0] == name] == [
        PROFILE_FLAG
    ], "Mock boundary flag differs"
    forwarded = [f for f in coordinator if f.startswith(("-Dcampaign.delivery.", "-Dapp.worker."))]
    assert [f for f in peers if f != PROFILE_FLAG] == [
        f for f in forwarded if f != PROFILE_FLAG
    ], "Peer workload differs"


def summarize(root, runtime, *, compare_profile=False, compare_periodic=False):
    if compare_profile and compare_periodic:
        raise ValueError("Select one memory comparison")
    fixed_memory = compare_profile or compare_periodic
    switch = "periodicSamplingEnabled" if compare_periodic else "memoryProfileEnabled"
    rows, runs_by_setting, api_by_setting = [], defaultdict(list), defaultdict(list)
    common = None
    settings = (
        [(384, enabled) for enabled in PROFILE_ORDER] if fixed_memory else [(mib, True) for mib in ORDER]
    )
    for i, (mib, enabled) in enumerate(settings, 1):
        directory = root / f"{i:02}"
        cfg, row, mixed = trial(directory, runtime, ROLES)
        (case,) = directory.glob("01-*")
        raw = read(next(case.rglob("result.json")))
        memory, extra_checksums = profile_evidence(
            case,
            raw["campaignCpuWindow"],
            row["cpu"]["elapsedMs"],
            cfg["flags"],
            enabled,
            require_boundaries=compare_periodic,
        )
        assert "-Dcampaign.delivery.isolatedRoles=true" in cfg["flags"]
        assert int(cfg["sharedCpu"]["app"]["memoryMax"]) == (1152 - mib) * MIB
        topology = raw["roleCgroups"]
        if compare_periodic:
            cfg["peerExperimentFlags"] = read(case / "launch.json")["peerExperimentFlags"]
            check_peer_flags(cfg["peerExperimentFlags"], cfg["flags"])
        if fixed_memory:
            cfg["flags"] = [flag for flag in cfg["flags"] if flag != PROFILE_FLAG]
            cfg["roleResources"] = {
                name: {k: group[k] for k in ("cpus", "quota", "weight", "memoryMax")}
                for name, group in topology.items()
            }
            setting = "on" if enabled else "off"
        else:
            del cfg["sharedCpu"]["app"]["memoryMax"]
            setting = str(mib)
        if common is None:
            common = cfg
        assert cfg == common, "Workload, artifacts, host or cgroup settings differ"

        validate_topology(
            topology,
            {k: s["pid"] for k, s in raw["workerBefore"].items()},
            raw["coordinatorPid"],
            read(case / "peer-exits.json"),
            mib,
        )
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
        observed_run = {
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
            "checksums": {**row["checksums"], **extra_checksums},
        }
        if fixed_memory:
            observed_run[switch] = enabled
        if compare_periodic:
            coordinator = cpu["groups"]["app"]["counterDeltas"]
            observed_run["coordinatorCpuMs"] = {
                k: coordinator[k + "_usec"] / 1000 for k in ("user", "system")
            }
        rows.append(observed_run)
        runs_by_setting[setting].append(observed_run)
        api_by_setting[setting].extend(mixed)
    pooled = {setting: pool(group, api_by_setting[setting]) for setting, group in runs_by_setting.items()}
    result = {
        "conditions": common,
        "mockMemoryMiBOrder": [mib for mib, _ in settings],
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
    }
    if fixed_memory:
        result["byPeriodicSampling" if compare_periodic else "byMemoryProfile"] = pooled
        result["adjacentPairs"] = profile_pairs(rows, switch)
    else:
        result["byMockMiB"] = pooled
    return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("runs", "runtime", "output"):
        parser.add_argument(name, type=Path)
    comparison = parser.add_mutually_exclusive_group()
    comparison.add_argument(
        "--compare-profile",
        action="store_true",
        help="Compare off/on/on/off at 384 MiB with identical benchmark artifacts",
    )
    comparison.add_argument(
        "--compare-periodic",
        action="store_true",
        help="Compare the 100 ms sampler off/on/on/off with both Mock boundaries enabled at 384 MiB",
    )
    args = parser.parse_args()
    report = summarize(
        args.runs, args.runtime, compare_profile=args.compare_profile, compare_periodic=args.compare_periodic
    )
    args.output.write_text(json.dumps(report, indent=2, allow_nan=False) + "\n")
