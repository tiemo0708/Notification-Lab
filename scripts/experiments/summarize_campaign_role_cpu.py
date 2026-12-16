"""Verify the shared / isolated / isolated / shared 10k campaign comparison."""

import argparse
from collections import defaultdict
import json
from math import ceil
from pathlib import Path

from .summarize_campaign_http_cpu import duration_stats, trial
from .summarize_campaign_processes import read
from .summarize_worker_window import read_monotonic_trace

ROLES = ("app", "mysql", "mock", "campaign-a", "campaign-b")
LAYOUTS = ("shared", "isolated", "isolated", "shared")
FLAG = "-Dcampaign.delivery.isolatedRoles=true"
MIB = 1024**2
MEMORY = {"app": 896, "mock": 256, "campaign-a": 448, "campaign-b": 448, "mysql": 2048}


def validate_topology(settings, worker_pids, coordinator_pid, exits, mock_mib=256, *, coordinator_mib=None,
                      mysql_cpus="0-3"):
    if coordinator_mib is None:
        coordinator_mib = MEMORY["app"] + MEMORY["mock"] - mock_mib
    allocation = {**MEMORY, "mock": mock_mib, "app": coordinator_mib}
    assert set(settings) == set(ROLES)
    assert len({s["inode"] for s in settings.values()}) == len(ROLES), "Roles overlap"
    pids = {role: s["pid"] for role, s in settings.items() if role != "mysql"}
    assert all(pid > 0 for pid in pids.values()) and len(set(pids.values())) == len(pids)
    assert pids["app"] == coordinator_pid
    assert {k: pids[k] for k in ("campaign-a", "campaign-b")} == worker_pids
    for role, row in settings.items():
        assert row["cpus"] == (mysql_cpus if role == "mysql" else "0-3")
        assert int(row["memoryMax"]) == allocation[role] * MIB
        assert row["quota"] == ("200000 100000" if role == "mysql" else "max 100000")
    assert len({r["weight"] for r in settings.values()}) == 1
    assert set(exits) == {"mock", "campaign-a", "campaign-b"}
    assert all(e == {"Status": "exited", "ExitCode": 0, "OOMKilled": False} for e in exits.values())


def pool(trials, api):
    count = sum(t["verified"]["dbByCohort"]["measured"] for t in trials)
    return {
        "measured": count,
        "acceptedPerSecond": count * 1000 / sum(t["acceptanceMs"]["last"] for t in trials),
        "mixedCount": len(api),
        "mixedP95Ms": sorted(api)[ceil(len(api) * 0.95) - 1],
        "matchedReceipts": sum(t["verified"]["matchedReceipts"] for t in trials),
        "attempts": sum(t["verified"]["attempts"] for t in trials),
        "runsMeetingBoth": [
            t["run"]
            for t in trials
            if t["acceptanceMs"]["last"] <= 12_000 and t["mixedRealtimeApi"]["p95"] <= 50
        ],
    }


def summarize(root, runtime, memory_rechecks=False):
    trials, timings = [], defaultdict(list)
    common = None
    order = LAYOUTS + (("isolated-384", "isolated-384") if memory_rechecks else ())
    for index, layout in enumerate(order, start=1):
        directory = root / f"{index:02}"
        split = layout != "shared"
        mock_mib = 384 if layout == "isolated-384" else 256
        config, row, mixed = trial(directory, runtime, ROLES if split else ("app", "mysql"))
        assert (FLAG in config["flags"]) == split
        config["flags"] = [v for v in config["flags"] if v != FLAG]
        # The four JVM roles share a total 2 GiB in either placement.
        memory = int(config["sharedCpu"]["app"].pop("memoryMax"))
        assert memory == (MEMORY["app"] + MEMORY["mock"] - mock_mib if split else 2048) * MIB
        row["appContainerMemoryBytes"] = memory
        if common is None:
            common = config
        assert common == config, "Images, artifacts, resources or workload changed"
        (case,) = directory.glob("01-*")
        raw = read(next(case.rglob("result.json")))
        for worker, work in row["workers"].items():
            (path,) = case.rglob(f"window-{worker}.bin")
            spans, _, header = read_monotonic_trace(path)
            assert header["sha256"] == row["checksums"]["workerTraces"][worker]
            calls = [s.end - s.start for s in spans if (s.phase, s.part) == ("HTTP", "CALL")]
            assert len(calls) == work["providerCalls"]
            work["httpRoundTrip"] = duration_stats(calls)
        if split:
            topology = raw["roleCgroups"]
            exits = read(case / "peer-exits.json")
            validate_topology(
                topology,
                {k: s["pid"] for k, s in raw["workerBefore"].items()},
                raw["coordinatorPid"],
                exits,
                mock_mib,
            )
            row["roleCgroups"] = topology
            row["roleExits"] = exits
        else:
            assert "roleCgroups" not in raw and not (case / "peer-exits.json").exists()
        for name, group in row["cpu"]["groups"].items():
            counters = group["counterDeltas"]
            assert counters["memory_oom_kill"] == 0 and counters["memory_oom"] == 0, name
        assert row["verified"]["junit"] == {"passed": 1, "failed": 0, "skipped": 0}
        assert row["verified"]["lag"] == row["verified"]["nonAccepted"] == 0
        assert row["verified"]["partitions"] == 19
        for lane in ("campaignOffsets", "realtimeOffsets"):
            assert row["verified"][lane]["dlq"] == 0
        row["layout"] = layout
        timings[layout].extend(mixed)
        trials.append(row)
    sums = {
        layout: pool([t for t in trials if t["layout"] == layout], reads)
        for layout, reads in timings.items()
    }
    main = list(dict.fromkeys(LAYOUTS))
    result = {
        "conditions": common,
        "comparisonOrder": LAYOUTS,
        "tenThousandLimitMs": 12_000,
        "mixedP95LimitMs": 50,
        "trials": trials[: len(LAYOUTS)],
        "byLayout": {layout: sums[layout] for layout in main},
        "pooled": pool(trials[: len(LAYOUTS)], [v for layout in main for v in timings[layout]]),
    }
    if memory_rechecks:
        result["memoryRecheck"] = {"trials": trials[len(LAYOUTS) :], "pooled": sums["isolated-384"]}
    return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("runs", "runtime", "output"):
        parser.add_argument(name, type=Path)
    parser.add_argument(
        "--memory-rechecks", action="store_true", help="Verify two subsequent 384 MiB Mock trials"
    )
    args = parser.parse_args()
    report = summarize(args.runs, args.runtime, args.memory_rechecks)
    args.output.write_text(json.dumps(report, indent=2, allow_nan=False) + "\n")
