"""Reanalyze saved first/repeat campaign runs using their archived API and I/O samples."""

import argparse
from bisect import bisect_left
from hashlib import sha256
import json
from math import isclose
from pathlib import Path

from .summarize_campaign_processes import p95
from .summarize_worker_window import MS, epoch_ns


def checked_json(path, digest):
    raw = path.read_bytes()
    assert sha256(raw).hexdigest() == digest, path.name
    return json.loads(raw)


def api_summary(rows, budget):
    times = [r["clientMillis"] for r in rows]
    return dict(count=len(rows), p95Ms=p95(times) if times else None,
                overBudget=sum(t > budget for t in times))


def api_phases(rows, ends, drain_start):
    # Window membership uses servlet entry. The latency reported for the request is client-side.
    windows = [[] for _ in ends]
    outside = []
    for row in rows:
        at = round((row["startAfterMillis"] - drain_start) * MS)
        index = bisect_left(ends, at)
        if at < 0 or index == len(ends):
            outside.append(row)
        else:
            windows[index].append(row)
    return windows, outside


def phase(row, name, windows, edges, requests, budget, device):
    part = row[name]
    n = len(windows)
    assert part["targets"] == n * 10_000
    early, late = edges
    elapsed = (epoch_ns(late["cutoffUtc"]) - epoch_ns(early["cutoffUtc"])) / MS
    assert isclose(elapsed, part["elapsedMs"], abs_tol=1e-6, rel_tol=0)
    writes = {}
    for role in ("mock", "mysql"):
        recorded = sum(w["linuxIo"][role]["devices"][device]["wbytes"] for w in windows)
        assert recorded == late[role]["devices"][device]["wbytes"] - early[role]["devices"][device]["wbytes"]
        writes[role] = recorded / (n * 2**20)
    syncs = {"h2Ledger": part["h2FileForce"], **part["mysqlFileSync"]}
    slow = [r for r in requests if r["clientMillis"] > budget]
    assert all(r["parts"]["COMMIT"]["count"] == 1 and r["parts"]["EXECUTE"]["count"] == 4
               for r in requests)
    majority_commit = sum(r["parts"]["COMMIT"]["millis"] > r["clientMillis"] / 2 for r in slow)
    majority_sql = sum(r["parts"]["EXECUTE"]["millis"] > r["clientMillis"] / 2 for r in slow)
    commit_times = [r["parts"]["COMMIT"]["millis"] for r in requests]
    return dict(
        durationMs=elapsed, writtenMiBPer10000=writes,
        syncs={key: dict(callsPer10000=s["count"] / n, meanMs=s["meanMs"], sumMsPer10000=s["totalMs"] / n)
               for key, s in syncs.items()},
        workerCommits={k: dict(callsPer10000=part[k + "CommitCount"] / n, meanMs=part[k + "MsPerCommit"])
                       for k in ("claim", "result")},
        realtime={**api_summary(requests, budget), "startsPerSecond": len(requests) * 1000 / elapsed,
                  "jdbcCommitP95Ms": p95(commit_times) if commit_times else None,
                  "overBudgetWithMajorityJdbcCommit": majority_commit,
                  "overBudgetWithMajoritySqlExecution": majority_sql},
    )


def mysql_sync_change(first, last):
    # Symmetric decomposition of count * mean duration. Each term is in thread-ms per 10k accepted.
    counts = times = 0
    by_file = {}
    for key in ("innodb_log_file", "binlog", "innodb_data_file"):
        a, b = first["syncs"][key], last["syncs"][key]
        counts += (b["callsPer10000"] - a["callsPer10000"]) * (a["meanMs"] + b["meanMs"]) / 2
        times += (b["meanMs"] - a["meanMs"]) * (a["callsPer10000"] + b["callsPer10000"]) / 2
        by_file[key] = b["sumMsPer10000"] - a["sumMsPer10000"]
    delta = sum(by_file.values())
    assert isclose(delta, counts + times, rel_tol=1e-9, abs_tol=1e-6)
    return dict(byFileMsPer10000=by_file, totalMsPer10000=delta,
                countEffectMsPer10000=counts, durationEffectMsPer10000=times)


def analyze(root, source):
    if not __debug__:
        raise RuntimeError("Verification requires Python assertions")
    data = source.read_bytes()
    previous = json.loads(data)
    rows = []
    budget = previous["thresholds"]["mixedRealtimeP95Ms"]
    for row in previous["runs"]:
        case, = (root / row["run"]).glob("01-*")
        report, = (case / "reports").rglob("result.json")
        raw = checked_json(report, row["rawReportSha256"])
        io = checked_json(case / "file-io.json", row["ioEvidence"]["rawObservationSha256"])
        assert row["status"] == "completed" and raw["result"] == "PASS"
        assert row["missingCampaignAcceptances"] == row["extraStoredAcceptances"] == row["endLag"] == row["dlq"] == 0
        assert row["campaignAccepted"] == previous["targetsPerRun"] == 100_000
        assert row["retryReconciliation"]["extraAttempts"] == 0
        assert row["storage"]["h2"]["device"] == row["storage"]["mysql"]["device"]
        api = raw["apiRequestTiming"]
        mixed = [r for r in api["rows"] if r["window"] == "MIXED"]
        assert not api["pending"] and api["completed"] == len(api["rows"])
        assert len(mixed) == row["mixedRealtimeApi"]["count"]
        full = api_summary(mixed, budget)
        assert isclose(full["p95Ms"], row["mixedRealtimeApi"]["p95"], abs_tol=1e-6, rel_tol=0)
        boundaries = io["samples"][::5]
        assert [m["accepted"] for m in boundaries] == list(range(0, 100_001, 10_000))
        start = epoch_ns(raw["scheduledAtUtc"])
        ends = [epoch_ns(m["cutoffUtc"]) - start for m in boundaries[1:]]
        assert epoch_ns(boundaries[0]["cutoffUtc"]) == start
        assert isclose(ends[-1] / MS, row["acceptanceMs"]["last"], abs_tol=1e-6, rel_tol=0)
        windows, outside = api_phases(mixed, ends, api["drainStartAfterMillis"])
        assert sum(map(len, windows)) + len(outside) == len(mixed)
        devices = [{d for w in row["windows"] for d, counts in w["linuxIo"][role]["devices"].items()
                    if counts["wbytes"] > 0} for role in ("mock", "mysql")]
        assert devices[0] == devices[1] and len(devices[0]) == 1
        device, = devices[0]
        phases = {}
        for name, low, high in (("first70000", 0, 7), ("last30000", 7, 10)):
            requests = [r for chunk in windows[low:high] for r in chunk]
            phases[name] = phase(row, name, row["windows"][low:high], (boundaries[low], boundaries[high]),
                                 requests, budget, device)
        early, late = phases["first70000"], phases["last30000"]
        cpu = raw["campaignCpuWindow"]
        throttled = cpu["end"]["groups"]["mysql"]["nr_throttled"] - cpu["start"]["groups"]["mysql"]["nr_throttled"]
        rows.append(dict(
            run=row["run"], acceptanceLastMs=row["acceptanceMs"]["last"], matchedReceipts=row["matchedReceipts"],
            mountDevice=row["storage"]["mysql"]["device"], writeAccountingDevice=device,
            mysqlAverageCores=row["roleUtilization"]["mysql"]["averageCores"],
            mysqlThrottledPeriods=throttled,
            fullMixedApi=full, outsideAcceptanceWindow=api_summary(outside, budget),
            apiBy10000=[dict(through=m["accepted"], **api_summary(chunk, budget))
                        for m, chunk in zip(boundaries[1:], windows, strict=True)],
            **phases, mysqlSyncChange=mysql_sync_change(early, late),
            lastMsAtOwnEarlyPace=early["durationMs"] * 10 / 7,
        ))
    return dict(sourceFile=source.name, sourceSha256=sha256(data).hexdigest(), thresholds=previous["thresholds"],
                newLoadRuns=0, runs=rows)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for arg in ("root", "source", "output"):
        parser.add_argument(arg, type=Path)
    args = parser.parse_args()
    args.output.write_text(json.dumps(analyze(args.root, args.source), indent=2, allow_nan=False) + "\n")
