"""Verify a reverse direct-HTTP pair and align file flushes and CPU/I/O pressure to receipt ranks."""
import argparse
from hashlib import sha256
import json
from pathlib import Path
import re

from .compare_direct_worker_mysql import compare_runs
from .compare_receipt_group_timing import read_groups
from .summarize_campaign_file_io import FILES, history_delta, linux_delta
from .summarize_direct_receipt_groups import TARGETS, summarize
from .summarize_worker_window import MS, epoch_ns


def linux_window(first, last, role, elapsed_ms):
    io = linux_delta(first, last, role, elapsed_ms)
    before, after = first[role], last[role]
    cpu = {k: after["cpuStallUs"][k] - before["cpuStallUs"][k] for k in ("some", "full")}
    assert 0 <= cpu["full"] <= cpu["some"] + 1
    counters = {k: after["cpuStat"][k] - before["cpuStat"][k]
                for k in ("usage_usec", "nr_throttled", "throttled_usec")}
    assert min(counters.values()) >= 0
    return dict(io=io, cpuStallUs=cpu, cpuSomePercent=cpu["some"] / (10 * elapsed_ms),
                cpuFullPercent=cpu["full"] / (10 * elapsed_ms), cpu=counters)


def flush_stats(count, total_ms):
    assert count >= 0 and total_ms >= 0
    return dict(count=count, totalMs=total_ms, meanMs=total_ms / count if count else None)


def period(windows):
    elapsed = sum(w["linuxIntervalMs"] for w in windows)
    stalls = {}
    for role in windows[0]["linux"]:
        rows = [w["linux"][role] for w in windows]
        stalls[role] = dict(
            ioSomePercent=sum(r["io"]["stallUs"]["some"] for r in rows) / (10 * elapsed),
            cpuSomePercent=sum(r["cpuStallUs"]["some"] for r in rows) / (10 * elapsed),
            cpuUsageCores=sum(r["cpu"]["usage_usec"] for r in rows) / (1000 * elapsed),
            cpuThrottledPeriods=sum(r["cpu"]["nr_throttled"] for r in rows))
    files = {}
    for name in windows[0]["fileSync"]:
        rows = [w["fileSync"][name] for w in windows]
        files[name] = flush_stats(sum(r["count"] for r in rows), sum(r["totalMs"] for r in rows))
    return dict(linuxIntervalMs=elapsed, linux=stalls, fileSync=files)


def resources(directory, run, mysql):
    raw = (directory / "file-io.json").read_bytes()
    obs = json.loads(raw)
    assert "measurementError" not in obs, obs.get("measurementError")
    assert run["launch"]["resourceWaits"] == dict(jfrRepository="/dev/shm", markEvery=2000,
                                                  linuxEvery=10000, mysqlFileHistory=mysql)
    all_rows = run["measurement"]["all"]
    records, live, _ = read_groups((directory / "receipt-groups.bin").read_bytes(), 5,
                                   dict(byGroupSize=all_rows["groupsBySize"], checkpointSyncs=all_rows["groups"],
                                        campaignAndMixedReceipts=TARGETS))
    assert not live and len(records) == TARGETS
    start = epoch_ns(run["startedUtc"])
    samples = obs["samples"]
    assert [s["accepted"] for s in samples] == list(range(0, TARGETS + 1, 2000))
    roles = ("mock", "mysql") if mysql else ("mock",)
    for row in samples:
        rank = row["accepted"]
        boundary = records[rank - 1].accepted if rank else start
        assert boundary == epoch_ns(row["cutoffUtc"])
        assert boundary <= epoch_ns(row["fromUtc"]) <= epoch_ns(row["linuxReadToUtc"]) <= epoch_ns(row["finishedUtc"])
        if rank % 10000 == 0:
            assert {r for r in ("mock", "mysql") if r in row} == set(roles)
        if mysql:
            assert epoch_ns(row["linuxReadToUtc"]) <= epoch_ns(row["toUtc"]) <= epoch_ns(row["finishedUtc"])
            assert set(row["beforeFileCounts"]) == set(row["afterFileCounts"]) == set(FILES)
        else:
            assert "beforeFileCounts" not in row and "history" not in row
    assert all(epoch_ns(a["finishedUtc"]) < epoch_ns(b["cutoffUtc"]) for a, b in zip(samples, samples[1:]))
    jfr = obs["fileForces"]
    assert epoch_ns(jfr["beginUtc"]) <= start and epoch_ns(jfr["endUtc"]) >= records[-1].accepted
    assert jfr["ledgerFiles"] == 1 and jfr["lostBytes"] == 0 and 0 < jfr["bytes"] < jfr["limitBytes"] // 2
    assert len(jfr["windows"]) == len(run["measurement"]["windows"])
    history = None
    if mysql:
        assert obs["historyCapacity"] == 65536
        history = [history_delta(a, b) for a, b in zip(samples, samples[1:])]
        assert all(row[key]["outsideReference"] == 0 for row in history for key in FILES)
    windows = []
    for i, force in enumerate(jfr["windows"]):
        first, last = samples[5 * i], samples[5 * (i + 1)]
        elapsed = (epoch_ns(last["fromUtc"]) - epoch_ns(first["fromUtc"])) / MS
        assert 0 < force["count"] and 0 <= force["maxNs"] <= force["totalNs"]
        files = dict(h2Ledger=flush_stats(force["count"], force["totalNs"] / MS))
        if mysql:
            for key in FILES:
                rows = [s[key] for s in history[5*i:5*(i+1)]]
                files[key.rsplit("/", 1)[-1]] = flush_stats(sum(s["syncs"] for s in rows),
                                                           sum(s["syncPicoseconds"] for s in rows) / 1e9)
        assert last["accepted"] == run["measurement"]["windows"][i]["through"]
        windows.append(dict(through=last["accepted"], linuxIntervalMs=elapsed,
                            linux={r: linux_window(first, last, r, elapsed) for r in roles}, fileSync=files))
    edges = samples[::5]
    return dict(fileIoSha256=sha256(raw).hexdigest(), jfr={k: v for k, v in jfr.items() if k != "windows"},
                maxLinuxReadEndLagMs=max((epoch_ns(s["linuxReadToUtc"]) - epoch_ns(s["cutoffUtc"])) / MS for s in edges),
                **(dict(mysqlFileHistory=dict(capacity=obs["historyCapacity"], intervals=len(history),
                        outsideReference=0, minPriorCursorRows=min(s["history"]["previousCursorRows"] for s in samples[1:]),
                        maxCursorEndLagMs=max((epoch_ns(s["toUtc"]) - epoch_ns(s["cutoffUtc"])) / MS for s in samples))) if mysql else {}),
                windows=windows, early=period(windows[:7]), late=period(windows[7:]), all=period(windows))


def interrupted(directory):
    launch = json.loads((directory / "launch.json").read_bytes())
    finish = json.loads((directory / "finish.json").read_bytes())
    assert finish["states"]["mock"]["ExitCode"] != 0
    errors = {}
    for role in ("0", "1"):
        log = (directory / (role + ".log")).read_text()
        codes = sorted(set(re.findall(r"Direct HTTP request failed: ([A-Z_]+)", log)))
        if codes:
            errors[role] = codes
    cutoff = directory / "partial-mock-acceptance.json"
    checkpoint = json.loads(cutoff.read_bytes()) if cutoff.exists() else None
    if checkpoint is not None:
        assert checkpoint["targets"] == TARGETS and 0 <= checkpoint["uniqueCampaignAccepted"] <= TARGETS
        if checkpoint["uniqueCampaignAccepted"]:
            assert epoch_ns(checkpoint["lastAcceptedAtUtc"]) <= epoch_ns(checkpoint["cutoffUtc"])
    live = directory / "observed-progress.json"
    progress = json.loads(live.read_bytes()) if live.exists() else None
    lower_bound = None
    if progress:
        assert progress["warm"] == launch["warm"] and len(progress["publishedByLaneIncludingWarm"]) == 4
        lower_bound = sum(progress["publishedByLaneIncludingWarm"]) - progress["warm"]
        assert 0 <= lower_bound <= TARGETS
    return dict(attempt=directory.name, startedUtc=launch["startedUtc"], finishedUtc=finish["finishedUtc"],
                mockState=finish["states"]["mock"], errorsByClient=errors, finalReconciliation=False,
                observedCampaignRepliesLowerBound=lower_bound, cutoff=checkpoint)


def analyze(root, forward_path):
    forward = json.loads(forward_path.read_bytes())
    control_path = forward_path.with_name(forward["control"])
    assert sha256(control_path.read_bytes()).hexdigest() == forward["controlSha256"]
    control = json.loads(control_path.read_bytes())
    full = control_path.with_name(control["fullReference"])
    assert sha256(full.read_bytes()).hexdigest() == control["fullReferenceSha256"]
    db_dir, solo_dir = root / "01-with-mysql", root / "02-direct"
    loaded = summarize(db_dir, full, mysql_load=True)
    solo = summarize(solo_dir, full)
    assert epoch_ns(loaded["finish"]["finishedUtc"]) <= epoch_ns(solo["launch"]["startedUtc"])
    pair = compare_runs(db_dir, solo, loaded, full)
    for r in [solo, loaded]:
        assert r["launch"]["runtime"] == control["launch"]["runtime"] and r["limits"] == control["limits"]
    for name, checksum in solo["launch"]["sources"].items():
        assert loaded["launch"]["sources"][name] == checksum
    assert loaded["launch"]["workerMysql"] == forward["measured"]["launch"]["workerMysql"]
    keep = ("launch", "finish", "startedUtc", "limits", "acceptanceMs", "directPerSecond", "afterMeasurement",
            "syncCounters", "receiptTraceSha256", "rawReportSha256", "httpAudit", "reopenedStore")
    runs = {}
    for key, directory, result, mysql in (("withMysql", db_dir, loaded, True), ("directOnly", solo_dir, solo, False)):
        runs[key] = {k: result[k] for k in keep} | dict(resources=resources(directory, result, mysql))
    comparison = {k: pair[k] for k in ("windows", "early", "late", "all", "db")}
    for phase in ("early", "late", "all"):
        comparison[phase]["previousPairMs"] = forward[phase]["intervalMs"]
    for row, old in zip(comparison["windows"], forward["windows"], strict=True):
        assert row["through"] == old["through"]
        row["previousPairMs"] = old["intervalMs"]
    attempts = [interrupted(d) for d in sorted((root / "attempts").glob("*")) if d.is_dir()]
    result = dict(previousPair=forward_path.name, previousPairSha256=sha256(forward_path.read_bytes()).hexdigest(),
                  order=["withMysql", "directOnly"], interruptedAttempts=attempts, runs=runs, comparison=comparison)
    rehearsal = root / "checkpoint-rehearsal.json"
    if rehearsal.exists():
        raw = rehearsal.read_bytes()
        checkpoint = json.loads(raw)
        assert checkpoint["targets"] == TARGETS and checkpoint["uniqueCampaignAccepted"] == 4
        assert epoch_ns(checkpoint["lastAcceptedAtUtc"]) <= epoch_ns(checkpoint["cutoffUtc"])
        result["separateTimeoutRehearsal"] = dict(checkpoint=checkpoint, sha256=sha256(raw).hexdigest())
    return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("root", "forward", "output"):
        parser.add_argument(name, type=Path)
    args = parser.parse_args()
    args.output.write_text(json.dumps(analyze(args.root, args.forward), indent=2, allow_nan=False) + "\n")
