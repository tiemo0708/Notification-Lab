"""Pair full-path campaigns by run order and align H2, JDBC and Linux I/O at receipt boundaries."""
import argparse
from hashlib import sha256
import json
from math import isclose
from pathlib import Path

from .compare_campaign_receipt_storage import read_run
from .compare_receipt_group_timing import phase_cost, read_groups
from .summarize_campaign_file_io import observe, period
from .summarize_campaign_processes import binary_manifest, read
from .summarize_worker_window import MS, epoch_ns


def seconds_between(a, b):
    return (epoch_ns(b) - epoch_ns(a)) / 1_000_000_000


def validate_schedule(sessions):
    assert sessions["restSeconds"] == 120
    rounds = sessions["rounds"]
    positions = [(pair, pos) for pair in (1, 2) for pos in ("first", "repeat")]
    assert [(r["pair"], r["position"]) for r in rounds] == positions
    assert all(r["directory"] == f"pair-{p}-{pos}" and r["exitCode"] == 0
               for r, (p, pos) in zip(rounds, positions))
    conditions = sessions["conditioning"]
    assert [c["pair"] for c in conditions] == [1, 2]
    assert len({c[edge]["btime"] for c in conditions for edge in ("before", "after")}) == 1
    for i, c in enumerate(conditions):
        first, repeat = rounds[i * 2:i * 2 + 2]
        assert c["elapsedSeconds"] >= sessions["restSeconds"]
        assert abs(seconds_between(c["startedUtc"], c["finishedUtc"]) - c["elapsedSeconds"]) < 1
        assert seconds_between(c["finishedUtc"], first["startedUtc"]) >= 0
        assert seconds_between(first["finishedUtc"], repeat["startedUtc"]) >= 0
    assert seconds_between(rounds[1]["finishedUtc"], conditions[1]["startedUtc"]) >= 0


def combine(worker_windows, io_windows):
    work = phase_cost(worker_windows)
    io = period(io_windows)
    assert isclose(work["elapsedMs"], io["elapsedMs"], abs_tol=1e-5, rel_tol=0)
    return {**work, "h2FileForce": io["syncs"]["h2Ledger"], "linuxIoSomePercent": io["linuxSomePercent"],
            "mysqlFileSync": {k: v for k, v in io["syncs"].items() if k != "h2Ledger"}}


def window_costs(worker, io):
    assert worker["through"] == io["acceptedThrough"] and isclose(worker["elapsedMs"], io["durationMs"], abs_tol=1e-6)
    return dict(h2Ms=io["h2FileForce"]["meanMs"], claimMs=worker["jdbcCommit"]["ADMITTED"]["meanMs"],
                resultMs=worker["jdbcCommit"]["RESULT"]["meanMs"], mockIoPct=io["linux"]["mock"]["somePercent"],
                mysqlIoPct=io["linux"]["mysql"]["somePercent"])


def phase_means(phase):
    return dict(h2Ms=phase["h2FileForce"]["meanMs"], claimMs=phase["claimMsPerCommit"],
                resultMs=phase["resultMsPerCommit"], mockIoPct=phase["linuxIoSomePercent"]["mock"],
                mysqlIoPct=phase["linuxIoSomePercent"]["mysql"])


def analyze_run(directory, runtime):
    settings, row, _, db_id = read_run(directory, runtime, "volume")
    assert row["status"] == "completed" and row["exitCode"] == 0
    case, = directory.glob("01-*")
    receipts, _, _ = read_groups((case / "receipt-groups.bin").read_bytes(), 5, row["receiptSync"])
    start = epoch_ns(row["scheduledUtc"])
    marks = [start, *(r.accepted for r in receipts[1999::2000])]
    observation = observe(case / "file-io.json", marks)
    windows = observation.pop("windows")
    observation["workerTraceSha256"] = {
        role: sha256((case / f"window-{role}.bin").read_bytes()).hexdigest()
        for role in ("campaign-a", "campaign-b")
    }
    worker = row["windows"]
    early, late = combine(worker[:7], windows[:7]), combine(worker[7:], windows[7:])
    early_means = phase_means(early)
    above = []
    for w, io in zip(worker, windows, strict=True):
        costs = window_costs(w, io)
        if w["through"] > 70000 and all(costs[k] > v for k, v in early_means.items()):
            above.append(w["through"])
        w.update(h2FileForce=io["h2FileForce"], mysqlFileWaits=io["mysqlFileWaits"], linuxIo=io["linux"],
                 linuxIntervalMs=io["linuxIntervalMs"], maxEndBoundaryLagMs=io["maxEndBoundaryLagMs"])
    assert isclose((marks[-1] - start) / MS, row["acceptanceMs"]["last"], abs_tol=1e-6)
    row.update(first70000=early, last30000=late, lateWindowsAboveEarlyOnAllFive=above, ioEvidence=observation)
    # Job-level latency and receipt matching have already been checked against the primary evidence by read_run.
    for redundant in ("tail", "requestTrace"):
        row.pop(redundant)
    return settings, row, db_id


def compare(root, runtime, prior):
    if not __debug__:
        raise RuntimeError("Enable assertions for evidence verification")
    raw_session = root / "sessions.json"
    sessions = read(raw_session)
    validate_schedule(sessions)
    previous = read(prior)
    manifest = binary_manifest(runtime)
    assert manifest == previous["runtime"]
    runs, db_ids = [], set()
    conditions = None
    for slot in sessions["rounds"]:
        current, row, db_id = analyze_run(root / slot["directory"], runtime)
        if conditions is None:
            conditions = current
            comparable = current.copy()
            for key in ("flags", "peerFlags"):
                flag = "-Dcampaign.delivery.fileIo=true"
                assert current[key].count(flag) == 1
                comparable[key] = [f for f in current[key] if f != flag]
            assert comparable == previous["conditions"]
        assert conditions == current and db_id not in db_ids
        assert seconds_between(slot["startedUtc"], row["startedUtc"]) >= 0
        assert seconds_between(row["finishedUtc"], slot["finishedUtc"]) >= 0
        if runs:
            assert seconds_between(runs[-1]["finishedUtc"], row["startedUtc"]) >= 0
            for component in ("h2", "mysql", "engineDriver"):
                assert row["storage"][component] == runs[0]["storage"][component]
        runs.append(row)
        db_ids.add(db_id)
    pairs = []
    for i in (0, 2):
        first, repeat = runs[i:i + 2]
        first_cost, repeat_cost = (phase_means(r["last30000"]) for r in (first, repeat))
        a, b = sessions["rounds"][i:i + 2]
        pairs.append(dict(pair=a["pair"], gapAfterCleanupSeconds=seconds_between(a["finishedUtc"], b["startedUtc"]),
                          repeatMinusFirstLastMs=repeat["acceptanceMs"]["last"] - first["acceptanceMs"]["last"],
                          repeatMinusFirstTailMs=repeat["last30000"]["elapsedMs"] - first["last30000"]["elapsedMs"],
                          repeatMinusFirstTailCosts={k: repeat_cost[k] - v for k, v in first_cost.items()}))
    return dict(targetsPerRun=100_000, thresholds=previous["thresholds"], conditions=conditions, runtime=manifest,
                prior=prior.name, priorSha256=sha256(prior.read_bytes()).hexdigest(),
                sessionSha256=sha256(raw_session.read_bytes()).hexdigest(), sessions=sessions, runs=runs, pairs=pairs)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for arg in ("root", "runtime", "prior", "output"):
        parser.add_argument(arg, type=Path)
    args = parser.parse_args()
    args.output.write_text(json.dumps(compare(args.root, args.runtime, args.prior), indent=2, allow_nan=False) + "\n")
