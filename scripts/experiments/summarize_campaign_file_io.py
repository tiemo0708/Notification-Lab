"""Verify file flushes and Linux I/O stalls against the same unique campaign acceptance windows."""

import argparse
from collections import Counter
from hashlib import sha256
import json
from pathlib import Path

from .summarize_campaign_processes import read
from .summarize_campaign_segments import MS, receipt_windows, summarize as verify_segments
from .summarize_worker_window import epoch_ns

FILES = ("wait/io/file/innodb/innodb_data_file", "wait/io/file/innodb/innodb_log_file", "wait/io/file/sql/binlog")
ROLES = ("mock", "mysql")


def history_delta(previous, current):
    """Cross-check the captured ring interval with cumulative counts bracketing each cursor read."""
    evidence = current["history"]
    assert current["cursor"] >= previous["cursor"] > 0 and evidence["previousCursorRows"] > 0
    assert set(evidence["files"]) <= set(FILES)
    result = {}
    for key in FILES:
        row = evidence["files"].get(key, {"events": 0, "syncs": 0, "syncPicoseconds": 0})
        low = max(0, current["beforeFileCounts"][key] - previous["afterFileCounts"][key])
        high = current["afterFileCounts"][key] - previous["beforeFileCounts"][key]
        count = row["events"]
        assert high >= low and 0 <= row["syncs"] <= count and row["syncPicoseconds"] >= 0
        result[key] = {**row, "referenceMin": low, "referenceMax": high,
                       "outsideReference": max(0, low - count, count - high)}
    return result


def linux_delta(previous, current, role, elapsed_ms):
    initial, final = previous[role], current[role]
    stalls = {k: final["stallUs"][k] - initial["stallUs"][k] for k in ("some", "full")}
    assert 0 <= stalls["full"] <= stalls["some"] + 1
    # Keep device identities separate: stacked devices can account for the same I/O.
    devices = {}
    assert set(initial["devices"]) <= set(final["devices"])
    for device, counters in final["devices"].items():
        prior = initial["devices"].get(device, {})
        assert set(prior) <= set(counters)
        deltas = {k: v - prior.get(k, 0) for k, v in counters.items()}
        assert min(deltas.values()) >= 0
        devices[device] = deltas
    return {"stallUs": stalls, "somePercent": stalls["some"] / (10 * elapsed_ms),
            "fullPercent": stalls["full"] / (10 * elapsed_ms), "devices": devices}


def period(windows):
    elapsed = sum(w["durationMs"] for w in windows)
    linux_ms = sum(w["linuxIntervalMs"] for w in windows)
    count = len(windows) * 10_000
    syncs = {}
    for name in ("h2Ledger", "innodb_log_file", "binlog", "innodb_data_file"):
        if name == "h2Ledger":
            samples = [(w["h2FileForce"]["count"], w["h2FileForce"]["totalMs"]) for w in windows]
        else:
            rows = [w["mysqlFileWaits"][name] for w in windows]
            samples = [(r["syncs"], r["syncTotalMs"]) for r in rows]
        calls = sum(n for n, _ in samples)
        total_ms = sum(ms for _, ms in samples)
        syncs[name] = {"count": calls, "totalMs": total_ms, "meanMs": total_ms / calls if calls else None}
    return {"targets": count, "elapsedMs": elapsed, "perSecond": count * 1000 / elapsed, "syncs": syncs,
            "linuxSomePercent": {role: sum(w["linux"][role]["stallUs"]["some"] for w in windows) / (10 * linux_ms)
                                 for role in ROLES}}


def observe(raw, acceptance_marks):
    """Match each 2,000th durable campaign acceptance to the independent file observer."""
    observation = read(raw)
    assert "measurementError" not in observation, observation.get("measurementError")
    assert observation["historyCapacity"] == 65536
    samples = observation["samples"]
    assert [s["accepted"] for s in samples] == list(range(0, 100_001, 2_000))
    for s, cut in zip(samples, acceptance_marks, strict=True):
        assert cut == epoch_ns(s["cutoffUtc"])
        assert cut <= epoch_ns(s["fromUtc"]) <= epoch_ns(s["toUtc"]) <= epoch_ns(s["finishedUtc"])
        assert all(set(s[k]) == set(FILES) for k in ("beforeFileCounts", "afterFileCounts"))
    assert all(epoch_ns(a["finishedUtc"]) < epoch_ns(b["fromUtc"]) for a, b in zip(samples, samples[1:]))
    jfr = observation["fileForces"]
    assert epoch_ns(jfr["beginUtc"]) < acceptance_marks[0] and epoch_ns(jfr["endUtc"]) >= acceptance_marks[-1]
    assert jfr["ledgerFiles"] == 1 and jfr["lostBytes"] == 0 and 0 < jfr["bytes"] < jfr["limitBytes"] // 2
    assert len(jfr["windows"]) == 10
    rings = [history_delta(a, b) for a, b in zip(samples, samples[1:])]
    outside = {k: sum(r[k]["outsideReference"] for r in rings) for k in FILES}
    assert not any(outside.values()), f"MySQL file events do not agree with independent reference counts: {outside}"
    windows = []
    for i, force in enumerate(jfr["windows"]):
        first, last = samples[i * 5], samples[(i + 1) * 5]
        # Linux counter reads occur inside the recorded brackets just after each acceptance boundary.
        a, b = epoch_ns(first["fromUtc"]), epoch_ns(last["fromUtc"])
        observed_ms = (b - a) / MS
        mysql = {}
        for key in FILES:
            accumulated = Counter()
            for ring in rings[i * 5:(i + 1) * 5]:
                accumulated.update(ring[key])
            count = accumulated["syncs"]
            total_ms = accumulated["syncPicoseconds"] / 1_000_000_000
            mysql[key.split("/")[-1]] = {
                "events": accumulated["events"], "syncs": count, "syncTotalMs": total_ms,
                "syncMeanMs": total_ms / count if count else None,
                "outsideReference": accumulated["outsideReference"],
            }
        assert 0 < force["count"] and 0 <= force["maxNs"] <= force["totalNs"]
        windows.append({
            "acceptedThrough": last["accepted"],
            "durationMs": (acceptance_marks[(i + 1) * 5] - acceptance_marks[i * 5]) / MS,
            "h2FileForce": {"count": force["count"], "totalMs": force["totalNs"] / MS,
                            "meanMs": force["totalNs"] / (force["count"] * MS), "maxMs": force["maxNs"] / MS},
            "mysqlFileWaits": mysql, "linux": {role: linux_delta(first, last, role, observed_ms) for role in ROLES},
            "linuxIntervalMs": observed_ms,
            "maxEndBoundaryLagMs": (epoch_ns(last["toUtc"]) - epoch_ns(last["cutoffUtc"])) / MS,
        })
    return {
        "windows": windows,
        "history": {"samples": len(samples), "capacity": observation["historyCapacity"],
                    "minRetainedPriorRows": min(s["history"]["previousCursorRows"] for s in samples[1:]),
                    "maxBoundaryEndLagMs": max((epoch_ns(s["toUtc"]) - epoch_ns(s["cutoffUtc"])) / MS for s in samples),
                    "maxObserverWorkMs": max((epoch_ns(s["finishedUtc"]) - epoch_ns(s["fromUtc"])) / MS for s in samples),
                    "outsideReferenceByFile": outside},
        "jfr": {k: v for k, v in jfr.items() if k != "windows"},
        "rawObservationSha256": sha256(raw.read_bytes()).hexdigest(),
    }


def summarize(directory, runtime):
    base = verify_segments(directory, runtime)
    case, = directory.glob("01-*")
    assert "-Dcampaign.delivery.fileIo=true" in read(case / "launch.json")["flags"]
    start = epoch_ns(base["run"]["scheduledUtc"])
    receipts, _, _ = receipt_windows((case / "receipt-segments.bin").read_bytes(), start)
    observation = observe(case / "file-io.json", [start, *(r[0] for r in receipts[1999::2000])])
    windows = []
    for row, segment in zip(observation.pop("windows"), base["windows"], strict=True):
        assert row["acceptedThrough"] == segment["acceptedThrough"] and row["durationMs"] == segment["windowMs"]
        windows.append({
            "acceptedThrough": row["acceptedThrough"], "durationMs": row["durationMs"],
            "h2InsertPlusCheckpointMeanMs": segment["receiptWrite"]["meanMs"],
            "h2CheckpointMeanMs": segment["receiptCheckpointSync"]["meanMs"],
            "claimCommitMeanMs": segment["worker"]["ADMITTED.COMMIT"]["meanMs"],
            "resultCommitMeanMs": segment["worker"]["RESULT.COMMIT"]["meanMs"], **row,
        })
    return {
        "conditions": base["conditions"], "runtime": base["runtime"], "run": base["run"],
        "campaignRetries": base["campaignRetries"], "windows": windows,
        "first40000": period(windows[:4]), "last60000": period(windows[4:]), "all100000": period(windows),
        **observation, "receiptTraceSha256": base["receiptTraceSha256"],
        "workerTraceSha256": {k: v["sha256"] for k, v in base["workerTraces"].items()},
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for key in ("directory", "runtime", "output"):
        parser.add_argument(key, type=Path)
    args = parser.parse_args()
    args.output.write_text(json.dumps(summarize(args.directory, args.runtime), indent=2, allow_nan=False) + "\n")
