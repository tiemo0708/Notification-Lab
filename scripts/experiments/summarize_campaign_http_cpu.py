"""Reconcile four identical scheduled 10k trials with HTTP stages and per-cgroup CPU counters."""

import argparse
from collections import Counter, defaultdict
from decimal import Decimal
import hashlib
import json
from math import ceil, isclose
from pathlib import Path

from .summarize_campaign_processes import read
from .summarize_worker_window import epoch_ns, read_monotonic_trace
from .verify_unforced_campaign import summarize as reconcile


def duration_stats(nanos):
    ordered = sorted(nanos)
    size = len(ordered)
    assert size and all(type(v) is int and v >= 0 for v in ordered)
    return {
        "count": size,
        "meanMs": sum(ordered) / size / 1e6,
        **{f"p{p}Ms": ordered[(size * p + 99) // 100 - 1] / 1e6 for p in (50, 95, 99)},
        "maxMs": ordered[-1] / 1e6,
    }


def check_nested(rows, parent, *children):
    for outer, *inner in zip(rows[parent], *(rows[k] for k in children), strict=True):
        assert outer >= sum(inner), f"Durations fall outside {parent}"


def cpu_window(samples, scheduled, accept, roles=("app", "mysql")):
    start, end = samples["start"], samples["end"]
    scheduled_ns = epoch_ns(scheduled)
    first_ns = scheduled_ns + int(Decimal(str(accept["first"])) * 1_000_000)
    last_ns = scheduled_ns + int(Decimal(str(accept["last"])) * 1_000_000)
    a, b = epoch_ns(start["fromUtc"]), epoch_ns(start["toUtc"])
    c, d = epoch_ns(end["fromUtc"]), epoch_ns(end["toUtc"])
    assert scheduled_ns <= a <= b < first_ns <= last_ns <= c <= d, "CPU window misses acceptances"
    assert start["fromNanos"] <= start["toNanos"] < end["fromNanos"] <= end["toNanos"]
    # A read spans multiple cgroups. Use monotonic midpoints for the denominator and retain the brackets.
    elapsed_us = (end["fromNanos"] + end["toNanos"] - start["fromNanos"] - start["toNanos"]) / 2000
    brackets_ms = [(s["toNanos"] - s["fromNanos"]) / 1e6 for s in (start, end)]
    assert set(start["groups"]) == set(end["groups"]) == set(roles)
    groups = {}
    for role, before in start["groups"].items():
        after = end["groups"][role]
        assert set(before) == set(after)
        delta = {k: after[k] - value for k, value in before.items()}
        assert all(value >= 0 for value in delta.values()), "Cgroup counter reset"
        assert delta["nr_throttled"] <= delta["nr_periods"]
        groups[role] = {
            "counterDeltas": delta,
            "averageCores": delta["usage_usec"] / elapsed_us,
            "cpuSomePercent": 100 * delta["cpu_some_usec"] / elapsed_us,
            "cpuFullPercent": 100 * delta["cpu_full_usec"] / elapsed_us,
            "ioSomePercent": 100 * delta["io_some_usec"] / elapsed_us,
        }
    return {
        "elapsedMs": elapsed_us / 1000,
        "startReadMsAfterSchedule": (a - scheduled_ns) / 1e6,
        "endReadMsAfterLastAcceptance": (c - last_ns) / 1e6,
        "readBracketsMs": brackets_ms,
        "groups": groups,
    }


def calls_without_stages(all_calls, complete, drops):
    native, recorded = Counter(all_calls), Counter(complete)
    assert not (recorded - native), "HTTP timing is missing from the complete worker trace"
    missing = list((native - recorded).elements())
    assert len(missing) == sum(drops.values()), "Unexplained gap in HTTP timing samples"
    return missing


def http_stages(case, data, proof, samples):
    saved = data["campaignHttpTiming"]
    client = {k for k in saved if k.startswith("CLIENT_")}
    server = {k for k in saved if k.startswith("SERVER_")}
    assert len(client) == 4 and len(server) == 7 and set(samples["mock"]) == server
    assert (
        set(samples["workers"]) == set(proof["measuredWorkByProcess"]) == {"campaign-a", "campaign-b"}
    )
    combined = defaultdict(list)
    db_calls = defaultdict(list)
    traces = {}
    all_calls, incomplete, client_drops = [], [], {}
    for worker, rows in samples["workers"].items():
        attempted = proof["measuredWorkByProcess"][worker]["providerCalls"]
        client_drops[worker] = data["retryEvidence"]["workers"][worker]["discardedHttpSamples"]
        assert set(rows) == client and all(
            len(values) == len(rows["CLIENT_TOTAL"]) for values in rows.values()
        )
        check_nested(rows, "CLIENT_TOTAL", "CLIENT_TO_HEADERS", "CLIENT_BODY_AND_CLOSE")
        check_nested(rows, "CLIENT_TO_HEADERS", "CLIENT_LEASE")
        (path,) = case.rglob(f"window-{worker}.bin")
        spans, _, trace = read_monotonic_trace(path)
        assert trace["format"] == "NLW2"
        traces[worker] = trace["sha256"]
        native = [s.end - s.start for s in spans if (s.phase, s.part) == ("HTTP", "CALL")]
        assert len(native) == attempted
        incomplete.extend(calls_without_stages(native, rows["CLIENT_TOTAL"], client_drops[worker]))
        all_calls.extend(native)
        sql_counts = Counter(s.sql_kind for s in spans if (s.phase, s.part) == ("RESULT", "SQL"))
        sql_counts.pop("OTHER", None)  # Retry scheduling also writes the task and outbox.
        assert sql_counts == dict.fromkeys(
            ("OWNER_LOCK", "TASK_LOCK", "NOTIFICATION_UPDATE", "ATTEMPT_UPDATE"), attempted
        )
        for s in spans:
            if s.phase in ("INITIAL", "ADMITTED", "RESULT") and s.part == "CALL":
                db_calls[s.phase].append(s.end - s.start)
        for k, values in rows.items():
            combined[k].extend(values)
    mock = samples["mock"]
    check_nested(mock, "SERVER_SERVLET", "SERVER_LOCK_WAIT", "SERVER_LOCK_HELD", "SERVER_DELAY")
    check_nested(mock, "SERVER_LOCK_HELD", "SERVER_LOOKUP", "SERVER_INSERT", "SERVER_CHECKPOINT")
    combined.update(mock)
    assert all(len(values) == proof["measured"] for values in combined.values())
    stages = {k: duration_stats(v) for k, v in sorted(combined.items())}
    for k, stats in stages.items():
        assert set(stats) == set(saved[k]) and all(
            isclose(v, saved[k][field], rel_tol=1e-12, abs_tol=1e-9) for field, v in stats.items()
        ), k
    db = {
        k: {"calls": len(v), "msPerTarget": sum(v) / 1e6 / proof["measured"]}
        for k, v in db_calls.items()
    }
    mock_drops = data["retryEvidence"]["discardedMockHttpSamples"]
    mock_rows = len(mock["SERVER_SERVLET"]) + sum(mock_drops.values())
    assert mock_rows <= len(all_calls)
    coverage = {
        "allClientCalls": duration_stats(all_calls),
        "clientCallsWithoutCompleteStages": duration_stats(incomplete) if incomplete else {"count": 0},
        "clientDiscardedAt": client_drops,
        "mockDiscardedAt": mock_drops,
        "clientCallsWithoutObservedMockTiming": len(all_calls) - mock_rows,
    }
    return stages, db, traces, coverage


def trial(directory, runtime, roles=("app", "mysql")):
    (case,) = directory.glob("01-*")
    proof = reconcile(case, runtime)
    assert proof == read(directory / "summary.json")
    data = read(next(case.rglob("result.json")))
    (durations,) = case.rglob("http-durations.json")
    flags = read(case / "launch.json")["flags"]
    assert "-Dcampaign.delivery.httpCpuWindow=true" in flags
    assert "-Dapp.worker.campaign-guarded-result-update-enabled=false" in flags
    assert proof["campaignRequestPartitions"] == proof["consumers"] == 4
    config = {
        "flags": flags,
        "environment": read(directory / "environment.json"),
        "runtime": proof["runtime"],
        "sharedCpu": data["sharedCpuConfiguration"],
        "mysqlDurability": data["mysqlDurability"],
        "databaseLayout": data["realtimeDatabaseLayout"],
        "profile": proof["profile"],
        "routing": proof["routing"],
        "mock": proof["mockConfiguration"],
    }
    stages, db_work, traces, coverage = http_stages(case, data, proof, read(durations))
    deliveries, audit, mock = (proof[k] for k in ("deliveries", "httpAudit", "mockStats"))
    mixed = [
        row["clientMillis"] for row in data["apiRequestTiming"]["rows"] if row["window"] == "MIXED"
    ]
    accepted = proof["acceptanceMs"]
    assert mock["accepted"] == deliveries["matchedReceipts"]
    prior_outcomes = Counter(
        attempt["errorCode"]
        for target in deliveries["multiAttemptTargets"]
        for attempt in target["history"][:-1]
    )
    assert sum(prior_outcomes.values()) == deliveries["attempts"] - deliveries["matchedReceipts"]
    return (
        config,
        {
            "run": directory.name,
            "startedUtc": proof["startedUtc"],
            "acceptanceMs": accepted,
            "acceptedPerSecond": proof["acceptedPerSecond"],
            "mixedRealtimeApi": proof["mixedRealtimeApi"],
            "http": stages,
            "coverage": coverage,
            "completeClientMinusServletMeanMs": stages["CLIENT_TOTAL"]["meanMs"]
            - stages["SERVER_SERVLET"]["meanMs"],
            "cpu": cpu_window(data["campaignCpuWindow"], data["scheduledAtUtc"], accepted, roles),
            "workerDbTransactions": db_work,
            "workers": proof["measuredWorkByProcess"],
            "verified": {
                "dbByCohort": deliveries["dbByCohort"],
                "matchedReceipts": deliveries["matchedReceipts"],
                "attempts": deliveries["attempts"],
                "priorAttemptErrors": dict(prior_outcomes),
                "mockRequests": mock["requests"],
                "nonAccepted": deliveries["nonAccepted"],
                "duplicateRequests": audit["duplicates"],
                "idempotencyReplays": mock["idempotencyReplays"],
                "outboxEvents": proof["events"]["outbox"],
                "matchedEvents": proof["events"]["distinctMatched"],
                "repeatedEvents": proof["events"]["repeatedEvents"],
                "unmatchedRecords": proof["events"]["unmatchedRecords"],
                "campaignOffsets": proof["campaignOffsets"],
                "realtimeOffsets": proof["realtimeOffsets"],
                "lag": proof["lag"],
                "partitions": len(proof["partitionOffsets"]),
                "junit": proof["junit"],
            },
            "checksums": {
                "report": proof["rawReportSha256"],
                "checkpoint": proof["checkpointSha256"],
                "httpDurations": hashlib.sha256(durations.read_bytes()).hexdigest(),
                "workerTraces": traces,
            },
        },
        mixed,
    )


def summarize(root, runtime):
    common = None
    trials, mixed = [], []
    for name in ("01", "02", "03", "04"):
        config, row, samples = trial(root / name, runtime)
        if common is None:
            common = config
        assert config == common, f"Environment changed in trial {name}"
        trials.append(row)
        mixed.extend(samples)
    measured = sum(t["verified"]["dbByCohort"]["measured"] for t in trials)
    # One hundred 10k cohorts in 20 minutes gives each cohort a 12-second allowance.
    last_limit_ms, api_limit_ms = 12_000, 50
    return {
        "conditions": common,
        "trials": trials,
        "tenThousandCriteria": {
            "lastAcceptanceLimitMs": last_limit_ms,
            "mixedRealtimeP95LimitMs": api_limit_ms,
            "runsMeetingBoth": [
                t["run"]
                for t in trials
                if t["acceptanceMs"]["last"] <= last_limit_ms
                and t["mixedRealtimeApi"]["p95"] <= api_limit_ms
            ],
        },
        "pooled": {
            "measured": measured,
            "acceptedPerSecond": measured * 1000 / sum(t["acceptanceMs"]["last"] for t in trials),
            "mixedCount": len(mixed),
            "mixedP95Ms": sorted(mixed)[ceil(len(mixed) * 0.95) - 1],
            "matchedReceipts": sum(t["verified"]["matchedReceipts"] for t in trials),
        },
    }


def previous_pressure(runs, reference):
    """Recover the original run's first-to-last periodic observations using its published report hash."""
    rows = []
    for trial in read(reference)["trials"]:
        (path,) = (runs / trial["trial"]).rglob("result.json")
        assert hashlib.sha256(path.read_bytes()).hexdigest() == trial["verified"]["reportSha256"]
        samples = read(path)["samples"]
        first, last = samples[0], samples[-1]
        assert first["campaignCompleted"] == 0 and last["campaignCompleted"] == trial["targets"]
        elapsed_us = (last["seconds"] - first["seconds"]) * 1e6
        assert elapsed_us > 0
        shares = {}
        for role in ("app", "mysql"):
            key = "cpuPressureSomeUs"
            delta = last["sharedCpu"][key][role] - first["sharedCpu"][key][role]
            assert delta >= 0
            shares[role] = 100 * delta / elapsed_us
        rows.append(
            {
                "run": trial["trial"],
                "workerHttpMeanMs": trial["relatedWork"]["httpCall"]["meanMs"],
                "firstSampleSeconds": first["seconds"],
                "lastSampleSeconds": last["seconds"],
                "appCpuSomePercent": shares["app"],
                "mysqlCpuSomePercent": shares["mysql"],
                "mysqlThrottledPeriods": last["mysqlCgroupCounters"]["nr_throttled"]
                - first["mysqlCgroupCounters"]["nr_throttled"],
            }
        )
    return rows


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("runtime", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument(
        "--previous",
        type=Path,
        nargs=2,
        metavar=("RUNS", "RESULT_JSON"),
        help="Also recover pressure over the older runs' polling intervals",
    )
    args = parser.parse_args()
    report = summarize(args.root, args.runtime)
    if args.previous:
        report["previousPeriodicSamples"] = previous_pressure(*args.previous)
    args.output.write_text(json.dumps(report, indent=2, allow_nan=False) + "\n")
