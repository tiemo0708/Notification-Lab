"""Reconcile four local 10k trials and compare guarded campaign completion in both orders."""

import argparse
from collections import Counter, defaultdict
import json
from math import ceil, isclose
from pathlib import Path

from .summarize_campaign_processes import read
from .summarize_worker_window import distribution, read_monotonic_trace, result_sql_breakdown
from .verify_unforced_campaign import summarize as reconcile_campaign

OPTION = "-Dapp.worker.campaign-guarded-result-update-enabled="
ORDER = ("01-existing", "02-guarded", "03-guarded", "04-existing")
RELATED_OPERATIONS = {
    ("INITIAL", "COMMIT"): "initialClaimCommit",
    ("ADMITTED", "COMMIT"): "admittedClaimCommit",
    ("HTTP", "CALL"): "httpCall",
}


def p95(values):
    return sorted(values)[ceil(len(values) * 0.95) - 1]


def read_result_work(case, proof, report):
    all_results = []
    related = defaultdict(list)
    workers = {}
    for name, work in proof["measuredWorkByProcess"].items():
        (path,) = case.rglob("window-" + name + ".bin")
        native, anchors, trace = read_monotonic_trace(path)
        assert trace["format"] == "NLW2"
        selected = [s for s in native if s.phase == "RESULT"]
        counts = Counter(s.part for s in selected)
        sizes = Counter(s.batch for s in selected if s.part == "CALL")
        before = report["workerBefore"][name]["stages"]
        after = report["retryEvidence"]["workers"][name]["stages"]
        assert counts["CALL"] == counts["COMMIT"] == counts["ACQUIRE"]
        assert counts["CALL"] == after["worker.complete"]["count"] - before["worker.complete"]["count"]
        assert sum(size * n for size, n in sizes.items()) == work["completed"]
        assert sum(s.phase == "HTTP" and s.part == "CALL" for s in native) == work["providerCalls"]
        for span in native:
            operation = RELATED_OPERATIONS.get((span.phase, span.part))
            if operation:
                related[operation].append(span)
        offsets = [wall - mono for mono, wall, _ in anchors[1:]]
        workers[name] = {
            "measuredWork": work,
            "resultSql": result_sql_breakdown(selected, None, None, work["completed"]),
            "resultCommitsBySize": dict(sorted(sizes.items())),
            "trace": {**trace, "captureOffsetSpreadNs": max(offsets) - min(offsets)},
        }
        all_results.extend(selected)
    stages = {
        part: distribution([s for s in all_results if s.part == part], None, None, proof["measured"])
        for part in ("ACQUIRE", "SQL", "COMMIT", "CALL")
    }
    detail = result_sql_breakdown(all_results, None, None, proof["measured"])
    statements = detail["statements"].values()
    assert sum(row["count"] for row in statements) == stages["SQL"]["count"]
    assert isclose(sum(row["totalMs"] for row in statements), stages["SQL"]["totalMs"], abs_tol=1e-6)
    return (
        workers,
        stages,
        detail,
        {
            operation: distribution(spans, None, None, proof["measured"])
            for operation, spans in related.items()
        },
    )


def compare(root, runtime):
    common = None
    trials = []
    mixed_samples = {"existing": [], "guarded": []}
    for name in ORDER:
        mode = name.split("-")[1]
        directory = root / name
        (case,) = directory.glob("01-*")
        (raw_path,) = case.rglob("result.json")
        raw = read(raw_path)
        proof = reconcile_campaign(case, runtime)
        assert proof == read(directory / "summary.json")
        assert proof["campaignRequestPartitions"] == proof["consumers"] == 4
        per_worker, stages, result_sql, related_work = read_result_work(case, proof, raw)
        flags = read(case / "launch.json")["flags"]
        assert [f for f in flags if f.startswith(OPTION)] == [OPTION + str(mode == "guarded").lower()]
        conditions = {
            "flagsExceptGuardedUpdate": [f for f in flags if not f.startswith(OPTION)],
            "environment": read(directory / "environment.json"),
            "runtime": proof["runtime"],
            "cpuSet": proof["cpuSet"],
            "mysqlCpuMax": proof["mysqlCpuMax"],
            "mysqlDurability": raw["mysqlDurability"],
            "databaseLayout": raw["realtimeDatabaseLayout"],
            "profile": proof["profile"],
            "routing": proof["routing"],
            "mock": proof["mockConfiguration"],
        }
        if common is None:
            common = conditions
        assert conditions == common, f"Different comparison conditions in {name}"
        mixed = [r["clientMillis"] for r in raw["apiRequestTiming"]["rows"] if r["window"] == "MIXED"]
        assert len(mixed) == proof["mixedRealtimeApi"]["count"]
        assert isclose(p95(mixed), proof["mixedRealtimeApi"]["p95"], abs_tol=1e-6)
        mixed_samples[mode].extend(mixed)

        workers = {}
        for label, worker in per_worker.items():
            count = worker["measuredWork"]["completed"]
            statements = worker["resultSql"]["statements"]
            expected = {kind: count for kind in ("TASK_LOCK", "NOTIFICATION_UPDATE", "ATTEMPT_UPDATE")}
            if mode == "existing":
                expected["OWNER_LOCK"] = count
            observed = {kind: row["count"] for kind, row in statements.items()}
            assert observed == expected, f"{name}/{label}: expected {expected}, observed {observed}"
            assert all(
                row["failures"] == 0 for row in statements.values()
            ), f"SQL failure in {name}/{label}"
            workers[label] = {
                **worker["measuredWork"],
                "resultSqlCounts": observed,
                "resultCommitsBySize": worker["resultCommitsBySize"],
                "trace": worker["trace"],
            }
        deliveries = proof["deliveries"]
        trials.append(
            {
                "trial": name,
                "mode": mode,
                "startedUtc": proof["startedUtc"],
                "finishedUtc": proof["finishedUtc"],
                "targets": proof["measured"],
                "acceptanceMs": proof["acceptanceMs"],
                "acceptedPerSecond": proof["acceptedPerSecond"],
                "mixedRealtimeApi": proof["mixedRealtimeApi"],
                "resultSql": result_sql,
                "resultWork": stages,
                "relatedWork": related_work,
                "workers": workers,
                "verified": {
                    "dbByCohort": deliveries["dbByCohort"],
                    "matchedReceipts": deliveries["matchedReceipts"],
                    "attempts": deliveries["attempts"],
                    "nonAccepted": deliveries["nonAccepted"],
                    "invalidAttemptHistories": deliveries["invalidAttemptHistories"],
                    "missingNotificationForReceipt": deliveries["h2WithoutNotification"],
                    "httpAudit": proof["httpAudit"],
                    "mockStats": proof["mockStats"],
                    "campaignOffsets": proof["campaignOffsets"],
                    "realtimeOffsets": proof["realtimeOffsets"],
                    "lag": proof["lag"],
                    "partitions": len(proof["partitionOffsets"]),
                    "outboxEvents": proof["events"]["outbox"],
                    "matchedEvents": proof["events"]["distinctMatched"],
                    "repeatedEvents": proof["events"]["repeatedEvents"],
                    "unmatchedRecords": proof["events"]["unmatchedRecords"],
                    "junit": proof["junit"],
                    "reportSha256": proof["rawReportSha256"],
                    "checkpointSha256": proof["checkpointSha256"],
                },
            }
        )

    grouped = {}
    for mode, samples in mixed_samples.items():
        runs = [trial for trial in trials if trial["mode"] == mode]
        targets = sum(run["targets"] for run in runs)
        last = sum(run["acceptanceMs"]["last"] for run in runs)
        executions = Counter()
        for run in runs:
            executions.update({k: v["count"] for k, v in run["resultSql"]["statements"].items()})
        grouped[mode] = {
            "targets": targets,
            "sumLastAcceptanceMs": last,
            "acceptedPerSecond": 1000 * targets / last,
            "mixedSamples": len(samples),
            "mixedP95Ms": p95(samples),
            "sqlCounts": dict(executions),
            "resultSqlCalls": sum(executions.values()),
            "resultCommits": sum(run["resultWork"]["COMMIT"]["count"] for run in runs),
            "workerMsPerTarget": {
                part: sum(run["resultWork"][part]["totalMs"] for run in runs) / targets
                for part in ("SQL", "COMMIT", "CALL")
            },
        }
    return {
        "order": list(ORDER),
        "conditions": common,
        "timing": {
            "acceptance": "Server receipt time since scheduledAt, pooled rate = total targets / sum of last acceptance times",
            "realtime": "Nearest-rank p95 of MIXED client request durations pooled within each mode",
            "jdbc": "Per-call end minus start on the same worker JVM monotonic clock, summed across workers",
        },
        "trials": trials,
        "byMode": grouped,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("runtime", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    args.output.write_text(
        json.dumps(compare(args.root, args.runtime), indent=2, allow_nan=False) + "\n"
    )
