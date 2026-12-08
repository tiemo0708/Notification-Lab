"""Reconcile a 100k campaign and attribute only completed waits of a witnessed realtime COMMIT."""

import argparse
from collections import Counter
from hashlib import sha256
import json
from pathlib import Path

from scripts.run_shared_cpu_comparison import SESSION_HISTORY, SESSION_INSTRUMENTS
from .compare_campaign_mock_memory import API_P95_MS, trial
from .summarize_campaign_commit_file_overlap import link_requests, read_trace
from .summarize_campaign_processes import binary_manifest, read

FLAG = "-Dcampaign.delivery.commitSessionWaits=true"
PS_PER_MS = 1_000_000_000
FILE = "wait/io/file/"
COND = "wait/synch/cond/sql/MYSQL_BIN_LOG::COND_done"
MUTEX = "wait/synch/mutex/sql/MYSQL_BIN_LOG::"
HANDLER = "stage/sql/waiting for handler commit"
KINDS = (
    "directBinlogSync",
    "directRedoSync",
    "groupCompletionWait",
    "binlogLogMutex",
    "binlogSyncMutex",
    "binlogCommitMutex",
    "otherTimedWait",
    "serverWithoutTimedLeaf",
)


def wait_kind(name, op):
    if name == FILE + "sql/binlog" and op == "sync":
        return "directBinlogSync"
    if name == FILE + "innodb/innodb_log_file" and op == "sync":
        return "directRedoSync"
    if name == COND and op in ("wait", "timed_wait"):
        return "groupCompletionWait"
    if op == "lock" and name.startswith(MUTEX):
        return {
            "LOCK_log": "binlogLogMutex",
            "LOCK_sync": "binlogSyncMutex",
            "LOCK_commit": "binlogCommitMutex",
        }.get(name.removeprefix(MUTEX), "otherTimedWait")
    return "otherTimedWait"


def intact(table, size, statement):
    count, oldest = table["retained"], table["oldestId"]
    assert 0 <= len(table["events"]) <= count <= size and (oldest == 0) == (count == 0)
    return count < size or oldest <= statement


def statement_times(row, jdbc_ms, slots):
    if "endEventId" not in row:
        return "statementMissing", None
    statement, end = row["statementId"], row["endEventId"]
    assert 0 < statement <= end and row["statementPs"] > 0
    if not all(intact(row[k], slots[k], statement) for k in ("stages", "waits")):
        return "historyTruncated", None
    stages, waits = row["stages"]["events"], row["waits"]["events"]
    events = {e[0]: (e, kind) for kind, group in (("STAGE", stages), ("WAIT", waits)) for e in group}
    assert len(events) == len(stages) + len(waits)
    parents = set()
    for event, _ in events.values():
        event_id, parent, parent_type, _, _, duration = event
        assert statement < event_id <= end and duration >= 0
        if parent == statement and parent_type == "STATEMENT":
            continue
        if parent not in events or parent >= event_id or events[parent][1] != parent_type:
            return "unlinkedParent", None
        parents.add(parent)
    elapsed = Counter()
    for event_id, _, _, name, op, duration in waits:
        if event_id not in parents:  # A nested event's duration is already included in its parent.
            elapsed[wait_kind(name, op)] += duration / PS_PER_MS
    server_ms = row["statementPs"] / PS_PER_MS
    timed = sum(elapsed.values())
    handler = sum(e[-1] for e in stages if e[3] == HANDLER) / PS_PER_MS
    # MySQL times waits and statements with different clocks. Keep the request, exclude its attribution.
    tolerance = max(0.1, server_ms * 0.01)
    if max(timed, handler) > server_ms + tolerance:
        return "timerDisagreement", dict(serverMs=server_ms, leafTotalMs=timed, handlerStageMs=handler)
    elapsed["serverWithoutTimedLeaf"] = max(0, server_ms - timed)
    return "complete", dict(
        serverMs=server_ms,
        handlerStageMs=handler,
        jdbcMinusStatementMs=jdbc_ms - server_ms,
        leafTimerExcessMs=max(0, timed - server_ms),
        durationMs={k: elapsed[k] for k in KINDS},
    )


def summarize_group(rows):
    complete = [r for r in rows if r["status"] == "complete"]
    jdbc = sum(r["commitMs"] for r in complete)
    server = sum(r["serverMs"] for r in complete)
    paths = Counter(
        (r["durationMs"]["directBinlogSync"] > 0, r["durationMs"]["groupCompletionWait"] > 0)
        for r in complete
    )
    metrics = {}
    for kind in KINDS:
        total = sum(r["durationMs"][kind] for r in complete)
        metrics[kind] = dict(
            totalMs=total,
            shareOfCoveredStatementPct=100 * total / server if server else None,
            requestsWithPositiveTime=sum(r["durationMs"][kind] > 0 for r in complete),
            majorityOfStatement=sum(2 * r["durationMs"][kind] > r["serverMs"] for r in complete),
        )
    result = dict(
        requests=len(rows),
        coverage=dict(Counter(r["status"] for r in rows)),
        coveredJdbcMs=jdbc,
        coveredStatementMs=server,
        directAndGroupWait=dict(
            directOnly=paths[True, False],
            groupOnly=paths[False, True],
            both=paths[True, True],
            neither=paths[False, False],
        ),
        statementLongerThanJdbc=sum(r["jdbcMinusStatementMs"] < 0 for r in complete),
        maxStatementExcessOverJdbcMs=max((max(0, -r["jdbcMinusStatementMs"]) for r in complete), default=0),
        leafTimerExcessMs=sum(r["leafTimerExcessMs"] for r in complete),
        allJdbcMs=sum(r["commitMs"] for r in rows),
        timeByCategory=metrics,
        handlerStageMs=sum(r["handlerStageMs"] for r in complete),
        slowestCovered=sorted(complete, key=lambda r: r["commitMs"], reverse=True)[:3],
    )
    disagreements = [r for r in rows if r["status"] == "timerDisagreement"]
    if disagreements:
        result["timerDisagreementExamples"] = disagreements[:3]
    return result


def attribute(report, linked, slots):
    trace = report["commitFileOverlap"]
    meta = trace["sessionWaits"]
    assert (
        not meta["pending"]
        and "error" not in meta
        and meta["started"] == len(linked) == len(trace["commitSpans"])
    )
    assert (
        len(meta["rows"]) + meta["under25ms"]
        == meta["liveMatches"]
        <= meta["lookups"] - meta["crossedBoundaries"]
    )
    captured, identities = {}, set()
    for row in meta["rows"]:
        n = row["probe"]
        assert 1 <= n <= len(linked) and n not in captured
        start, end, session, failed = trace["commitSpans"][n - 1]
        before, after = row["lookupNs"]
        assert before <= after and row["connectionId"] == session and not failed
        if before < start or after > end:
            captured[n] = ("outsideTimedSpan", None)
            continue
        identity = (row["threadId"], row["statementId"])
        assert min(identity) > 0 and identity not in identities and linked[n - 1]["commitMs"] >= 25
        identities.add(identity)
        captured[n] = statement_times(row, linked[n - 1]["commitMs"], slots)
    probes = []
    for item in linked:
        if item["commitMs"] >= 25:
            status, times = captured.get(item["probe"], ("missedLive", None))
            probes.append(
                {**{k: item[k] for k in ("probe", "clientMs", "commitMs")}, "status": status, **(times or {})}
            )
    slow = [r for r in linked if r["clientMs"] > API_P95_MS]
    dominant = [r for r in probes if r["clientMs"] > API_P95_MS and 2 * r["commitMs"] > r["clientMs"]]
    assert len(dominant) == sum(2 * r["commitMs"] > r["clientMs"] for r in slow)
    return dict(
        mixedRequests=len(linked),
        over50ms=len(slow),
        liveLookups=meta["lookups"],
        crossedDiscarded=meta["crossedBoundaries"],
        liveMatches=meta["liveMatches"],
        liveUnder25ms=meta["under25ms"],
        jdbcAtLeast25ms=summarize_group(probes),
        over50msCommitMajority=summarize_group(dominant),
    )


def changed_classpath_files(previous_runtime, runtime):
    def classpath_files(root):
        directory = root / "classes"
        return {
            p.relative_to(directory).as_posix(): sha256(p.read_bytes()).digest()
            for p in directory.rglob("*")
            if p.is_file()
        }

    old, new = classpath_files(previous_runtime), classpath_files(runtime)
    return sorted(k for k in old.keys() | new.keys() if old.get(k) != new.get(k))


def summarize(directory, runtime, previous_run, previous_runtime, reference):
    if not __debug__:
        raise RuntimeError("Evidence verification requires assertions")
    prior = read(reference)
    assert binary_manifest(previous_runtime) == prior["runtime"]
    manifest = binary_manifest(runtime)
    assert manifest["lib"] == prior["runtime"]["lib"]
    changed = changed_classpath_files(previous_runtime, runtime)
    package = "dev/jinhyeon/notificationlab/campaign/batch/"
    assert changed == sorted(
        package + name + ".class"
        for name in (
            "CampaignCommitSync",
            "CampaignSessionWaits",
            "CampaignSessionWaits$Call",
            "CampaignSessionWaits$Live",
        )
    )
    control, previous = trial(previous_run, previous_runtime, 384)
    assert (
        previous["rawReportSha256"] == prior["workload"]["rawReportSha256"]
        and previous["status"] == "completed"
    )
    settings, workload = trial(directory, runtime, 384)
    for key, value in settings.items():
        if key in ("flags", "peerFlags"):
            assert value.count(FLAG) == 1 and [f for f in value if f != FLAG] == control[key]
        else:
            assert value == control[key], key
    return dict(referenceSha256=sha256(reference.read_bytes()).hexdigest(), runtime=manifest,
                changedClasses=changed, **session_evidence(directory, workload))


def session_evidence(directory, workload):
    (case,) = directory.glob("01-*")
    instruments = read(case / "mysql-session-instruments.json")
    assert (instruments["mysqlVersion"], sorted(SESSION_INSTRUMENTS), SESSION_HISTORY) == (
        "8.4.8",
        instruments["timed"],
        instruments["historySlots"],
    )
    assert set(instruments["consumers"]) == {
        f"events_{k}_{m}" for k in SESSION_HISTORY for m in ("current", "history")
    }
    result = dict(instruments=instruments, workload=workload)
    if workload["status"] != "completed":
        return result
    (raw,) = (case / "reports").rglob("result.json")
    report = read(raw)
    retried = report["retryEvidence"]["deliveries"]["multiAttemptTargets"]
    workload["extraAttempts"] = workload["attempts"] - workload["matchedReceipts"]
    workload["retryErrors"] = dict(
        Counter(attempt["errorCode"] for target in retried for attempt in target["history"][:-1])
    )
    assert sum(workload["retryErrors"].values()) == workload["extraAttempts"]
    anchors, files, trace = read_trace(raw.parent / "commit-file-overlap.bin", report["commitFileOverlap"])
    linked, _ = link_requests(report, tuple(zip(*anchors)), files)
    result["fileTrace"] = trace
    result["sessionWaits"] = attribute(report, linked, instruments["historySlots"])
    assert workload["mixedRealtimeApi"]["count"] == len(linked)
    return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("run", "runtime", "previous_run", "previous_runtime", "reference", "output"):
        parser.add_argument(name, type=Path)
    args = parser.parse_args()
    data = summarize(args.run, args.runtime, args.previous_run, args.previous_runtime, args.reference)
    args.output.write_text(json.dumps(data, indent=2, allow_nan=False) + "\n")
