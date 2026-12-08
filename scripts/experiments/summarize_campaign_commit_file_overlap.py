"""Reconcile one scheduled campaign and bound overlaps without fitting the MySQL clock to the JVM clock."""
import argparse
from bisect import bisect_left, bisect_right
from collections import Counter
from hashlib import sha256
import json
from math import isclose
from pathlib import Path
import re
from struct import Struct

from .compare_campaign_mock_memory import API_P95_MS, LAST_MS, trial
from .summarize_campaign_processes import binary_manifest, p95, read
from .verify_campaign_target_repeats import slow_api
from .verify_unforced_campaign import reconcile

RECORD = Struct(">cqqq")
NS_PER_MS = 1_000_000
PS_PER_MS = 1_000_000_000
FLAG = "-Dcampaign.delivery.commitFileOverlap=true"
JUNIT = "-Djunit.jupiter.execution.timeout.test.method.default="
GROUPS = ("either", "redo", "binlog", "sameSession", "sameSessionBinlog", "backgroundRedo")
STATES = ("definite", "possibleOnly", "none")


def read_trace(path, meta):
    raw = path.read_bytes()
    assert len(raw) % RECORD.size == 0 and "error" not in meta and meta["stopped"]
    assert meta["pendingAtLastCommitFence"] == 0
    anchors, files, batches = [], [], []
    count_at_fence = 0
    for tag, a, b, c in RECORD.iter_unpack(raw):
        if tag == b"A":
            assert a <= b and c > 0
            if anchors:
                assert anchors[-1][1] < a and anchors[-1][2] < c
            anchors.append((a, b, c))
        elif tag in (b"R", b"B"):
            assert 0 < a <= b and c >= -1
            files.append((a, b, "redo" if tag == b"R" else "binlog", c))
        else:
            assert tag == b"W" and a < b and c == len(batches) + 1
            assert a == (batches[-1][1] if batches else anchors[0][2])
            assert all(a < event[1] <= b for event in files[count_at_fence:])
            batches.append((a, b))
            count_at_fence = len(files)
    timers = {m[2] for m in anchors}
    assert all(a in timers and b in timers for a, b in batches)
    assert batches[-1][1] == anchors[-1][2] and count_at_fence == len(files)
    assert (len(anchors), len(files), len(batches)) == (meta["marks"], meta["syncs"], meta["retainedBatches"])
    return anchors, files, dict(rawSha256=sha256(raw).hexdigest(), validatedBatches=len(batches),
                               clockMarkers=len(anchors), syncsByFile=dict(Counter(f[2] for f in files)),
                               unresolvedThreadByFile=dict(Counter(f[2] for f in files if f[3] < 0)),
                               markerRoundTripP95Ms=p95([(b-a)/NS_PER_MS for a,b,_ in anchors]),
                               pendingAtLastCommitFence=0)


def timer_bounds(clock, instant):
    before, after, timers = clock
    left, right = bisect_right(after, instant)-1, bisect_left(before, instant)
    assert 0 <= left <= right < len(timers), "Commit outside the clock evidence"
    return timers[left], timers[right]


def union_ms(intervals):
    total = 0
    end = 0
    for a, b in sorted(intervals):
        total += max(0, b - max(a, end))
        end = max(end, b)
    return total / PS_PER_MS


def overlaps(start, end, events, session):
    # A true start lies in [start.lo, start.hi] and a true end in [end.lo, end.hi].
    # Strict inequalities exclude mere endpoint contact. No UTC conversion or drift estimate is used.
    possible, definite = Counter(), Counter()
    core, own_binlog = [], []
    for a, b, kind, owner in events:
        if a == b or a >= end[1] or b <= start[0]:
            continue
        groups = ["either", kind]
        if owner == session:
            groups.append("sameSession")
            if kind == "binlog":
                groups.append("sameSessionBinlog")
        elif owner == 0 and kind == "redo":
            groups.append("backgroundRedo")
        possible.update(groups)
        if a < end[0] and b > start[1]:
            definite.update(groups)
            lo, hi = max(a, start[1]), min(b, end[0])
            if lo < hi:
                core.append((lo, hi))
                if kind == "binlog" and owner == session:
                    own_binlog.append((lo, hi))
    states = {k: "definite" if definite[k] else "possibleOnly" if possible[k] else "none" for k in GROUPS}
    return states, union_ms(core), union_ms(own_binlog)


def link_requests(report, clock, files):
    meta = report["commitFileOverlap"]
    calls = meta["commitSpans"]
    api = [r for r in report["apiRequestTiming"]["rows"] if r["window"] == "MIXED"]
    assert calls and len(calls) == len(api)
    sorted_files = sorted(files, key=lambda event: event[1])
    ends = [e[1] for e in sorted_files]
    longest = max(e[1]-e[0] for e in files)
    last = 0
    linked = []
    for ordinal, (span, row) in enumerate(zip(calls, api), 1):
        a, b, session, failed = span
        ms = (b - a) / NS_PER_MS
        assert session > 0 and failed == 0 and last < a < b
        assert row["parts"]["COMMIT"]["count"] == 1 and isclose(ms, row["parts"]["COMMIT"]["millis"], abs_tol=1e-6, rel_tol=0)
        offset = (a - meta["scheduledNanos"]) / NS_PER_MS
        servlet = row["startAfterMillis"] - report["apiRequestTiming"]["drainStartAfterMillis"]
        assert servlet - 0.001 <= offset <= offset + ms <= servlet + row["serverMillis"] + 0.001
        start, end = timer_bounds(clock, a), timer_bounds(clock, b)
        low, high = bisect_right(ends, start[0]), bisect_left(ends, end[1] + longest)
        states, lower, own = overlaps(start, end, sorted_files[low:high], session)
        linked.append(dict(probe=ordinal, commitStartAfterScheduleMs=offset, clientMs=row["clientMillis"], commitMs=ms,
                           startBracketMs=(start[1]-start[0])/PS_PER_MS, endBracketMs=(end[1]-end[0])/PS_PER_MS,
                           overlap=states, unionOverlapAtLeastMs=lower, sameSessionBinlogAtLeastMs=own))
        last = b
    return linked, api


def group(rows):
    return dict(requests=len(rows),
                overlap={key:{s:sum(r["overlap"][key] == s for r in rows) for s in STATES} for key in GROUPS},
                commitTotalMs=sum(r["commitMs"] for r in rows),
                startBracketP95Ms=p95([r["startBracketMs"] for r in rows]) if rows else None,
                endBracketP95Ms=p95([r["endBracketMs"] for r in rows]) if rows else None,
                unionOverlapAtLeastMs=sum(r["unionOverlapAtLeastMs"] for r in rows),
                sameSessionBinlogAtLeastMs=sum(r["sameSessionBinlogAtLeastMs"] for r in rows))


def witness(report, clock, files, probe):
    """Locate a concrete event for each log file in the slowest linked probe."""
    before, after, timers = clock
    meta = report["commitFileOverlap"]
    start, end, session, _ = meta["commitSpans"][probe["probe"] - 1]
    inner_start = timer_bounds(clock, start)[1]
    inner_end = timer_bounds(clock, end)[0]

    def local_range(timer):
        i = bisect_left(timers, timer)
        if i >= len(timers) or (i == 0 and timer < timers[0]):
            return None
        earlier = i if timer == timers[i] else i - 1
        return [(n-meta["scheduledNanos"])/NS_PER_MS for n in (before[earlier], after[i])]

    examples = {}
    for a, b, kind, owner in files:
        if a >= b or a >= inner_end or b <= inner_start:
            continue
        common = max(0, min(b, inner_end) - max(a, inner_start)) / PS_PER_MS
        if kind in examples and examples[kind]["overlapAtLeastMs"] >= common:
            continue
        examples[kind] = dict(syncMs=(b-a)/PS_PER_MS, overlapAtLeastMs=common, sameSession=owner == session,
                              background=owner == 0, startAfterScheduleRangeMs=local_range(a),
                              endAfterScheduleRangeMs=local_range(b))
    return dict(probe=probe["probe"], commitStartAfterScheduleMs=probe["commitStartAfterScheduleMs"],
                commitMs=probe["commitMs"], files=examples)


def at_junit_cutoff(case, report, raw):
    """A snapshot taken during JUnit cleanup can reconcile deliveries without passing the test."""
    finish = read(case / "finish.json")
    console = (case / "console.log").read_text()
    assert finish["exitCode"] != 0 and not finish["oomKilled"]
    assert "timed out after 10 minutes" in console and re.search(r"\[\s*1 tests failed\s*\]", console)
    proof = raw.parent / "retry-evidence.json"
    e = read(proof)
    assert e == report["retryEvidence"] and not e["captureErrors"]
    samples = [row["clientMillis"] for row in report["apiRequestTiming"]["rows"] if row["window"] == "MIXED"]
    measured = report["targets"]
    assert measured == 100_000 and e["acceptanceMillis"]["p95Target"] == 95_000
    assert not report["apiRequestTiming"]["pending"] and len(samples) == e["mixedApiMillis"]["count"]
    assert isclose(p95(samples), e["mixedApiMillis"]["p95"], abs_tol=0.001, rel_tol=0)
    warm, live = sum(report["warmTargetsByAssignedConsumer"].values()), len(samples) + 50
    assert warm == 2400
    campaign, realtime = reconcile(e, measured, warm, live, request_partitions=4)
    offsets = e["campaignOffsets"] + e["realtimeOffsets"]
    assert len(offsets) == 19 and all(o["committed"] == o["end"] for o in offsets)
    times = {k:e["acceptanceMillis"][k] for k in ("first", "p95", "last")}
    assert 0 < times["first"] <= times["p95"] <= times["last"]
    db, mock = e["deliveries"], e["mockStats"]
    last_ok, api_ok = times["last"] <= LAST_MS, p95(samples) <= API_P95_MS
    return dict(status="junitTimedOutWithReconciledSnapshot", junit=dict(passed=0, failed=1, skipped=0),
                scheduledUtc=report["scheduledAtUtc"], exitCode=finish["exitCode"], acceptanceMs=times,
                acceptedPerSecond=measured*1000/times["last"], mixedRealtimeApi=e["mixedApiMillis"],
                meetsLastAcceptance=last_ok, meetsRealtimeP95=api_ok, meetsBoth=last_ok and api_ok,
                campaignAccepted=e["httpAudit"]["uniqueCampaign"], warmAccepted=warm, realtimeAccepted=live,
                attempts=db["attempts"], matchedReceipts=db["matchedReceipts"], missingCampaignAcceptances=measured-e["httpAudit"]["uniqueCampaign"],
                extraStoredAcceptances=mock["storedAcceptances"]-db["matchedReceipts"], idempotencyReplays=mock["idempotencyReplays"],
                endLag=0, dlq=campaign["dlq"]+realtime["dlq"], partitionsChecked=len(offsets),
                matchedOutbox=e["events"]["distinctMatched"], kafkaReplays=e["events"]["repeatedEvents"],
                rawReportSha256=sha256(raw.read_bytes()).hexdigest(), checkpointSha256=sha256(proof.read_bytes()).hexdigest())


def check_options(flags, peer_flags, reference):
    timeout, = (v for v in flags if v.startswith(JUNIT))
    assert timeout in (JUNIT+"10m", JUNIT+"20m")
    for options, expected in ((flags, reference["flags"]), (peer_flags, reference["peerFlags"])):
        assert options.count(FLAG) == 1
        assert [JUNIT+"10m" if v == timeout else v for v in options if v != FLAG] == expected
    return timeout.removeprefix(JUNIT)


def summarize(directory, runtime, reference, base):
    if not __debug__:
        raise RuntimeError("Verification requires assertions")
    previous = read(reference)
    assert binary_manifest(base) == previous["runtime"]
    current = binary_manifest(runtime)
    assert current["lib"] == previous["runtime"]["lib"]
    source, compiled = base/"classes", runtime/"classes"
    originals = {p.relative_to(source) for p in source.rglob("*") if p.is_file()}
    candidates = {p.relative_to(compiled) for p in compiled.rglob("*") if p.is_file()}
    assert originals <= candidates
    changed = sorted(str(p) for p in candidates if p not in originals or (source/p).read_bytes() != (compiled/p).read_bytes())
    case, = directory.glob("01-*")
    raw, = (case / "reports").rglob("result.json")
    report, launch = read(raw), read(case / "launch.json")
    expected = previous["conditions"]
    timeout = check_options(launch["flags"], launch["peerExperimentFlags"], expected)
    allowed = {"DeliveryTiming", "CampaignDeliveryPilotTest", "CampaignCommitSync"}
    if timeout == "20m":
        allowed.add("IsolatedCampaignMock")
    assert all(Path(p).parent.as_posix() == "dev/jinhyeon/notificationlab/campaign/batch" for p in changed)
    assert {Path(p).stem.split("$")[0] for p in changed} == allowed
    if report.get("failureType") == "InterruptedException" and report["result"] == "FAIL":
        assert timeout == "10m"
        assert read(directory/"environment.json") == expected["environment"]
        for field, key in (("sharedCpuConfiguration","sharedCpu"), ("redisQuotaPolicy","redisQuotaPolicy"),
                           ("mysqlDurability","mysqlDurability"), ("campaignPartitionRouting","routing"),
                           ("realtimeProbeSpacingAfterResponseMs","probeSpacingMs"), ("java","java")):
            assert report[field] == expected[key]
        assert read(case/"mock-memory-limits.json") == {"memory.max":str(384*2**20), "memory.swap.max":str(384*2**20)}
        assert (report["campaignRequestPartitions"], report["totalCampaignConsumers"]) == (4,4)
        workload = at_junit_cutoff(case, report, raw)
    else:
        settings, workload = trial(directory, runtime, 384)
        assert all(settings[k] == v for k,v in expected.items() if k not in ("flags","peerFlags"))
    result = dict(referenceSha256=sha256(reference.read_bytes()).hexdigest(), runtime=current,
                  changedClasses=changed, instrumentationFlag=FLAG, junitLimit=timeout, workload=workload)
    if workload["status"] == "interrupted":
        return result
    workload["extraAttempts"] = workload["attempts"] - workload["matchedReceipts"]
    workload["retryErrors"] = dict(Counter(attempt["errorCode"] for target in report["retryEvidence"]["deliveries"]["multiAttemptTargets"]
                                          for attempt in target["history"][:-1]))
    assert sum(workload["retryErrors"].values()) == workload["extraAttempts"]
    meta = report["commitFileOverlap"]
    anchors, files, info = read_trace(raw.parent / "commit-file-overlap.bin", meta)
    clock = tuple(zip(*anchors))
    linked, api = link_requests(report, clock, files)
    slow = [r for r in linked if r["clientMs"] > API_P95_MS]
    dominated = [r for r in slow if 2*r["commitMs"] > r["clientMs"]]
    attribution = slow_api(api)
    assert attribution["jdbcCommit"] == len(dominated) and sum(attribution.values()) == len(slow)
    info.update(clockRule="ordered markers on the coordinator monotonic clock; no interpolation",
                mixedApi=group(linked), atMost50Ms=group([r for r in linked if r["clientMs"] <= API_P95_MS]),
                over50Ms=group(slow), over50MsCommitMajority=group(dominated),
                slowApiMajority=attribution, jdbcCommitP95Ms=p95([r["commitMs"] for r in linked]),
                slowestCommitProbes=sorted(linked, key=lambda r:r["commitMs"], reverse=True)[:5],
                slowestCommitWitness=witness(report, clock, files, max(linked, key=lambda r: r["commitMs"])))
    result["commitFileOverlap"] = info
    return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("directory", "runtime", "reference", "base", "output"):
        parser.add_argument(name, type=Path)
    parser.add_argument("--first-attempt", nargs=2, type=Path, metavar=("DIRECTORY", "RUNTIME"),
                        help="Include the independently checked snapshot from the original ten-minute JUnit cutoff")
    args = parser.parse_args()
    data = summarize(args.directory, args.runtime, args.reference, args.base)
    if args.first_attempt:
        first = summarize(*args.first_attempt, args.reference, args.base)
        assert first["workload"]["status"] == "junitTimedOutWithReconciledSnapshot"
        data["firstAttempt"] = first
    args.output.write_text(json.dumps(data, indent=2, allow_nan=False) + "\n")
