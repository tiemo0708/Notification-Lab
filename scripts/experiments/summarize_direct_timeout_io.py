"""Verify a local direct-HTTP cutoff against JFR events, MySQL wait-clock brackets and Linux diskstats."""
import argparse
from bisect import bisect_left
from hashlib import sha256
import json
from pathlib import Path

from .compare_direct_worker_mysql import worker_commits
from .compare_direct_receipt_storage import check_storage
from .direct_receipt_wait import analyze_wait, verify_store_control
from .summarize_direct_receipt_groups import TARGETS, WARM, summarize
from .summarize_direct_resource_waits import interrupted, resources
from .summarize_worker_window import MS, epoch_ns


def bounds(rows):
    brackets = [(epoch_ns(r["beforeUtc"]), epoch_ns(r["afterUtc"])) for r in rows]
    assert len(brackets) >= 2 and all(a <= b for a, b in brackets)
    assert all(b < c for (_, b), (c, _) in zip(brackets, brackets[1:])), "Non-monotonic observation clock"
    return brackets


def times(values):
    return dict(count=len(values), sumMs=sum(values) / MS, maxMs=max(values) / MS if values else None)


def centered(rows):
    return [(a + b) // 2 for a, b in rows]


def sample_span(brackets, first, last):
    ids = [i for i in range(1, len(brackets)) if brackets[i-1][0] >= first and brackets[i][1] <= last]
    centers = centered(brackets)
    elapsed = sum(centers[i] - centers[i - 1] for i in ids)
    return ids, elapsed / MS


def coverage_bounds(brackets, ids):
    if not ids:
        return [0, 0]
    a, b = brackets[ids[0]-1], brackets[ids[-1]]
    return [(b[0]-a[1])/MS, (b[1]-a[0])/MS]


def mysql_bins(raw, marks):
    ends = [a["timerEndPs"] for a in marks]
    assert all(a < b for a, b in zip(ends, ends[1:]))
    bins = {name: [[] for _ in marks] for name in ("innodb_log_file", "binlog")}
    assert set(raw) == set(bins)
    for name, events in raw.items():
        for start, end, wait in events:
            assert ends[0] < end <= ends[-1] and start <= end and wait >= 0
            bins[name][bisect_left(ends, end)].append(wait / 1000)  # Performance Schema picoseconds to ns.
    return bins


def timed_mysql_spans(raw, marks, clock):
    # Each MySQL SLEEP wait ended somewhere between the two client wall-clock reads.
    # Ordered wait timers bound event endpoints without assuming the server clock equals UTC.
    ends = [a["timerEndPs"] for a in marks]
    def bracket(t):
        i = bisect_left(ends, t)
        if i == len(ends):
            raise ValueError("Event outside MySQL clock observations")
        if ends[i] == t:
            return clock[i]
        return (clock[i - 1][0] if i else 0), clock[i][1]
    return {k: [(bracket(a), bracket(b), wait / 1000) for a, b, wait in events] for k, events in raw.items()}


def longest_force_overlap(first, last, h2, mysql, servlet_thread):
    candidates = [(min(last,b)-max(first,a), a,b,t) for a,b,t in h2 if max(first,a) < min(last,b)]
    if not candidates:
        return None
    overlap, start, end, thread = max(candidates)
    left, right = max(first,start), min(last,end)
    selected = {}
    for name, events in mysql.items():
        # Use the latest possible start and earliest possible end for a conservative common interval.
        certain = [(max(left,a[1]), min(right,b[0]), wait) for a,b,wait in events
                   if max(left,a[1]) < min(right,b[0])]
        if certain:
            selected[name] = max(certain, key=lambda item: item[1]-item[0])
    common = 0
    if len(selected) == len(mysql):
        common = max(0, min(t[1] for t in selected.values()) - max(t[0] for t in selected.values()))
    return dict(durationMs=(end-start)/MS, overlapMs=overlap/MS, startAfterCallStartMs=(start-first)/MS,
                endAfterCutoffMs=(end-last)/MS, sameServletThread=thread == servlet_thread,
                mysql={k:dict(overlapAtLeastMs=(b-a)/MS, fullWaitMs=wait/MS) for k,(a,b,wait) in selected.items()},
                commonWithBothLogsAtLeastMs=common/MS)


def period(first, last, h2, thread, disk, disk_bounds, clock, bins, fields, *, servlet=None, mysql_spans=None):
    assert first < last
    completed = [b-a for a, b, _ in h2 if first < b <= last]
    overlaps = [(min(last, b)-max(first, a), t) for a, b, t in h2 if a < last and b > first]
    left, right = (max(first, servlet[0]), min(last, servlet[1])) if servlet else (first, last)
    same_call = [min(right, b)-max(left, a) for a,b,t in h2 if t == thread and max(left,a) < min(right,b)]
    h2_stats = dict(completed=times(completed), overlapping=times([n for n, _ in overlaps]),
                    sameServletThreadOverlap=times(same_call))
    intervals, observed = sample_span(clock, first, last)
    possible = [i for i in range(1, len(clock)) if clock[i-1][0] < last and clock[i][1] > first]
    mysql = {k: dict(completedInside=times([v for i in intervals for v in rows[i]]),
                     possiblyInside=times([v for i in possible for v in rows[i]])) for k, rows in bins.items()}
    for name, events in (mysql_spans or {}).items():
        mysql[name]["possiblyOverlapping"] = times([wait for a,b,wait in events if a[0] < last and b[1] > first])
        mysql[name]["certainlySpanningWindow"] = sum(a[1] <= first and b[0] >= last for a,b,_ in events)
    ids, elapsed = sample_span(disk_bounds, first, last)
    devices = {}
    for device in disk[0]["devices"]:
        totals = {}
        for j, key in enumerate(fields):
            if key == "inFlight":
                continue
            deltas = []
            for i in ids:
                a, b = (disk[k]["devices"][device][j] for k in (i-1, i))
                if a is not None and b is not None:
                    assert b >= a, "Block counter reset"
                    deltas.append(b - a)
            totals[key] = sum(deltas) if deltas and len(deltas) == len(ids) else None
        flight = fields.index("inFlight")
        samples = {k for i in ids for k in (i-1, i)}
        totals["sampledPeakInFlight"] = max((disk[k]["devices"][device][flight] for k in samples), default=None)
        for key, source, factor in (("busyPercent", "busyMs", 100), ("meanOutstanding", "weightedIoMs", 1)):
            totals[key] = factor * totals[source] / elapsed if elapsed and totals[source] is not None else None
        devices[device] = totals
    return dict(durationMs=(last-first)/MS, h2=h2_stats, mysqlCoveredMs=observed,
                mysqlCoverageBoundsMs=coverage_bounds(clock, intervals), mysqlIntervals=len(intervals),
                mysql=mysql, diskCoveredMs=elapsed, diskCoverageBoundsMs=coverage_bounds(disk_bounds, ids),
                diskIntervals=len(ids), devices=devices)


def analyze(directory, reference):
    if not __debug__:
        raise ValueError("Verification requires assertions")
    raw = (directory / "direct-io-tail.json").read_bytes()
    data = json.loads(raw)
    launch = json.loads((directory / "launch.json").read_bytes())
    finish = json.loads((directory / "finish.json").read_bytes())
    storage = json.loads((directory / "storage.json").read_bytes())
    config = launch["timeoutIo"]
    assert launch["localUnixSocket"] and storage["layout"] == launch["receiptStorage"] == "layer"
    check_storage(storage, "layer")
    previous = json.loads(reference.read_bytes())
    assert launch["runtime"] == previous["runtime"]
    images = previous["conditions"]["environment"]["imageIds"]
    assert launch["imageId"] == images["app"] and launch["workerMysql"]["imageId"] == images["mysql"]
    assert config["responseTimeoutMs"] == 1000 and config["sampleMs"] == data["samplePeriodMs"] == 200
    assert not data["sourceErrors"], data["sourceErrors"]
    assert data["mysqlRetainedBefore"] == data["mysqlRetainedAfter"] == 2
    assert data["jfrLostBytes"] == 0 and 0 < data["jfrBytes"] < 24 * 2**20
    start, first, cutoff, observed = (epoch_ns(data[k]) for k in ("measuredStartUtc", "windowStartUtc", "cutoffUtc", "observedUntilUtc"))
    assert start <= first < cutoff < observed and first == max(start, cutoff - config["lookbackMs"] * MS)
    disk, marks = data["disk"], data["mysqlClock"]
    disk_bounds, clock = bounds(disk), bounds(marks)
    assert set(data["roleDevices"]) == {"mock", "mysql"} and all(data["roleDevices"].values())
    devices = set().union(*data["roleDevices"].values())
    assert all(set(r["devices"]) == devices for r in disk)
    for brackets in (disk_bounds, clock):
        assert brackets[0][1] <= cutoff and brackets[-1][0] >= cutoff
    h2 = [(epoch_ns(a), epoch_ns(b), t) for a,b,t in data["h2FileForces"]]
    assert all(a <= b and a <= observed and b >= first for a,b,_ in h2)
    bins = mysql_bins(data["mysqlSyncs"], marks)
    spans = timed_mysql_spans(data["mysqlSyncs"], marks, clock)
    request = data["request"]
    thread = request.get("serverThread")
    servlet = None
    if "serverEnteredUtc" in request:
        servlet = (epoch_ns(request["serverEnteredUtc"]),
                   epoch_ns(request["serverExitedUtc"]) if request["serverExitedUtc"] else observed)
    def stats(a,b):
        return period(a, b, h2, thread, disk, disk_bounds, clock, bins, data["diskFields"],
                      servlet=servlet, mysql_spans=spans)
    result = dict(reason=data["reason"], launch=launch, storage=storage, finish=finish, rawSha256=sha256(raw).hexdigest(),
                  cutoffUtc=data["cutoffUtc"], measuredStartUtc=data["measuredStartUtc"], observedUntilUtc=data["observedUntilUtc"],
                  jfrLostBytes=data["jfrLostBytes"], roleDevices=data["roleDevices"], request=request,
                  oldestAndNewestMysqlMarkersRetained=True, mysqlClockBrackets=len(clock), diskSamples=len(disk))
    result["maxClockBracketMs"] = max(b-a for a,b in clock) / MS
    result["maxSampleGapMs"] = {name: max(b-a for a,b in zip(centers,centers[1:]))/MS
                                for name, centers in (("disk",centered(disk_bounds)), ("mysql",centered(clock)))}
    result["lastSeconds"] = [dict(toCutoffMs=(cutoff-b)/MS, **stats(max(first,b-1000*MS), b))
                             for b in reversed(range(cutoff, first, -1000 * MS))]
    if data["reason"] == "interrupted":
        partial = interrupted(directory)
        cp = partial["cutoff"]
        assert cp["cutoffUtc"] == data["cutoffUtc"] == request["cutoffUtc"] and partial["finalReconciliation"] is False
        assert request["code"] in {code for codes in partial["errorsByClient"].values() for code in codes}
        began = epoch_ns(request["startedUtc"])
        assert began < cutoff and request["elapsedNs"] > 0
        result["uncapturedCallPrefixMs"] = max(0, first-began)/MS
        result["callWindow"] = stats(max(first, began), cutoff)
        result["longestH2Overlap"] = longest_force_overlap(began, cutoff, h2, spans, thread)
        result["clientWallMinusMonotonicMs"] = (cutoff - began - request["elapsedNs"]) / MS
        if "serverEnteredUtc" in request:
            entered = epoch_ns(request["serverEnteredUtc"])
            result["serverEntryAfterClientStartMs"] = (entered-began)/MS
            exited = request["serverExitedUtc"]
            result["serverExitAfterCutoffMs"] = (epoch_ns(exited)-cutoff)/MS if exited else None
        result["partial"] = partial
        if "receiptWait" in launch:
            result["receiptWait"] = analyze_wait(request, h2)
        if config["injected"]:
            assert request["matchesDelayedKey"] and request["code"] == "HTTP_UNKNOWN_TIMEOUT"
            assert request["targetAcceptedReplies"] == 1 and request["firstReplyHeldMs"] >= request["plannedDelayMs"] == 2000
    else:
        assert data["reason"] == "completed" and not request and not config["injected"]
        run = summarize(directory, reference, mysql_load=True)
        assert abs((cutoff-start)/MS - run["acceptanceMs"]["last"]) < 1e-6
        io = resources(directory, run, True)
        db, _ = worker_commits(directory, run, reference)
        assert db["matchedWarm"] == WARM and db["matchedCampaign"] == TARGETS
        result["completed"] = dict(acceptanceMs=run["acceptanceMs"], rate=run["directPerSecond"],
                                   httpAudit=run["httpAudit"], reopenedStore=run["reopenedStore"], db=db,
                                   receiptTraceSha256=run["receiptTraceSha256"], rankIoSha256=io["fileIoSha256"])
        if "receiptWait" in launch:
            result["completed"]["slowestReceiptStages"] = run["slowestReceiptStages"]
    return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("reference", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("trials", nargs="+", type=Path)
    parser.add_argument("--store-control", type=Path, help="Verify the independent blocked-checkpoint control")
    args = parser.parse_args()
    trials = {}
    baseline = last_finish = None
    for directory in args.trials:
        trial = analyze(directory, args.reference)
        fixed = dict(trial["launch"])
        started = epoch_ns(fixed.pop("startedUtc"))
        fixed["timeoutIo"] = {k:v for k,v in fixed["timeoutIo"].items() if k != "injected"}
        if baseline is not None:
            assert fixed == baseline and started >= last_finish
        assert directory.name not in trials
        trials[directory.name] = trial
        baseline, last_finish = fixed, epoch_ns(trial["finish"]["finishedUtc"])
    output = dict(reference=args.reference.name, referenceSha256=sha256(args.reference.read_bytes()).hexdigest(), trials=trials)
    if args.store_control:
        output["receiptStoreControl"] = verify_store_control(args.store_control)
    args.output.write_text(json.dumps(output, indent=2, allow_nan=False) + "\n")
