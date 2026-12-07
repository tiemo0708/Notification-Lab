"""Attribute one direct HTTP call to the marked receipt group and its actual H2 file forces."""
from hashlib import sha256
import json

from .summarize_worker_window import MS, epoch_ns


def stamp(value):
    return epoch_ns(value) if value is not None else None


def intersections(left, right):
    return [(max(a, c), min(b, d)) for a, b in left for c, d in right if max(a, c) < min(b, d)]


def union_ms(intervals):
    total = 0
    previous = None
    for a, b in sorted(intervals):
        total += max(0, b - (max(a, previous) if previous is not None else a))
        previous = b if previous is None else max(previous, b)
    return total / MS


def write_evidence(group, h2, call, blocked, snapshot, thread):
    start = stamp(group["writeUtc"])
    writer = group["writerThread"]
    assert group["sequence"] > 0 and 1 <= group["size"] <= 5
    assert start is None or writer is not None
    end = stamp(group["durableUtc"]) or snapshot
    checkpoint = stamp(group["checkpointUtc"])
    assert checkpoint is None or start <= checkpoint <= end
    assert group["durableUtc"] is None or checkpoint is not None
    writing = [(start, end)] if start is not None else []
    forces = [(a, b) for a, b, t in h2 if t == writer]
    physical = intersections(intersections(forces, writing), call)
    checkpoint_forces = intersections(physical, [(checkpoint, end)]) if checkpoint is not None else []
    return dict(sequence=group["sequence"], size=group["size"], writerIsRequest=writer == thread if writer else None,
                durableObserved=group["durableUtc"] is not None, writeInCallMs=union_ms(intersections(writing, call)),
                fileForceInCallMs=union_ms(physical), checkpointFileForceInCallMs=union_ms(checkpoint_forces),
                fileForceWhileRequestWaitedMs=union_ms(intersections(physical, blocked)))


def analyze_wait(request, h2):
    trace = request.get("receiptWait")
    if trace is None:
        return dict(matchedReceiptTrace=False)
    start, cutoff = (epoch_ns(request[k]) for k in ("startedUtc", "cutoffUtc"))
    snapshot = epoch_ns(trace["snapshotUtc"])
    assert start < cutoff <= snapshot
    call = [(start, cutoff)]
    thread = request["serverThread"]
    entered, exited = stamp(request["serverEnteredUtc"]), stamp(request["serverExitedUtc"])
    attempt, acquired, joined, released = [stamp(trace[k]) for k in ("tryingUtc", "acquiredUtc", "joinedUtc", "releasedUtc")]
    group = trace["ownGroup"]
    assert (joined is None) == (group is None) and (attempt is not None or acquired is None)
    write, checkpoint, durable = [stamp(group[k]) if group else None for k in ("writeUtc", "checkpointUtc", "durableUtc")]
    order = [x for x in (entered, attempt, acquired, joined, write, checkpoint, durable, released, exited) if x is not None]
    assert order == sorted(order), "Receipt lifecycle timestamps out of order"
    assert released is None or durable is not None
    # A timed wait includes returning to the Java caller after reacquiring the store monitor.
    waits = [(epoch_ns(a), stamp(b) or snapshot) for a, b in trace["waits"]]
    assert 0 <= len(waits) == min(32, trace["waitCount"])
    assert all(entered <= a <= b <= (exited or snapshot) for a, b in waits)
    assert all(b <= c for (_, b), (c, _) in zip(waits, waits[1:]))
    initial = [(attempt, acquired or snapshot)] if attempt is not None else []
    foreign = [write_evidence(g, h2, call, initial + waits, snapshot, thread) for g in trace["foreignWritesDuringWait"]]
    seqs = [g["sequence"] for g in foreign]
    assert len(seqs) == len(set(seqs)) and (not group or group["sequence"] not in seqs)
    phases = {}
    def phase(name, a, b):
        phases[name] = union_ms(intersections([(a, b or snapshot)], call)) if a is not None else None
    phase("clientToServlet", start, entered)
    phase("servletToStore", entered, attempt or exited)
    phase("initialMonitor", attempt, acquired)
    phase("insideStoreBeforeJoin", acquired, joined or exited)
    phase("collection", joined, write)
    phase("writeBeforeCheckpoint", write, checkpoint)
    phase("checkpoint", checkpoint, durable)
    phase("durableToReturn", durable, released)
    phase("afterStoreReturn", released, exited)
    phase("afterServletExit", exited, cutoff)
    assert abs(sum(v for v in phases.values() if v is not None) - (cutoff-start)/MS) < 1e-5
    return dict(matchedReceiptTrace=True, phasesInCallMs=phases, objectWaitCount=trace["waitCount"],
                objectWaitComplete=all(b is not None for _, b in trace["waits"]) and trace["waitCount"] == len(waits),
                objectWaitInCallMs=union_ms(intersections(waits, call)), foreignHistoryCovered=trace["foreignHistoryCovered"],
                ownGroup=write_evidence(group, h2, call, waits, snapshot, thread) if group else None, foreignGroups=foreign)


def verify_store_control(path):
    raw = path.read_bytes()
    data = json.loads(raw)
    follower, writer, outside = data["completedRequests"]
    gate = [(stamp(data["gateStartUtc"]), stamp(data["gateReleaseUtc"]))]
    group = follower["ownGroup"]
    assert group == writer["ownGroup"] and group["size"] == 2 and outside["ownGroup"]["size"] == 1
    assert group["sequence"] != outside["ownGroup"]["sequence"]
    assert data["duringWait"]["ownGroup"]["durableUtc"] is None and data["beforeMonitor"]["acquiredUtc"] is None
    blocker, = data["beforeMonitor"]["foreignWritesDuringWait"]
    assert blocker["sequence"] == group["sequence"] and blocker["writerThread"] == group["writerThread"]
    assert stamp(group["checkpointUtc"]) <= gate[0][0] < gate[0][1] <= stamp(group["durableUtc"])
    member_waits = [(stamp(a), stamp(b)) for a, b in follower["waits"]]
    initial = [(stamp(outside["tryingUtc"]), stamp(outside["acquiredUtc"]))]
    assert union_ms(intersections(gate, member_waits)) == union_ms(intersections(gate, initial)) == union_ms(gate)
    assert data["matchingReopenedReceipts"] == data["replays"] == 3 and data["matchingWarmReceipt"] == 1
    client = {}
    sql = [(stamp(group["checkpointUtc"]), stamp(group["durableUtc"]))]
    for role, q, stage in zip(("member", "writer", "nextCaller"), data["clients"], (member_waits, sql, initial), strict=True):
        window = [(stamp(q["startedUtc"]), stamp(q["cutoffUtc"]))]
        assert q["errorCode"] == "HTTP_UNKNOWN_TIMEOUT" and window[0][1] <= gate[0][1]
        assert (q["serverThread"] == group["writerThread"]) == (role == "writer")
        client[role] = dict(startedUtc=q["startedUtc"], cutoffUtc=q["cutoffUtc"], serverThread=q["serverThread"],
                            elapsedMs=q["elapsedNs"]/MS, inObservedStageMs=union_ms(intersections(stage, window)))
    return dict(rawSha256=sha256(raw).hexdigest(), gatedCheckpointMs=union_ms(gate),
                followerWaitMs=union_ms(member_waits), nextCallerMonitorMs=union_ms(initial),
                sameGroupSize=group["size"], subsequentGroupSize=outside["ownGroup"]["size"], clients=client,
                evidence=dict(group=group, gateUtc=[data["gateStartUtc"], data["gateReleaseUtc"]],
                              memberWaitsUtc=follower["waits"], nextCallerMonitorUtc=[outside["tryingUtc"], outside["acquiredUtc"]]),
                idempotentReplays=3, matchingMeasuredReopenedReceipts=3, matchingWarmReopenedReceipts=1)
