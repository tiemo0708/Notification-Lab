"""Reconcile full-path 100k trials and match the slowest Mock servlet calls to durable receipt groups."""
import argparse
from collections import Counter, defaultdict
from hashlib import sha256
import json
from pathlib import Path

from .compare_campaign_mock_memory import API_P95_MS, LAST_MS, trial
from .compare_campaign_receipt_sync import sync_counts
from .compare_receipt_group_timing import GROUP, HEADER, MEMBER, compare_tail, read_groups, timing
from .direct_receipt_wait import analyze_wait, intersections, stamp, union_ms, verify_store_control
from .summarize_campaign_processes import binary_manifest, read
from .summarize_worker_window import MS, epoch_ns

FLAG = "-Dcampaign.delivery.slowReceipts=true"


def changed_mock_classes(baseline, traced):
    def classes(runtime):
        root = runtime / "classes"
        return {p.relative_to(root): sha256(p.read_bytes()).digest() for p in root.rglob("*.class")}
    base, current = classes(baseline), classes(traced)
    assert base.keys() <= current.keys()
    changed = sorted(str(p) for p in current if current[p] != base.get(p))
    allowed = {
        "dev/jinhyeon/notificationmock/MockPushEndpoint", "dev/jinhyeon/notificationmock/MockAcceptanceStore",
        "dev/jinhyeon/notificationlab/campaign/batch/IsolatedCampaignMock",
        *("dev/jinhyeon/notificationlab/experiments/" + n for n in ("ReceiptGroupTiming", "DirectReceiptWait", "SlowCampaignRequests")),
    }
    assert {p.removesuffix(".class").split("$")[0] for p in changed} == allowed
    return changed


def inspect_requests(raw, data, counts, proof):
    receipts, live, _ = read_groups(data, 5, counts)
    assert raw["unclassified"] == 0 and not raw["activeAtSnapshot"]
    assert len(receipts) == proof["measured"] and live == proof["mixedRealtimeApi"]["count"]
    assert len(receipts) <= raw["campaignHttp202"] <= raw["campaignAttempts"]
    assert live <= raw["mixedAttempts"]
    measured_attempts = sum(w["providerCalls"] for w in proof["measuredWorkByProcess"].values())
    assert raw["campaignAttempts"] <= measured_attempts
    requests = proof["mockStats"]["requests"]
    assert raw["campaignAttempts"] + raw["mixedAttempts"] <= requests - counts["preCampaignReceipts"]
    if proof["deliveries"]["attempts"] == proof["deliveries"]["matchedReceipts"]:
        assert raw["campaignAttempts"] == raw["campaignHttp202"] == len(receipts) and raw["mixedAttempts"] == live

    ranks = defaultdict(set)
    for rank, receipt in enumerate(receipts, 1):
        ranks[receipt.accepted].add((receipt.group_index + 1, rank))
    sizes = []
    offset = HEADER.size
    for _ in range(counts["checkpointSyncs"]):
        size, _, _ = GROUP.unpack_from(data, offset)
        sizes.append(size)
        offset += GROUP.size + size * MEMBER.size
    assert offset == len(data)

    samples = raw["slowest"]
    assert len(samples) == min(raw["limit"], raw["campaignAttempts"]) and raw["limit"] == 10
    assert [s["elapsedNs"] for s in samples] == sorted((s["elapsedNs"] for s in samples), reverse=True)
    rows = []
    for sample in samples:
        begin, end = sample["serverEnteredUtc"], sample["serverExitedUtc"]
        # Use the actual server interval for both endpoints. Physical file operations are not traced in this trial.
        stages = analyze_wait(dict(sample, startedUtc=begin, cutoffUtc=end), [])
        wait = sample["receiptWait"]
        phases = {k: v for k, v in stages["phasesInCallMs"].items() if v is not None
                  and k not in ("clientToServlet", "afterServletExit")}
        own = wait["ownGroup"]
        rank = None
        if own is not None:
            assert own["size"] == sizes[own["sequence"] - 1] and own["durableUtc"] is not None
            matching = [n for group, n in ranks[stamp(sample["acceptedUtc"])] if group == own["sequence"]]
            assert len(matching) == 1, "The HTTP audit timestamp and receipt group must match the same member"
            rank, = matching
        blocked = [(stamp(a), stamp(b)) for a, b in wait["waits"]]
        if wait["tryingUtc"] is not None and wait["acquiredUtc"] is not None:
            blocked.append((stamp(wait["tryingUtc"]), stamp(wait["acquiredUtc"])))
        writes = []
        for foreign in wait["foreignWritesDuringWait"]:
            assert 1 <= foreign["sequence"] <= len(sizes) and foreign["size"] == sizes[foreign["sequence"] - 1]
            writes.append((stamp(foreign["writeUtc"]), stamp(foreign["durableUtc"]) or stamp(wait["snapshotUtc"])))
        rows.append(dict(servletElapsedMs=sample["elapsedNs"] / MS, status=sample["status"], acceptanceRank=rank,
                         acceptedUtc=sample["acceptedUtc"], phasesMs=phases, longestPhase=max(phases, key=phases.get),
                         ownGroup=own, requestThread=sample["serverThread"], serverEnteredUtc=begin, serverExitedUtc=end,
                         storeBoundariesUtc={k: wait[k] for k in ("tryingUtc", "acquiredUtc", "joinedUtc", "releasedUtc", "snapshotUtc")},
                         objectWaitIntervalsUtc=wait["waits"],
                         objectWaitCount=wait["waitCount"], waitsComplete=stages["objectWaitComplete"],
                         foreignHistoryCovered=wait["foreignHistoryCovered"], foreignGroups=wait["foreignWritesDuringWait"],
                         foreignWriteWhileBlockedMs=union_ms(intersections(blocked, writes))))
    return dict(campaignAttempts=raw["campaignAttempts"], campaignHttp202=raw["campaignHttp202"],
                mixedAttempts=raw["mixedAttempts"], unmatchedRequests=raw["unclassified"],
                dominantPhaseCounts=dict(Counter(r["longestPhase"] for r in rows)), slowest=rows)


def add_receipt_evidence(directory, row, *, traced):
    case, = directory.glob("01-*")
    slow_file = case / "slow-receipts.json"
    if row["status"] == "completed":
        row["receiptSyncBatchSize"] = 5
        row["receiptSync"] = sync_counts(read(case / "receipt-sync.json"), 5, row)
        report = read(next((case / "reports").rglob("result.json")))
        evidence = report["retryEvidence"]
        repeated = evidence["deliveries"]["multiAttemptTargets"]
        row["retryReconciliation"] = dict(
            retriedTargets=len(repeated), sameReceiptTargets=sum(t["receiptMatched"] for t in repeated),
            priorAttemptErrors=dict(Counter(a["errorCode"] for t in repeated for a in t["history"][:-1])),
            finalOutcomes=dict(Counter(t["history"][-1]["outcome"] for t in repeated)),
            repeatedHttp202=evidence["httpAudit"]["duplicates"], extraAttempts=row["attempts"] - row["matchedReceipts"])
        group_trace = timing(case, report, row)
        row["tail"] = compare_tail(dict(row, timing=group_trace))
        row["traceSha256"] = group_trace["receiptTraceSha256"]
        row["windows"] = group_trace["windows"]
        if traced and slow_file.is_file():
            row["requestTrace"] = inspect_requests(read(slow_file), (case / "receipt-groups.bin").read_bytes(),
                                                   row["receiptSync"], read(directory / "summary.json"))
    elif traced and slow_file.is_file():
        row["requestSnapshotAtInterruption"] = read(slow_file)
    if traced:
        if slow_file.is_file():
            row["requestTraceSha256"] = sha256(slow_file.read_bytes()).hexdigest()
        else:
            row["requestCaptureError"] = read(case / "slow-receipts-error.json")


def summarize(root, baseline, prior):
    if not __debug__:
        raise RuntimeError("Enable assertions for evidence verification")
    previous = read(prior)
    base_manifest = binary_manifest(baseline)
    traced_manifest = binary_manifest(root / "runtime")
    assert base_manifest == previous["runtime"] and base_manifest["lib"] == traced_manifest["lib"]
    conditions = None
    rows = []
    variants = [("01-control", baseline), ("02-traced", root / "runtime")]
    if (root / "03-traced-repeat").is_dir():
        variants.append(("03-traced-repeat", root / "runtime-final"))
    for name, runtime in variants:
        directory = root / name
        traced = name != "01-control"
        settings, row = trial(directory, runtime, 768)
        for field in ("flags", "peerFlags"):
            if traced:
                assert settings[field].count(FLAG) == 1
                settings[field].remove(FLAG)
            else:
                assert FLAG not in settings[field]
        if conditions is None:
            conditions = settings
        assert conditions == settings
        if rows:
            assert epoch_ns(rows[-1]["finishedUtc"]) < epoch_ns(row["startedUtc"])
        add_receipt_evidence(directory, row, traced=traced)
        rows.append(row)
    artifact = dict(targetsPerRun=100_000, thresholds=dict(lastAcceptanceMs=LAST_MS, mixedRealtimeP95Ms=API_P95_MS),
                timings="Scheduled instant to unique campaign acceptance. Mixed API POST p95. Slowest requests by elapsed Mock servlet time.",
                conditions=conditions, diagnosticFlag=FLAG, controlRuntime=base_manifest, tracedRuntime=traced_manifest,
                diagnosticClasses=changed_mock_classes(baseline, root / "runtime"),
                priorFile=prior.name, priorSha256=sha256(prior.read_bytes()).hexdigest(), runs=rows)
    control = root / "checkpoint-control/check.json"
    if control.is_file():
        artifact["gatedHttpControl"] = verify_store_control(control)
    if (root / "runtime-final").is_dir():
        final_runtime = binary_manifest(root / "runtime-final")
        assert final_runtime["lib"] == base_manifest["lib"]
        assert changed_mock_classes(baseline, root / "runtime-final") == artifact["diagnosticClasses"]
        artifact["finalRuntime"] = final_runtime
    guard = root / "export-control.log"
    if guard.is_file():
        log = guard.read_text()
        assert "Slow receipt export failed: FileSystemException" in log
        assert "PASS one real 202 and its acceptance time survived" in log
        line, = [line for line in log.splitlines() if line.startswith("CHECKPOINT ")]
        checkpoint = json.loads(line.removeprefix("CHECKPOINT "))
        assert checkpoint["uniqueCampaignAccepted"] == 1 and checkpoint["targets"] == 100_000
        assert epoch_ns(checkpoint["lastAcceptedAtUtc"]) <= epoch_ns(checkpoint["cutoffUtc"])
        artifact["blockedDiagnosticDestination"] = dict(checkpoint=checkpoint, rawSha256=sha256(guard.read_bytes()).hexdigest())
    return artifact


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for arg in ("root", "baseline", "prior", "output"):
        parser.add_argument(arg, type=Path)
    options = parser.parse_args()
    result = summarize(options.root, options.baseline, options.prior)
    options.output.write_text(json.dumps(result, indent=2, allow_nan=False) + "\n")
