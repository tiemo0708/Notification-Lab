"""Verify a scheduled campaign interrupted by a real HTTP client timeout in the local rehearsal."""

import argparse
import csv
import hashlib
import json
from pathlib import Path

from .summarize_campaign_processes import read
from .summarize_worker_window import epoch_ns


def partial_acceptance(report, directory):
    partial = report.get("partialMockAcceptance")
    if partial is None:
        assert "realtimeTimeoutAtUtc" not in report, "Timeout detected without a saved Mock checkpoint"
        return None  # Older evidence has no Mock count or timestamp at interruption.
    assert report["failureType"] == "HttpTimeoutException" and report["result"] == "FAIL"
    assert read(directory / "partial-mock-acceptance.json") == partial
    assert partial["cutoffUtc"] == report["realtimeTimeoutAtUtc"] and partial["targets"] == report["targets"]
    cutoff = epoch_ns(partial["cutoffUtc"])
    count, last = partial["uniqueCampaignAccepted"], partial["lastAcceptedAtUtc"]
    assert 0 <= count <= partial["targets"] and (count == 0) == (last is None)
    if last is not None:
        assert epoch_ns(report["scheduledAtUtc"]) <= epoch_ns(last) <= cutoff
    return partial


def verify_witness(path, partial):
    cutoff = epoch_ns(partial["cutoffUtc"])
    seen = set()
    count = 0
    last = None
    with path.open() as source:
        rows = csv.DictReader(source, delimiter="\t")
        assert rows.fieldnames == ["ordinal", "firstAcceptedAtUtc", "receiptMatched"]
        for row in rows:
            ordinal = int(row["ordinal"])
            assert 1 <= ordinal <= partial["targets"] and ordinal not in seen
            assert row["receiptMatched"] == "true", "No matching unique H2 Mock receipt for this observation"
            seen.add(ordinal)
            stamp = epoch_ns(row["firstAcceptedAtUtc"])
            if stamp <= cutoff:
                count += 1
                last = stamp if last is None else max(last, stamp)
    assert count == partial["uniqueCampaignAccepted"]
    assert last == (epoch_ns(partial["lastAcceptedAtUtc"]) if partial["lastAcceptedAtUtc"] is not None else None)
    return {"matchedReceiptsAtOrBeforeCutoff": count, "observedAfterCutoff": len(seen) - count,
            "witnessSha256": hashlib.sha256(path.read_bytes()).hexdigest()}


def verify(directory):
    if not __debug__:
        raise RuntimeError("Evidence verification requires Python assertions")
    case, = directory.glob("01-*")
    raw, = (case / "reports").rglob("result.json")
    report = read(raw)
    launch, finish, peers = (read(case / name) for name in ("launch.json", "finish.json", "peer-exits.json"))
    key = "-Dcampaign.delivery.reproduceRealtimeTimeout="
    phase, = (f[len(key):].upper() for f in launch["flags"] if f.startswith(key))
    assert phase in ("BASELINE", "MIXED") and report["probeFailure"]["phase"] == phase
    assert report["probeFailure"]["timeoutMillis"] == 5000 and report["probeFailure"]["responseObserved"] is False
    assert report["timeoutRehearsalGateReached"] is True and report["probeFailure"]["serverOutcome"] == "UNKNOWN"
    assert finish["exitCode"] != 0 and not finish["oomKilled"]
    assert set(peers) == {"mock", "campaign-a", "campaign-b"}
    assert all(peer == {"Status": "exited", "ExitCode": 0, "OOMKilled": False} for peer in peers.values())
    assert "partialMockAcceptanceError" not in report and "retryEvidence" not in report
    partial = partial_acceptance(report, raw.parent)
    assert partial is not None
    count = partial["uniqueCampaignAccepted"]
    if phase == "BASELINE":
        assert count == 0 and epoch_ns(partial["cutoffUtc"]) < epoch_ns(report["scheduledAtUtc"])
    else:
        assert 0 < count < partial["targets"]
    return {
        "phase": phase, "scheduledAtUtc": report["scheduledAtUtc"], "failureType": report["failureType"],
        "probeFailure": report["probeFailure"], "experimentExitCode": finish["exitCode"],
        "partialMockAcceptance": partial, "verification": verify_witness(raw.parent / "timeout-observations.tsv", partial),
        "lastAcceptanceMs": None, "fullRunMixedApiP95Ms": None, "meetsBoth": None,
        "rawReportSha256": hashlib.sha256(raw.read_bytes()).hexdigest(),
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("run", type=Path)
    args = parser.parse_args()
    print(json.dumps(verify(args.run), indent=2, allow_nan=False))
