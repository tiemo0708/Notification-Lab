"""Reconcile local 100k campaign pairs that vary claims per MySQL commit."""

import argparse
from collections import Counter
from datetime import datetime
import hashlib
import json
import math
from pathlib import Path
import re

from scripts.run_shared_cpu_comparison import CAMPAIGN_CLAIM_BATCH_SIZE, CAMPAIGN_COMPLETION_BATCH_SIZE

from .compare_campaign_http_concurrency import measured_http_worker
from .compare_campaign_mock_memory import worker_stages
from .compare_campaign_preload import campaign_100k_trial, campaign_goals
from .compare_campaign_result_batch_sizes import summarize_commits
from .summarize_campaign_http_cpu import cpu_window
from .summarize_campaign_processes import binary_manifest, read
from .summarize_campaign_role_cpu import MIB, ROLES


RESULT_CAP = 10
FORWARD = ((1, 5), (2, 10))
REVERSE = ((3, 10), (4, 5))
FLAG_FIELDS = ("flags", "peerExperimentFlags")


def sha256(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def summarize_claims(report, cap):
    before, after = report["workerBefore"], report["retryEvidence"]["workers"]
    commits = summarize_commits(report, RESULT_CAP, claim_batch_size=cap)
    sizes = Counter({str(size): 0 for size in range(1, cap + 1)})
    http_calls = {}
    grouped_commits = 0
    for role, worker in after.items():
        prior = before[role]
        http = measured_http_worker(prior, worker, 2, result_batch_size=RESULT_CAP, claim_batch_size=cap)
        grouped_commits += http["dbWrites"]["groupedClaims"]
        http_calls[role] = {key: http[key] for key in ("limit", "peak", "providerCalls", "startsByConcurrency")}
        for size in sizes:
            sizes[size] += worker["claimCommitsBySize"][size] - prior["claimCommitsBySize"][size]
    assert sum(sizes.values()) == grouped_commits > 0 and sizes[str(cap)] > 0
    return {**commits, "groupedClaimCommits": grouped_commits, "groupedClaimCommitsBySize": dict(sizes)}, http_calls


def recovery_evidence(log):
    contents = log.read_text()
    for label, count in (("found", 1), ("started", 1), ("successful", 1), ("failed", 0), ("skipped", 0), ("aborted", 0)):
        assert re.search(rf"\[\s*{count} tests {label}\s*\]", contents), label
    started = re.search(r"^Recovery run started (\S+)$", contents, re.MULTILINE)[1]
    finished = re.search(r"^Recovery run finished (\S+)$", contents, re.MULTILINE)[1]
    snapshot, = re.findall(r"^CAMPAIGN_CLAIM_RECOVERY (.+)$", contents, re.MULTILINE)
    measured = json.loads(snapshot)
    assert measured == {
        "committedClaimsAtKill": 10, "providerRequestsAtKill": 0, "initialKafkaOffset": 0,
        "unknownFirstAttempts": 10, "acceptedSecondAttempts": 10, "uniqueAccepted": 12,
        "matchedReceipts": 12, "duplicateRequests": 0, "finalKafkaOffset": 1,
    }
    return {"test": "CampaignBatchTest.recoverTenCommittedClaimsBeforeTheFirstHttpCall",
            "startedUtc": started, "finishedUtc": finished, "logSha256": sha256(log), **measured}


def first_120s_api(report):
    mixed = [row for row in report["apiRequestTiming"]["rows"] if row["window"] == "MIXED"]
    origin = min(row["startAfterMillis"] for row in mixed)
    latencies = sorted(row["clientMillis"] for row in mixed if row["startAfterMillis"] < origin + 120_000)
    return {"count": len(latencies), "p95": latencies[math.ceil(.95 * len(latencies)) - 1]}


def measure_pair(root, runtime, common, order, previous_finish):
    runs, cleanup = [], {}
    for index, cap in order:
        directory = root / f"{index:02}-claim-{cap}"
        settings, run, docker = campaign_100k_trial(directory, runtime, True)
        assert datetime.fromisoformat(previous_finish) <= datetime.fromisoformat(run["startedUtc"])
        previous_finish = run["finishedUtc"]
        for field in FLAG_FIELDS:
            assert settings[field].count(CAMPAIGN_CLAIM_BATCH_SIZE + str(cap)) == 1
            settings[field] = [flag for flag in settings[field] if not flag.startswith(CAMPAIGN_CLAIM_BATCH_SIZE)]
        assert settings == common
        case, = directory.glob("01-*")
        memory = str(384 * MIB)
        assert read(case / "mock-memory-limits.json") == {"memory.max": memory, "memory.swap.max": memory}
        raw, = (case / "reports").rglob("result.json")
        report = read(raw)
        assert report["requestedMaxCampaignSuccessesPerCommit"] == RESULT_CAP
        assert report["requestedMaxCampaignClaimsPerCommit"] == cap
        commits, http_calls = summarize_claims(report, cap)
        events = report["retryEvidence"]["events"]
        groups = cpu_window(report["campaignCpuWindow"], report["scheduledAtUtc"], run["acceptanceMs"], ROLES)["groups"]
        runs.append({"claimBatchSize": cap, **run, "goals": campaign_goals(run), "commits": commits,
                     "first120sRealtimeApi": first_120s_api(report),
                     "workerStages": worker_stages(report), "workerHttp": http_calls,
                     "outboxKafka": {key: events[key] for key in ("outbox", "read", "distinctMatched", "repeatedEvents")},
                     "ioSomePercent": {role: groups[role]["ioSomePercent"] for role in ("mysql", "mock")}})
        cleanup[directory.name] = docker
    return runs, cleanup


def ten_minus_five(runs):
    baseline, candidate = sorted(runs, key=lambda run: run["claimBatchSize"])
    assert (baseline["claimBatchSize"], candidate["claimBatchSize"]) == (5, 10)
    return {
        **{field: candidate["commits"][field] - baseline["commits"][field]
           for field in ("claimCommits", "resultCommits", "totalWriteCommits")},
        "lastAcceptanceMs": candidate["acceptanceMs"]["last"] - baseline["acceptanceMs"]["last"],
        "realtimeP95Ms": candidate["realtimeApi"]["p95"] - baseline["realtimeApi"]["p95"],
    }


def compare(root, runtime, reference, recovery_log, *, reverse_of=None):
    previous = read(reference)
    expected = previous["conditions"]
    changes = read(root / "runtime-comparison.json")
    assert changes["previous"] == expected["runtime"]
    assert binary_manifest(runtime) == changes["measured"] and changes["measured"]["lib"] == expected["runtime"]["lib"]
    common = {**expected, "runtime": changes["measured"]}
    for field in FLAG_FIELDS:
        assert common[field].count(CAMPAIGN_COMPLETION_BATCH_SIZE + "5") == 1
        common[field] = [CAMPAIGN_COMPLETION_BATCH_SIZE + str(RESULT_CAP)
                         if flag == CAMPAIGN_COMPLETION_BATCH_SIZE + "5" else flag for flag in common[field]]
    shared = {"conditions": common, "reference": {"report": reference.name, "sha256": sha256(reference)},
              "runtimeComparison": changes}

    runs, cleanup = measure_pair(root, runtime, common, FORWARD, previous["runs"][-1]["finishedUtc"])
    recovery = recovery_evidence(recovery_log)
    assert datetime.fromisoformat(runs[-1]["finishedUtc"]) <= datetime.fromisoformat(recovery["startedUtc"])
    forward = {**shared, "runs": runs, "tenMinusFive": ten_minus_five(runs), "recovery": recovery, "docker": cleanup}
    if reverse_of is None:
        return forward

    assert forward == read(reverse_of)
    reverse_runs, reverse_cleanup = measure_pair(root, runtime, common, REVERSE, recovery["finishedUtc"])
    return {
        **shared, "runs": reverse_runs, "tenMinusFive": ten_minus_five(reverse_runs), "docker": reverse_cleanup,
        "forwardComparison": {"report": reverse_of.name, "sha256": sha256(reverse_of), "tenMinusFive": forward["tenMinusFive"]},
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for argument in ("root", "runtime", "reference", "recovery_log", "output"):
        parser.add_argument(argument, type=Path)
    parser.add_argument("--reverse-of", type=Path, help="Published evidence for the 5-to-10 forward pair")
    args = parser.parse_args()
    if not __debug__:
        parser.error("Evidence verification requires Python assertions")
    result = compare(args.root, args.runtime, args.reference, args.recovery_log, reverse_of=args.reverse_of)
    args.output.write_text(json.dumps(result, indent=2, allow_nan=False) + "\n")
