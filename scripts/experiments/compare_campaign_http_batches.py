"""Reconcile scheduled 100k single-send and five-item HTTP Mock runs."""

import argparse
from datetime import datetime
import json
from pathlib import Path

from scripts.run_shared_cpu_comparison import CAMPAIGN_CLAIM_BATCH_SIZE, CAMPAIGN_HTTP_BATCH_SIZE

from .compare_campaign_claim_batch_sizes import first_120s_api, sha256, summarize_claims
from .compare_campaign_mock_memory import worker_stages
from .compare_campaign_preload import campaign_100k_trial, campaign_goals
from .summarize_campaign_http_cpu import cpu_window
from .summarize_campaign_processes import binary_manifest, read
from .summarize_campaign_role_cpu import MIB, ROLES


FORWARD = ((1, 1), (2, 5))
REVERSE = ((3, 5), (4, 1))


def wire_calls(report, workers, max_items):
    audit = report["retryEvidence"]["httpAudit"]
    single = audit["measuredSingleHttpRequests"]
    sizes = {str(size): audit[f"measuredHttpBatchesOf{size}"] for size in range(1, 6)}
    batches = sum(sizes.values())
    calls = single + batches
    items = single + sum(int(size) * count for size, count in sizes.items())
    attempts = sum(worker["providerCalls"] for worker in workers.values())
    assert min(single, *sizes.values()) >= 0
    assert audit["uniqueCampaign"] <= items and calls == audit["measuredHttpRequests"] <= attempts
    if max_items == 5:
        assert sizes["5"] > 0
    else:
        assert batches == 0
    assert all(worker["limit"] == 2 and 1 <= worker["peak"] <= worker["limit"] for worker in workers.values())
    return {"mockObservedRequests": calls, "workerCallAttempts": attempts, "itemAttemptsAtMock": items,
            "singleRequests": single, "batchRequests": batches, "batchRequestsBySize": sizes,
            "meanItemsPerRequest": items / calls, "mockObservedPeak": audit["measuredHttpPeak"]}


def measure_pair(root, runtime, common, order, previous_finish):
    runs, cleanup = [], {}
    for index, max_items in order:
        directory = root / f"{index:02}-http-batch-{max_items}"
        settings, run, docker = campaign_100k_trial(directory, runtime, True)
        assert datetime.fromisoformat(previous_finish) <= datetime.fromisoformat(run["startedUtc"])
        previous_finish = run["finishedUtc"]
        expected_flags = {CAMPAIGN_CLAIM_BATCH_SIZE + "10", CAMPAIGN_HTTP_BATCH_SIZE + str(max_items)}
        for field in ("flags", "peerExperimentFlags"):
            assert all(settings[field].count(flag) == 1 for flag in expected_flags)
            settings[field] = [flag for flag in settings[field] if flag not in expected_flags]
        assert settings == common
        case, = directory.glob("01-*")
        memory = str(384 * MIB)
        assert read(case / "mock-memory-limits.json") == {"memory.max": memory, "memory.swap.max": memory}
        raw, = (case / "reports").rglob("result.json")
        report = read(raw)
        assert (report["requestedMaxCampaignSuccessesPerCommit"], report["requestedMaxCampaignClaimsPerCommit"]) == (10, 10)
        assert report["requestedMaxCampaignItemsPerHttp"] == max_items
        commits, workers = summarize_claims(report, 10)
        events = report["retryEvidence"]["events"]
        groups = cpu_window(report["campaignCpuWindow"], report["scheduledAtUtc"], run["acceptanceMs"], ROLES)["groups"]
        runs.append({"maxItemsPerHttpRequest": max_items, **run, "goals": campaign_goals(run),
                     "http": wire_calls(report, workers, max_items), "workerHttp": workers,
                     "commits": commits, "workerStages": worker_stages(report),
                     "first120sRealtimeApi": first_120s_api(report),
                     "outboxKafka": {key: events[key] for key in ("outbox", "read", "distinctMatched", "repeatedEvents")},
                     "ioSomePercent": {role: groups[role]["ioSomePercent"] for role in ("mysql", "mock")}})
        cleanup[directory.name] = docker
    return runs, cleanup


def five_minus_one(runs):
    single, grouped = sorted(runs, key=lambda run: run["maxItemsPerHttpRequest"])
    assert (single["maxItemsPerHttpRequest"], grouped["maxItemsPerHttpRequest"]) == (1, 5)
    return {
        "mockObservedRequests": grouped["http"]["mockObservedRequests"] - single["http"]["mockObservedRequests"],
        "lastAcceptanceMs": grouped["acceptanceMs"]["last"] - single["acceptanceMs"]["last"],
        "realtimeP95Ms": grouped["realtimeApi"]["p95"] - single["realtimeApi"]["p95"],
    }


def compare(root, runtime, reference, *, reverse_of=None):
    previous = read(reference)
    changes = read(root / "runtime-comparison.json")
    assert changes["previous"] == previous["conditions"]["runtime"]
    assert changes["measured"] == binary_manifest(runtime) and changes["previous"]["lib"] == changes["measured"]["lib"]
    common = {**previous["conditions"], "runtime": changes["measured"]}
    shared = {"conditions": common, "fixedClaimBatchSize": 10,
              "reference": {"report": reference.name, "sha256": sha256(reference)}, "runtimeComparison": changes}
    runs, cleanup = measure_pair(root, runtime, common, FORWARD, previous["runs"][-1]["finishedUtc"])
    forward = {**shared, "runs": runs, "docker": cleanup, "fiveMinusOne": five_minus_one(runs)}
    if reverse_of is None:
        return forward

    assert forward == read(reverse_of)
    reverse_runs, reverse_cleanup = measure_pair(root, runtime, common, REVERSE, runs[-1]["finishedUtc"])
    return {
        **shared, "runs": reverse_runs, "docker": reverse_cleanup, "fiveMinusOne": five_minus_one(reverse_runs),
        "forwardComparison": {"report": reverse_of.name, "sha256": sha256(reverse_of), "fiveMinusOne": forward["fiveMinusOne"]},
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for argument in ("root", "runtime", "reference", "output"):
        parser.add_argument(argument, type=Path)
    parser.add_argument("--reverse-of", type=Path, help="Published evidence for the single-to-grouped pair")
    args = parser.parse_args()
    if not __debug__:
        parser.error("Evidence verification requires Python assertions")
    result = compare(args.root, args.runtime, args.reference, reverse_of=args.reverse_of)
    args.output.write_text(json.dumps(result, indent=2, allow_nan=False) + "\n")
