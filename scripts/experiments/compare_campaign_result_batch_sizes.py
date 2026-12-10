"""Compare successful MySQL result commits in two scheduled 100k Outbox preload runs."""

import argparse
from collections import Counter
from datetime import datetime
import hashlib
import json
from pathlib import Path

from scripts.run_shared_cpu_comparison import CAMPAIGN_COMPLETION_BATCH_SIZE

from .compare_campaign_mock_memory import worker_stages
from .compare_campaign_preload import campaign_100k_trial, campaign_goals
from .compare_campaign_write_limits import LEAD, measured_gate
from .summarize_campaign_http_cpu import cpu_window
from .summarize_campaign_processes import read
from .summarize_campaign_role_cpu import MIB, ROLES


def summarize_commits(report, limit):
    before, after = report["workerBefore"], report["retryEvidence"]["workers"]
    writes, grouped_results = Counter(), Counter()
    for role, worker in after.items():
        prior = before[role]
        gate = measured_gate(prior, worker, 1, result_batch_size=limit)
        for key in ("groupedClaims", "singleClaims", "groupedResults", "singleResults", "committed"):
            writes[key] += gate[key]
        for size in range(1, limit + 1):
            count = worker["groupedResultCommitsBySize"][str(size)] - prior["groupedResultCommitsBySize"][str(size)]
            grouped_results[size] += count
    grouped_targets = sum(size * count for size, count in grouped_results.items())
    assert sum(grouped_results.values()) == writes["groupedResults"]
    assert 0 <= report["targets"] - grouped_targets <= writes["singleResults"]
    assert sum(worker["completed"] - before[role]["completed"] for role, worker in after.items()) == report["targets"]
    return {
        "claimCommits": writes["groupedClaims"] + writes["singleClaims"],
        "resultCommits": writes["groupedResults"] + writes["singleResults"],
        "totalWriteCommits": writes["committed"],
        "groupedResultCommits": writes["groupedResults"],
        "individualResultCommits": writes["singleResults"],
        "groupedSuccesses": grouped_targets,
        "groupedResultCommitsBySize": dict(grouped_results),
        "meanGroupedSize": grouped_targets / writes["groupedResults"],
    }


def compare(root, runtime, reference):
    published = read(reference)
    expected = published["conditions"]
    binary_changes = read(root / "runtime-comparison.json")
    assert binary_changes["previous"] == expected["runtime"]
    assert binary_changes["measured"]["lib"] == expected["runtime"]["lib"]
    common = {**expected, "runtime": binary_changes["measured"]}
    control = CAMPAIGN_COMPLETION_BATCH_SIZE + "5"
    for field in ("flags", "peerExperimentFlags"):
        assert common[field].count(control) == 1
        assert common[field].count(LEAD + "130") == 1
        common[field] = [LEAD + "240" if flag == LEAD + "130" else flag for flag in common[field]]
    previous = published["trials"][-1]["finishedUtc"]
    runs, cleanup = [], {}
    for index, limit in enumerate((5, 10), 1):
        directory = root / f"{index:02}-result-{limit}"
        settings, run, docker = campaign_100k_trial(directory, runtime, True)
        assert datetime.fromisoformat(previous) <= datetime.fromisoformat(run["startedUtc"])
        previous = run["finishedUtc"]
        option = CAMPAIGN_COMPLETION_BATCH_SIZE + str(limit)
        target_settings = common.copy()
        for field in ("flags", "peerExperimentFlags"):
            target_settings[field] = [option if flag == control else flag for flag in common[field]]
        assert settings == target_settings
        (case,) = directory.glob("01-*")
        expected_memory = str(384 * MIB)
        assert read(case / "mock-memory-limits.json") == {"memory.max": expected_memory, "memory.swap.max": expected_memory}
        (raw,) = (case / "reports").rglob("result.json")
        report = read(raw)
        assert report["requestedMaxCampaignSuccessesPerCommit"] == limit
        resources = cpu_window(report["campaignCpuWindow"], report["scheduledAtUtc"], run["acceptanceMs"], ROLES)["groups"]
        runs.append({"resultBatchSize": limit, **run, "goals": campaign_goals(run),
                     "commits": summarize_commits(report, limit), "workerStages": worker_stages(report),
                     "ioSomePercent": {role: resources[role]["ioSomePercent"] for role in ("mysql", "mock")}})
        cleanup[directory.name] = docker
    baseline, candidate = runs
    return {
        "conditions": common,
        "reference": {"report": reference.name, "sha256": hashlib.sha256(reference.read_bytes()).hexdigest()},
        "runtimeComparison": binary_changes,
        "runs": runs,
        "tenMinusFive": {
            **{field: candidate["commits"][field] - baseline["commits"][field]
               for field in ("claimCommits", "resultCommits", "totalWriteCommits")},
            "lastAcceptanceMs": candidate["acceptanceMs"]["last"] - baseline["acceptanceMs"]["last"],
            "realtimeP95Ms": candidate["realtimeApi"]["p95"] - baseline["realtimeApi"]["p95"],
        },
        "docker": cleanup,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for arg in ("root", "runtime", "reference", "output"):
        parser.add_argument(arg, type=Path)
    args = parser.parse_args()
    if not __debug__:
        parser.error("Evidence verification requires Python assertions")
    result = compare(args.root, args.runtime, args.reference)
    args.output.write_text(json.dumps(result, indent=2, allow_nan=False) + "\n")
