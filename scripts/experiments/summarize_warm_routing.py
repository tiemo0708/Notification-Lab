"""Reconcile the four matched-warmup trials comparing campaign chunk routing."""
import argparse
from datetime import datetime
import json
from pathlib import Path
from statistics import mean

from summarize_campaign_processes import binary_manifest, read
from summarize_warm_http import audit, pool

HASH = "default-key-hash"
ROUND_ROBIN = "ordinal-round-robin"
ORDER = (HASH, ROUND_ROBIN, ROUND_ROBIN, HASH)
FLAG = "-Dcampaign.delivery.balancedPartitionRouting="


def changes(default, balanced):
    ratio = balanced["perSecond"] / default["perSecond"]
    return dict(rateChangePercent=100 * (ratio - 1),
                lastSecondsChange=balanced["secondsToAcceptance"]["last"] - default["secondsToAcceptance"]["last"],
                workerGapSecondsChange=balanced["lastWorkerGapSeconds"] - default["lastWorkerGapSeconds"],
                mixedApiP95MsChange=balanced["mixedApiP95Ms"] - default["mixedApiP95Ms"])


def summarize(root):
    if not __debug__:
        raise RuntimeError("Verification requires Python assertions")
    trials = []
    mixed = {HASH: [], ROUND_ROBIN: []}
    baseline = {HASH: [], ROUND_ROBIN: []}
    fixed = None
    partitions = {}
    prior_finish = None
    for i, routing in enumerate(ORDER, 1):
        folder = root / f"{i:02}-4cpu-2x2-warm-http-{routing}"
        trial, latency, idle_latency, setup = audit(folder, routing=routing)
        start, warm_end, due, finish = (
            datetime.fromisoformat(trial[key].replace("Z", "+00:00"))
            for key in ("startedUtc", "warmCompletedUtc", "scheduledUtc", "finishedUtc")
        )
        assert start < warm_end < due < finish and (prior_finish is None or prior_finish < start)
        prior_finish = finish
        flags = setup.pop("flags")
        assert [f for f in flags if f.startswith(FLAG)] == [FLAG + str(routing == ROUND_ROBIN).lower()]
        setup["commonFlags"] = [f for f in flags if not f.startswith(FLAG)]
        counts = setup.pop("targetsByPartition")
        if routing in partitions:
            assert partitions[routing] == counts
        partitions[routing] = counts
        if fixed is not None:
            assert fixed == setup, "One or more common run settings changed"
        fixed = setup
        trials.append(trial)
        mixed[routing].extend(latency)
        baseline[routing].extend(idle_latency)
    assert len({t["rawReportSha256"] for t in trials}) == len(ORDER)
    groups = {}
    for routing in (HASH, ROUND_ROBIN):
        rows = [t for t in trials if t["routing"] == routing]
        metrics = pool(rows, mixed[routing], baseline[routing])
        metrics["meanLastWorkerGapSeconds"] = mean(t["lastWorkerGapSeconds"] for t in rows)
        metrics["meanLastAcceptanceSeconds"] = mean(t["secondsToAcceptance"]["last"] for t in rows)
        groups[routing] = metrics
    for trial in trials:
        # Keep the pooled stage means and a per-trial HTTP call percentile in this routing report.
        stages = trial.pop("httpTiming")
        trial["campaignHttpCallP95Ms"] = stages["CLIENT_TOTAL"]["p95Ms"]
    a, b = groups[HASH], groups[ROUND_ROBIN]
    return dict(order=ORDER, setup=fixed, trials=trials, pooled=groups,
                ownershipIdenticalAcrossTrials=all(t["requestPartitionsByConsumer"] == trials[0]["requestPartitionsByConsumer"]
                                                   for t in trials),
                pooledDifference=dict(rateChangePercent=100*(b["rate"]/a["rate"]-1),
                                      meanWorkerGapSecondsChange=b["meanLastWorkerGapSeconds"]-a["meanLastWorkerGapSeconds"],
                                      mixedApiP95MsChange=b["mixedApiP95Ms"]-a["mixedApiP95Ms"]),
                pairedDifferencesBalancedMinusDefault=dict(forward=changes(trials[0], trials[1]),
                                                           reverse=changes(trials[3], trials[2])))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("runs", type=Path)
    parser.add_argument("runtime", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    report = summarize(args.runs)
    report["environment"] = read(args.runs / "environment.json")
    report["runtime"] = binary_manifest(args.runtime)
    args.output.write_text(json.dumps(report, indent=2, allow_nan=False) + "\n")


if __name__ == "__main__":
    main()
