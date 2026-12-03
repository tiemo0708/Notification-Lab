"""Reconcile four warm campaign trials comparing chunk routing or request partition counts."""
import argparse
from datetime import datetime
import json
from pathlib import Path
from statistics import mean

from summarize_campaign_processes import binary_manifest, p95, read
from summarize_warm_http import audit, audit_failed_partitions, pool

HASH = "default-key-hash"
ROUND_ROBIN = "ordinal-round-robin"
ORDER = (HASH, ROUND_ROBIN, ROUND_ROBIN, HASH)
FLAG = "-Dcampaign.delivery.balancedPartitionRouting="


def changes(reference, candidate):
    ratio = candidate["perSecond"] / reference["perSecond"]
    return dict(rateChangePercent=100 * (ratio - 1),
                lastSecondsChange=candidate["secondsToAcceptance"]["last"] - reference["secondsToAcceptance"]["last"],
                workerGapSecondsChange=candidate["lastWorkerGapSeconds"] - reference["lastWorkerGapSeconds"],
                mixedApiP95MsChange=candidate["mixedApiP95Ms"] - reference["mixedApiP95Ms"])


def summarize(root, *, compare_partitions=False):
    if not __debug__:
        raise RuntimeError("Verification requires Python assertions")
    order = (6, 4, 4, 6) if compare_partitions else ORDER
    variable_flag = "-Dcampaign.delivery.campaignPartitions=" if compare_partitions else FLAG
    reference, candidate = order[:2]
    trials = []
    mixed = {setting: [] for setting in (reference, candidate)}
    baseline = {setting: [] for setting in (reference, candidate)}
    fixed = None
    partitions = {}
    prior_finish = None
    for i, setting in enumerate(order, 1):
        if compare_partitions:
            routing, count = ROUND_ROBIN, setting
            suffix, flag_value = f"{routing}-{count}part", str(count)
        else:
            routing, count = setting, None
            suffix, flag_value = routing, str(routing == ROUND_ROBIN).lower()
        folder = root / f"{i:02}-4cpu-2x2-warm-http-{suffix}"
        if compare_partitions and read(folder / "finish.json")["exitCode"] != 0:
            trial, latency, idle_latency, setup = audit_failed_partitions(folder, count)
        else:
            trial, latency, idle_latency, setup = audit(folder, routing=routing, request_partitions=count)
            if compare_partitions:
                trial["result"] = "PASS"
        start, finish = [datetime.fromisoformat(trial[k].replace("Z", "+00:00")) for k in ("startedUtc", "finishedUtc")]
        if trial.get("result") != "FAIL":
            warm_end, due = [datetime.fromisoformat(trial[k].replace("Z", "+00:00")) for k in ("warmCompletedUtc", "scheduledUtc")]
            assert start < warm_end < due < finish
        assert start < finish and (prior_finish is None or prior_finish < start)
        prior_finish = finish
        flags = setup.pop("flags")
        assert [f for f in flags if f.startswith(variable_flag)] == [variable_flag + flag_value]
        setup["commonFlags"] = [f for f in flags if not f.startswith(variable_flag)]
        if compare_partitions:
            assert FLAG + "true" in setup["commonFlags"]
        counts = setup.pop("targetsByPartition")
        if counts is not None:
            if setting in partitions:
                assert partitions[setting] == counts
            partitions[setting] = counts
        if fixed is None:
            fixed = setup
        else:
            # A failed pilot may stop before it can report the effective quota or MySQL settings.
            for key, value in setup.items():
                if value is not None:
                    assert fixed[key] is None or fixed[key] == value, f"Common setting changed: {key}"
                    fixed[key] = value
        trials.append(trial)
        mixed[setting].extend(latency)
        baseline[setting].extend(idle_latency)
    assert len({t["rawReportSha256"] for t in trials}) == len(order)
    if any(t.get("result") == "FAIL" for t in trials):
        # No paired throughput estimate when a trial stopped before its receipts were reconciled.
        groups = {}
        for setting in (reference, candidate):
            runs = [t for t in trials if t["campaignRequestPartitions"] == setting]
            valid = [t for t in runs if t["result"] == "PASS"]
            total_seconds = sum(t["secondsToAcceptance"]["last"] for t in valid)
            complete_windows = sum(t.get("mixedWindowComplete", t["result"] == "PASS") for t in runs)
            groups[setting] = dict(trials=len(runs), verifiedTrials=len(valid), completeApiWindows=complete_windows,
                                   mixedCount=len(mixed[setting]), mixedApiP95Ms=p95(mixed[setting]) if mixed[setting] else None,
                                   verifiedOnlyRate=sum(t["verified"]["campaign"] for t in valid)/total_seconds if valid else None)
        for trial in trials:
            if trial["result"] == "PASS":
                trial["campaignHttpCallP95Ms"] = trial.pop("httpTiming")["CLIENT_TOTAL"]["p95Ms"]
        return dict(order=order, setup=fixed, trials=trials, comparableFourTrialThroughput=False, groups=groups)

    groups = {}
    owners_repeated = {}
    for setting in (reference, candidate):
        rows = [t for key, t in zip(order, trials, strict=True) if key == setting]
        owners_repeated[setting] = rows[0]["requestPartitionsByConsumer"] == rows[1]["requestPartitionsByConsumer"]
        metrics = pool(rows, mixed[setting], baseline[setting])
        metrics["meanLastWorkerGapSeconds"] = mean(t["lastWorkerGapSeconds"] for t in rows)
        metrics["meanLastAcceptanceSeconds"] = mean(t["secondsToAcceptance"]["last"] for t in rows)
        groups[setting] = metrics
    for trial in trials:
        # Keep the pooled stage means and a per-trial HTTP call percentile in this routing report.
        stages = trial.pop("httpTiming")
        trial["campaignHttpCallP95Ms"] = stages["CLIENT_TOTAL"]["p95Ms"]
    a, b = groups[reference], groups[candidate]
    result = dict(order=order, setup=fixed, trials=trials, pooled=groups)
    if compare_partitions:
        result["ownershipIdenticalWithinEachTopology"] = owners_repeated
    else:
        result["ownershipIdenticalAcrossTrials"] = all(
            t["requestPartitionsByConsumer"] == trials[0]["requestPartitionsByConsumer"] for t in trials)
    result["pooledDifference"] = dict(rateChangePercent=100*(b["rate"]/a["rate"]-1),
                                      meanWorkerGapSecondsChange=b["meanLastWorkerGapSeconds"]-a["meanLastWorkerGapSeconds"],
                                      mixedApiP95MsChange=b["mixedApiP95Ms"]-a["mixedApiP95Ms"])
    pair_label = "pairedDifferencesFourMinusSix" if compare_partitions else "pairedDifferencesBalancedMinusDefault"
    result[pair_label] = dict(forward=changes(trials[0], trials[1]), reverse=changes(trials[3], trials[2]))
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("runs", type=Path)
    parser.add_argument("runtime", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--compare-partitions", action="store_true", help="verify the 6/4/4/6 round-robin trials")
    args = parser.parse_args()
    report = summarize(args.runs, compare_partitions=args.compare_partitions)
    report["environment"] = read(args.runs / "environment.json")
    report["runtime"] = binary_manifest(args.runtime)
    args.output.write_text(json.dumps(report, indent=2, allow_nan=False) + "\n")


if __name__ == "__main__":
    main()
