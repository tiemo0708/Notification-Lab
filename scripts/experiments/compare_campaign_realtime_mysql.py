"""Compare local scheduled campaigns with shared and dedicated realtime MySQL."""

import argparse
from datetime import datetime
import json
from math import ceil, isclose
from pathlib import Path
from statistics import mean

from .compare_campaign_http_batches import wire_calls
from .compare_campaign_http_concurrency import measured_http_worker
from .compare_campaign_claim_batch_sizes import summarize_claims
from .compare_campaign_mock_memory import worker_stages
from .summarize_campaign_http_cpu import cpu_window
from .summarize_campaign_processes import read
from .summarize_campaign_role_cpu import ROLES, validate_topology
from .verify_unforced_campaign import summarize as reconcile

ORDER = (("01-shared", "shared"), ("02-dedicated", "dedicated"))
SHARED_100K = (("02-http-batch-5", "forward"), ("03-http-batch-5", "reverse"))
LAYOUT_FLAG = "-Dcampaign.delivery.realtimeMysqlLayout="
MYSQL_CPU_FLAG = "-Dcampaign.delivery.mysqlCpuSet="
GATE_MS = 50
LAST_GOAL_MS = 120_000


def latency(values):
    samples = sorted(values)
    return dict(count=len(samples), meanMs=mean(samples), p95Ms=samples[ceil(len(samples) * .95) - 1])


def mysql_waits(report, instances):
    before, after = (report[f"mysqlCommitWaits{boundary}"] for boundary in ("Before", "After"))
    assert before.keys() == after.keys() == instances
    result = {}
    for instance in sorted(instances):
        assert before[instance].keys() == after[instance].keys() == {"commit", "groupCompletionWait"}
        result[instance] = {}
        for event, last in after[instance].items():
            first = before[instance][event]
            count = last["count"] - first["count"]
            total_ms = (last["sumPicoseconds"] - first["sumPicoseconds"]) / 1e9
            assert count >= 0 and total_ms >= 0
            if event == "commit":
                assert count > 0 and total_ms > 0
            result[instance][event] = dict(count=count, totalMs=total_ms, meanMs=total_ms / count if count else None)
    return result


def realtime_api(report, proof):
    mixed = [row for row in report["apiRequestTiming"]["rows"] if row["window"] == "MIXED"]
    assert all(row["parts"]["COMMIT"]["count"] == 1 and row["parts"]["COMMIT"]["millis"] > 0 for row in mixed)
    api = latency(row["clientMillis"] for row in mixed)
    commit = latency(row["parts"]["COMMIT"]["millis"] for row in mixed)
    assert isclose(api["p95Ms"], proof["mixedRealtimeApi"]["p95"], abs_tol=.001)
    return {**api, "over50Ms": sum(row["clientMillis"] > GATE_MS for row in mixed),
            "metP95Goal": api["p95Ms"] <= GATE_MS, "jdbcCommit": commit}


def conditions(location, case, launch, report, proof, layout):
    durability = report["mysqlDurability"]
    assert durability["campaign"] == durability["realtime"]
    assert all(durability["campaign"][name] == 1 for name in ("logBin", "syncBinlog", "innodbFlushLogAtCommit"))
    common_flags = {}
    for field in ("flags", "peerExperimentFlags"):
        expected = [LAYOUT_FLAG + layout] if layout else []
        assert [flag for flag in launch[field] if flag.startswith(LAYOUT_FLAG)] == expected
        common_flags[field] = [flag for flag in launch[field] if not flag.startswith(LAYOUT_FLAG)]
    return dict(environment=read(location / "environment.json"), runtime=proof["runtime"],
                **common_flags, campaignRate=launch["campaignRate"],
                receiptStorage=read(case / "storage.json")["layout"], durability=durability["campaign"])


def summarize_trial(root, directory, layout, *, runtime=None, targets=10_000):
    location = root / directory
    status = read(root / f"{directory}-status.json")
    assert status["layout"] == layout and status["exitCode"] == 0
    assert status["dockerBefore"] == status["dockerAfter"]
    case, = location.glob("01-*")
    launch = read(case / "launch.json")
    report_file, = (case / "reports").rglob("result.json")
    report = read(report_file)
    proof = reconcile(case, runtime if runtime is not None else root / "runtime")
    assert proof == read(location / "summary.json") and proof["measured"] == targets

    shared = layout == "shared"
    assert launch["realtimeMysqlLayout"] == layout and report["sameMysqlServerUuid"] == shared
    assert report["realtimeDatabaseLayout"] == ("SHARED_INSTANCE" if shared else "SECOND_LOCAL_CONTAINER")
    resources = launch["mysqlResources"]
    mysql_cpus = report["sharedCpuConfiguration"]["mysql"]["effectiveCpuList"]
    assert resources["mysql"] == dict(cpuNano=2_000_000_000, memoryBytes=2 * 1024**3, cpuSet=mysql_cpus)
    if not shared:
        assert report["crossLaneNotifications"] == 0
        assert resources["mysql-realtime"] == dict(cpuNano=1_000_000_000, memoryBytes=1024**3, cpuSet="0-3")

    assert (proof["campaignRequestPartitions"], proof["consumers"], report["requestedMaxCampaignItemsPerHttp"]) == (4, 4, 5)
    workers = {
        name: measured_http_worker(report["workerBefore"][name], worker, 2, result_batch_size=10, claim_batch_size=10)
        for name, worker in report["retryEvidence"]["workers"].items()
    }
    assert set(workers) == {"campaign-a", "campaign-b"}
    assert sum(worker["dbWrites"]["completed"] for worker in workers.values()) == targets
    http = wire_calls(report, workers, 5)
    deliveries, events = proof["deliveries"], proof["events"]
    total = proof["measured"] + proof["warm"] + proof["realtime"]
    assert deliveries["matchedReceipts"] == proof["mockStats"]["accepted"] == proof["mockStats"]["storedAcceptances"] == total
    row = dict(layout=layout, startUtc=proof["startedUtc"], finishUtc=proof["finishedUtc"],
               mysqlResources=resources, sameMysqlServerUuid=shared,
               acceptanceMs=proof["acceptanceMs"], acceptedPerSecond=proof["acceptedPerSecond"],
               http=http, workerHttpPeaks={name: w["peak"] for name, w in workers.items()},
               realtimeApi=realtime_api(report, proof),
               mysqlWaits=mysql_waits(report, {"shared"} if shared else {"campaign", "realtime"}),
               reconciliation=dict(campaign=proof["measured"], warm=proof["warm"], realtime=proof["realtime"],
                                   matchedReceipts=total, lost=0, duplicateAcceptances=0,
                                   idempotentReplays=proof["mockStats"]["idempotencyReplays"],
                                   outboxMatched=events["distinctMatched"], repeatedKafkaEvents=events["repeatedEvents"],
                                   lag=proof["lag"], dlq=proof["campaignOffsets"]["dlq"] + proof["realtimeOffsets"]["dlq"]),
               junit=proof["junit"], temporaryDockerResourcesRemoved=True,
               rawReportSha256=proof["rawReportSha256"], checkpointSha256=proof["checkpointSha256"])
    return row, conditions(location, case, launch, report, proof, layout)


def compare(root):
    (shared, settings), (dedicated, matched_settings) = (
        summarize_trial(root, directory, layout) for directory, layout in ORDER
    )
    assert settings == matched_settings
    assert datetime.fromisoformat(shared["finishUtc"]) <= datetime.fromisoformat(dedicated["startUtc"])
    return dict(conditions=settings, runs=[shared, dedicated])


def campaign_worker_db(report):
    commits, _ = summarize_claims(report, 10)
    stages = worker_stages(report)
    return dict(claimCommits=commits["claimCommits"], resultCommits=commits["resultCommits"],
                claimStageMeanMs=stages["worker.claim.admitted"]["meanMs"],
                resultStoreMeanMs=stages["worker.complete"]["meanMs"])


def completed_100k(row):
    last = row["acceptanceMs"]["last"]
    p95 = row["realtimeApi"]["p95Ms"]
    return dict(lastAcceptanceWithin120s=last <= LAST_GOAL_MS, realtimeApiP95Within50ms=p95 <= GATE_MS,
                bothMet=last <= LAST_GOAL_MS and p95 <= GATE_MS)


def shared_100k(archive, directory, order):
    location = archive / directory
    case, = location.glob("01-*")
    raw, = (case / "reports").rglob("result.json")
    report = read(raw)
    proof = reconcile(case, archive / "runtime")
    assert proof == read(location / "summary.json")
    assert report["realtimeDatabaseLayout"] == "SHARED_INSTANCE"
    assert (proof["measured"], proof["campaignRequestPartitions"], proof["consumers"],
            report["requestedMaxCampaignItemsPerHttp"]) == (100_000, 4, 4, 5)
    row = dict(order=order, acceptanceMs=proof["acceptanceMs"], acceptedPerSecond=proof["acceptedPerSecond"],
               realtimeApi=realtime_api(report, proof), campaignDb=campaign_worker_db(report),
               httpRequests=proof["httpAudit"]["measuredHttpRequests"],
               lost=0, duplicateAcceptances=0, idempotentReplays=proof["mockStats"]["idempotencyReplays"],
               rawReportSha256=proof["rawReportSha256"], checkpointSha256=proof["checkpointSha256"])
    row["goals"] = completed_100k(row)
    launch = read(case / "launch.json")
    return row, conditions(location, case, launch, report, proof, None)


def compare_100k(root, archive, runtime, directory):
    dedicated, settings = summarize_trial(root, directory, "dedicated", runtime=runtime, targets=100_000)
    dedicated_case, = (root / directory).glob("01-*")
    raw, = (dedicated_case / "reports").rglob("result.json")
    dedicated["campaignDb"] = campaign_worker_db(read(raw))
    dedicated["goals"] = completed_100k(dedicated)
    prior_runs = []
    for label, order in SHARED_100K:
        comparison, prior_settings = shared_100k(archive, label, order)
        prior_runtime = prior_settings.pop("runtime")
        assert prior_runtime["lib"] == settings["runtime"]["lib"]
        assert prior_settings == {name: value for name, value in settings.items() if name != "runtime"}
        prior_runs.append(comparison)
    return dict(conditions=settings, dedicated=dedicated, priorShared=prior_runs)


def with_cpu_evidence(root, directory, runtime):
    run, settings = summarize_trial(root, directory, "dedicated", runtime=runtime, targets=100_000)
    case, = (root / directory).glob("01-*")
    raw, = (case / "reports").rglob("result.json")
    report = read(raw)
    mysql_cpus = run["mysqlResources"]["mysql"]["cpuSet"]
    worker_pids = {name: worker["pid"] for name, worker in report["workerBefore"].items()}
    validate_topology(report["roleCgroups"], worker_pids, report["coordinatorPid"],
                      read(case / "peer-exits.json"), 384, mysql_cpus=mysql_cpus)
    groups = cpu_window(report["campaignCpuWindow"], report["scheduledAtUtc"], run["acceptanceMs"], ROLES)["groups"]
    storage = read(case / "storage.json")
    run.update(campaignDb=campaign_worker_db(report), goals=completed_100k(run),
               campaignMysqlActivity=groups["mysql"], mockActivity=groups["mock"])
    settings["mysqlOptions"] = read(case / "launch.json")["mysqlOptions"]
    settings["storage"] = {role: {field: storage[role][field] for field in ("device", "filesystem")}
                           for role in ("h2", "mysql")}
    return run, settings


def compare_campaign_cpu(root, control_root, runtime, control_runtime, directory):
    shared, shared_settings = with_cpu_evidence(control_root, "01-dedicated", control_runtime)
    separate, separate_settings = with_cpu_evidence(root, directory, runtime)
    shared_runtime, separate_runtime = shared_settings.pop("runtime"), separate_settings.pop("runtime")
    assert shared_runtime["lib"] == separate_runtime["lib"]
    assert shared_runtime["classes"] != separate_runtime["classes"]
    shared_classes, separate_classes = control_runtime / "classes", runtime / "classes"
    paths = {path.relative_to(shared_classes) for path in shared_classes.rglob("*.class")}
    assert paths == {path.relative_to(separate_classes) for path in separate_classes.rglob("*.class")}
    changed_classes = sorted(path.as_posix() for path in paths
                             if (shared_classes / path).read_bytes() != (separate_classes / path).read_bytes())
    assert changed_classes == ["dev/jinhyeon/notificationlab/campaign/batch/SharedCpuSystem.class"]
    shared_cpu = shared["mysqlResources"]["mysql"]["cpuSet"]
    separate_cpu = separate["mysqlResources"]["mysql"]["cpuSet"]
    assert shared_cpu == "0-3" and separate_cpu != shared_cpu
    for field in ("flags", "peerExperimentFlags"):
        assert not any(flag.startswith(MYSQL_CPU_FLAG) for flag in shared_settings[field])
        assert separate_settings[field].count(MYSQL_CPU_FLAG + separate_cpu) == 1
        separate_settings[field].remove(MYSQL_CPU_FLAG + separate_cpu)
    assert shared_settings == separate_settings
    assert datetime.fromisoformat(shared["finishUtc"]) <= datetime.fromisoformat(separate["startUtc"])
    return dict(conditions=shared_settings, runtimes=dict(shared=shared_runtime, separate=separate_runtime,
                                                         changedClasses=changed_classes),
                sharedCampaignCpu=shared, separateCampaignCpu=separate)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("output", type=Path)
    comparisons = parser.add_mutually_exclusive_group()
    comparisons.add_argument("--shared-100k-archive", type=Path)
    comparisons.add_argument("--campaign-cpu-control", type=Path)
    parser.add_argument("--dedicated-runtime", type=Path)
    parser.add_argument("--control-runtime", type=Path)
    parser.add_argument("--dedicated-directory", default="01-dedicated")
    args = parser.parse_args()
    if not __debug__:
        parser.error("Evidence verification requires Python assertions")
    if args.campaign_cpu_control:
        if args.dedicated_runtime is None or args.control_runtime is None:
            parser.error("A CPU comparison requires --dedicated-runtime and --control-runtime")
        result = compare_campaign_cpu(args.root, args.campaign_cpu_control, args.dedicated_runtime,
                                      args.control_runtime, args.dedicated_directory)
    elif args.shared_100k_archive:
        if args.dedicated_runtime is None:
            parser.error("A 100k comparison requires --dedicated-runtime")
        result = compare_100k(args.root, args.shared_100k_archive, args.dedicated_runtime, args.dedicated_directory)
    else:
        result = compare(args.root)
    args.output.write_text(json.dumps(result, indent=2, allow_nan=False) + "\n")
