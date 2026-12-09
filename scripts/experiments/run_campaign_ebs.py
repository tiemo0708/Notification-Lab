"""Compare shared and separate EBS storage on one Linux EC2 test host."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
import json
from pathlib import Path
import re
import subprocess
import sys
from threading import Event
import time

from scripts.run_shared_cpu_comparison import CAMPAIGN_HTTP_LIMIT, cpu_ids, mysql_flags
from .compare_campaign_http_concurrency import measured_http_worker
from .summarize_campaign_processes import read

NANOSECONDS = 1_000_000_000
WRITE_METRICS = {"writes": 4, "writeMilliseconds": 7, "busyMilliseconds": 9, "queueMilliseconds": 10}


def command(*args):
    return subprocess.check_output(args, text=True).strip()


def ebs_disk(storage):
    device, filesystem = command("findmnt", "-n", "-o", "MAJ:MIN,FSTYPE", "--target", str(storage)).split()
    tree = json.loads(command("lsblk", "--inverse", "--json", "--output", "NAME,TYPE,MODEL,SERIAL",
                              "/dev/block/" + device))
    matches = set()
    nodes = list(tree["blockdevices"])
    while nodes:
        node = nodes.pop()
        if node["type"] == "disk" and (node.get("model") or "").strip() == "Amazon Elastic Block Store":
            serial = (node.get("serial") or "").strip().lower()
            volume = re.fullmatch(r"vol-?([0-9a-f]{17}|[0-9a-f]{8})", serial)
            if volume:
                matches.add((node["name"], "vol-" + volume[1]))
        nodes.extend(node.get("children") or [])
    if len(matches) != 1:
        raise ValueError(f"Expected one identifiable EBS volume under {storage}")
    name, volume = matches.pop()
    return dict(name=name, volume=volume, mountDevice=device, filesystem=filesystem)


def verify_placement(mysql, shared, separate):
    if shared["volume"] != mysql["volume"] or separate["volume"] == mysql["volume"]:
        raise ValueError("The H2 directories must be on the shared EBS and a different EBS respectively")
    if shared["filesystem"] != separate["filesystem"]:
        raise ValueError("The two H2 directories must use the same filesystem type for this comparison")


def record_samples(path, disks, stop):
    rows = []
    while True:
        start = time.time_ns()
        counters = {
            name: list(map(int, Path("/sys/block", name, "stat").read_text().split())) for name in disks
        }
        finish = time.time_ns()
        rows.append(dict(wallNs=(start + finish) // 2, monotonicNs=time.monotonic_ns(),
                         sampleDurationNs=finish - start, disks=counters))
        if stop.is_set():
            break
        stop.wait(1)
    with path.open("x") as output:
        output.writelines(json.dumps(row) + "\n" for row in rows)


def disk_window(samples, start, end, disks):
    if not samples or not samples[0]["wallNs"] <= start < end <= samples[-1]["wallNs"]:
        raise ValueError("EBS samples did not cover the scheduled acceptance window")
    first = max(index for index, row in enumerate(samples) if row["wallNs"] <= start)
    last = next(index for index, row in enumerate(samples) if row["wallNs"] >= end)
    window = samples[first:last + 1]
    for before, after in zip(window, window[1:]):
        if (not 0 < after["wallNs"] - before["wallNs"] <= 3 * NANOSECONDS
                or after["monotonicNs"] <= before["monotonicNs"]):
            raise ValueError("EBS sample clock or interval changed during the acceptance window")
    elapsed = (window[-1]["monotonicNs"] - window[0]["monotonicNs"]) / NANOSECONDS
    metrics = {}
    for role, device in disks.items():
        endpoints = [row["disks"][device["name"]] for row in (window[0], window[-1])]
        counts = {label: endpoints[1][index] - endpoints[0][index] for label, index in WRITE_METRICS.items()}
        if min(counts.values()) < 0 or not counts["writes"]:
            raise ValueError(f"Missing or reset EBS writes for {role}")
        metrics[role] = dict(writes=counts["writes"], writeIops=counts["writes"] / elapsed,
                             writeAwaitMs=counts["writeMilliseconds"] / counts["writes"],
                             busyPercent=counts["busyMilliseconds"] / (elapsed * 10),
                             avgQueueDepth=counts["queueMilliseconds"] / (elapsed * 1000))
    return dict(samples=len(window), seconds=elapsed, leadMs=(start - window[0]["wallNs"]) / 1e6,
                tailMs=(window[-1]["wallNs"] - end) / 1e6, disks=metrics)


def collect_trial(root, mode, mysql, h2, sample_file):
    case, = root.glob("01-*")
    result, = (case / "reports").rglob("result.json")
    report, launch = read(result), read(case / "launch.json")
    proof, storage = read(root / "summary.json"), read(case / "storage.json")
    assert storage["layout"] == storage["h2"]["dockerMount"] == "bind"
    assert storage["mysql"]["dockerMount"] == "volume"
    assert storage["h2"]["device"] == h2["mountDevice"] and storage["mysql"]["device"] == mysql["mountDevice"]
    assert storage["h2"]["filesystem"] == h2["filesystem"]
    assert launch["mysqlOptions"] == mysql_flags(False)
    assert all(flags.count(CAMPAIGN_HTTP_LIMIT + "2") == 1 for flags in (launch["flags"], launch["peerExperimentFlags"]))
    assert proof["measured"] == proof["httpAudit"]["uniqueCampaign"] == 100_000
    assert proof["campaignRequestPartitions"] == proof["consumers"] == 4
    workers = {name: measured_http_worker(report["workerBefore"][name], worker, 2)
               for name, worker in report["retryEvidence"]["workers"].items()}
    assert set(workers) == {"campaign-a", "campaign-b"}
    deliveries = proof["deliveries"]
    assert proof["mockStats"]["storedAcceptances"] == deliveries["matchedReceipts"]
    assert proof["lag"] == 0 and proof["campaignOffsets"]["dlq"] == proof["realtimeOffsets"]["dlq"] == 0
    elapsed = proof["acceptanceMs"]["last"]
    scheduled = datetime.fromisoformat(report["scheduledAtUtc"].replace("Z", "+00:00"))
    start = round(scheduled.timestamp() * NANOSECONDS)
    roles = {"shared": mysql} if mode == "shared" else {"mysql": mysql, "h2": h2}
    samples = [json.loads(line) for line in sample_file.read_text().splitlines()]
    p95 = proof["mixedRealtimeApi"]["p95"]
    return dict(mode=mode, acceptanceMs=proof["acceptanceMs"], acceptedPerSecond=proof["acceptedPerSecond"],
                realtimeApi=proof["mixedRealtimeApi"], meetsLastAcceptance=elapsed <= 120_000, meetsRealtimeP95=p95 <= 50,
                meetsBoth=elapsed <= 120_000 and p95 <= 50, campaignAccepted=proof["measured"],
                matchedReceipts=deliveries["matchedReceipts"], extraAttempts=deliveries["attempts"] - deliveries["matchedReceipts"],
                idempotencyReplays=proof["mockStats"]["idempotencyReplays"],
                missingCampaign=proof["measured"] - proof["httpAudit"]["uniqueCampaign"],
                duplicateAcceptances=proof["mockStats"]["storedAcceptances"] - deliveries["matchedReceipts"],
                lag=proof["lag"], dlq=proof["campaignOffsets"]["dlq"] + proof["realtimeOffsets"]["dlq"],
                partitionsChecked=len(proof["partitionOffsets"]),
                workers=workers, diskWindow=disk_window(samples, start, start + round(elapsed * 1e6), roles),
                rawReportSha256=proof["rawReportSha256"], checkpointSha256=proof["checkpointSha256"])


def run_trial(args, mode, directory, mysql, h2):
    output = args.output / mode
    sample_path = args.output / f"{mode}-disk.jsonl"
    runner = Path(__file__).resolve().parents[1] / "run_shared_cpu_comparison.py"
    argv = [sys.executable, "-B", str(runner), str(args.runtime), str(output), str(args.synthetic_campaign_id_file),
            "--compare", "unforced-retry", "--request-partitions", "4", "--guarded-result-update", "false", "--http-cpu-window",
            "--isolated-roles", "--isolated-mock-memory-mib", "384", "--mock-memory-boundaries-only",
            "--campaign-precheck-batch", "true", "--precheck-100k", "--campaign-write-limit", "1",
            "--schedule-lead-seconds", "240", "--extended-timeouts", "--mock-checkpoint-minutes", "30",
            "--campaign-http-limit", "2", "--campaign-cpus", args.cpus, "--receipt-directory", str(directory)]
    stop = Event()
    with ThreadPoolExecutor(max_workers=1) as monitor:
        samples = monitor.submit(record_samples, sample_path, {mysql["name"], h2["name"]}, stop)
        try:
            subprocess.run(argv, check=True)
        finally:
            stop.set()
        samples.result()
    return collect_trial(output, mode, mysql, h2, sample_path)


def main():
    if not __debug__:
        raise RuntimeError("Evidence verification requires assertions")
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("runtime", "output", "synthetic_campaign_id_file", "shared_directory", "separate_directory"):
        parser.add_argument(name, type=Path)
    parser.add_argument("--cpus", default="0-1")
    parser.add_argument("--preflight", action="store_true", help="Check storage, CPU and paths without writing or running Docker containers")
    args = parser.parse_args()
    cpus = cpu_ids(args.cpus)
    if len(cpus) not in (2, 4) or not cpus <= cpu_ids(Path("/sys/devices/system/cpu/online").read_text().strip()):
        parser.error("Use two or four online CPUs on the EC2 host")
    for path in (args.shared_directory, args.separate_directory):
        if not path.is_absolute() or not path.is_dir() or any(path.iterdir()) or "," in str(path):
            parser.error("Each receipt directory must be an absolute, empty directory without commas")
    docker_root = command("docker", "info", "--format", "{{.DockerRootDir}}")
    mysql, shared, separate = (ebs_disk(path) for path in (docker_root, args.shared_directory, args.separate_directory))
    verify_placement(mysql, shared, separate)
    placement = dict(mysql=mysql, sharedH2=shared, separateH2=separate)
    if args.preflight:
        print(json.dumps(placement, indent=2))
        return
    args.output.mkdir(parents=True, exist_ok=False)
    (args.output / "placement.json").write_text(json.dumps(placement, indent=2) + "\n")
    shared_run = run_trial(args, "shared", args.shared_directory, mysql, shared)
    separate_run = run_trial(args, "separate", args.separate_directory, mysql, separate)
    runs = [args.output / mode for mode in ("shared", "separate")]
    assert read(runs[0] / "environment.json") == read(runs[1] / "environment.json")
    launches = [read(next(run.rglob("launch.json"))) for run in runs]
    assert {key: val for key, val in launches[0].items() if key != "startedUtc"} == {
        key: val for key, val in launches[1].items() if key != "startedUtc"
    }
    result = dict(runs=[shared_run, separate_run])
    (args.output / "verified.json").write_text(json.dumps(result, indent=2, allow_nan=False) + "\n")


if __name__ == "__main__":
    main()
