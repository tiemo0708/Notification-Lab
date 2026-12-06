"""Run a direct HTTP Mock trial with the scheduled experiment's instrumented runtime."""
import argparse
from contextlib import ExitStack
import hashlib
import json
import os
from pathlib import Path
import subprocess
import tempfile
import uuid

from experiments.summarize_campaign_processes import binary_manifest
from run_shared_cpu_comparison import IMAGES, docker, output, utc, write_json

MAIN = "dev.jinhyeon.notificationlab.campaign.batch.DirectMockAcceptance"
PROBE = Path(__file__).resolve().parent / "experiments" / "DirectMockAcceptance.java"
GROUP_PROBE = PROBE.with_name("DirectMockReceiptTrial.java")


def run(runtime, directory, campaign_file):
    uuid.UUID(campaign_file.read_text().strip())
    manifest = binary_manifest(runtime)
    image_id = output("image", "inspect", IMAGES["app"], "--format", "{{.Id}}")
    host = json.loads(output("info", "--format",
                             '{"vcpus":{{.NCPU}},"memoryBytes":{{.MemTotal}},"architecture":"{{.Architecture}}"}'))
    directory.mkdir(parents=True, exist_ok=False)
    name = "notification-lab-direct-" + uuid.uuid4().hex[:12]
    with tempfile.TemporaryDirectory() as temp:
        subprocess.run(["javac", "--release", "21", "-proc:none", "-d", temp, "-cp",
                        f"{runtime / 'classes'}:{runtime / 'lib' / '*'}", str(PROBE)], check=True)
        write_json(directory / "launch.json", dict(
            startedUtc=utc(), runtime=manifest, directProbeSourceSha256=hashlib.sha256(PROBE.read_bytes()).hexdigest(),
            mockConfigResourceSha256=hashlib.sha256((runtime / "classes" / "mock-server.yml").read_bytes()).hexdigest(),
            image=IMAGES["app"], imageId=image_id, docker=host, cpuSet="0-3", memoryLimitMiB=2048,
            network="none (loopback)", clientProcesses=2, sendersPerClient=2, warmTargets=2400, measuredTargets=10000))
        docker("create", "--name", name, "--label", "notification-lab.experiment=" + name, "--pull=never",
               "--network", "none", "--cpuset-cpus", "0-3", "--memory=2g", "--workdir=/lab", image_id,
               "java", "-Xms128m", "-Xmx768m", "-XX:ActiveProcessorCount=4", "-cp",
               "/probe:/runtime/classes:/runtime/lib/*", MAIN, stdout=subprocess.DEVNULL)
        try:
            docker("cp", str(runtime), name + ":/runtime")
            docker("cp", temp, name + ":/probe")
            docker("cp", str(campaign_file), name + ":/campaign-id")
            with (directory / "console.log").open("w") as log:
                result = subprocess.run(["docker", "start", "--attach", name], stdout=log, stderr=subprocess.STDOUT, timeout=300)
            state = json.loads(output("inspect", "--format", "{{json .State}}", name))
            write_json(directory / "finish.json", dict(finishedUtc=utc(), exitCode=state["ExitCode"], oomKilled=state["OOMKilled"]))
            if result.returncode or state["Status"] != "exited" or state["ExitCode"] or state["OOMKilled"]:
                raise RuntimeError(f"Direct Mock trial failed; see {directory / 'console.log'}")
            docker("cp", name + ":/lab/report.json", str(directory / "report.json"))
        finally:
            docker("rm", "--force", "--volumes", name, stdout=subprocess.DEVNULL)


def run_grouped(runtime, directory, campaign_file):
    uuid.UUID(campaign_file.read_text().strip())
    endpoint = os.environ.get("DOCKER_HOST")
    if os.environ.get("DOCKER_CONTEXT") or not endpoint:
        endpoint = output("context", "inspect", "--format", "{{.Endpoints.docker.Host}}")
    if not endpoint.startswith("unix://"):
        raise ValueError("This experiment requires a local Docker socket")
    directory.mkdir(parents=True, exist_ok=False)
    image = output("image", "inspect", IMAGES["app"], "--format", "{{.Id}}")
    label = "notification-lab-direct-" + uuid.uuid4().hex[:12]
    roles = ("mock", "0", "1")
    names = {role: label + "-" + role for role in roles}
    labels = ["--label", "notification-lab.experiment=" + label]
    write_json(directory / "launch.json", dict(startedUtc=utc(), runtime=binary_manifest(runtime),
               sources={p.name: hashlib.sha256(p.read_bytes()).hexdigest() for p in (PROBE, GROUP_PROBE)},
               imageId=image, localUnixSocket=True, roles=list(roles), cpus="0-3", network="none + shared loopback",
               targets=100_000, warm=2400, clientProcesses=2, sendersPerClient=2, mockRamMiB=768,
               mockSwapMiB=384, mockMaxHeapMiB=128, receiptSyncBatchSize=5, receiptSyncWaitMs=1))
    with tempfile.TemporaryDirectory() as compiled, ExitStack() as cleanup:
        subprocess.run(["javac", "--release", "21", "-proc:none", "-d", compiled, "-cp",
                        f"{runtime / 'classes'}:{runtime / 'lib' / '*'}", str(PROBE), str(GROUP_PROBE)], check=True)
        docker("volume", "create", *labels, label, stdout=subprocess.DEVNULL)
        cleanup.callback(docker, "volume", "rm", label, stdout=subprocess.DEVNULL)
        for role in roles:
            name = names[role]
            mock = role == "mock"
            net = "none" if mock else "container:" + names["mock"]
            memory = ["--memory=768m", "--memory-swap=1152m"] if mock else ["--memory=448m"]
            heap = ["-Xms64m", "-Xmx128m"] if mock else ["-Xms96m", "-Xmx320m"]
            docker("create", "--name", name, *labels, "--pull=never", "--network", net, "--cpuset-cpus", "0-3",
                   *memory, "--volume", label + ":/lab/shared", "--workdir=/lab", image, "java", *heap,
                   "-XX:ActiveProcessorCount=4", "-Dcampaign.delivery.precheck100k=true",
                   "-Dcampaign.delivery.receiptGroupTiming=true", "-cp", "/probe:/runtime/classes:/runtime/lib/*",
                   "dev.jinhyeon.notificationlab.campaign.batch.DirectMockReceiptTrial", role, stdout=subprocess.DEVNULL)
            cleanup.callback(docker, "rm", "--force", "--volumes", name, stdout=subprocess.DEVNULL)
            docker("cp", str(runtime), name + ":/runtime")
            docker("cp", compiled, name + ":/probe")
            docker("cp", str(campaign_file), name + ":/campaign-id")
            docker("start", name, stdout=subprocess.DEVNULL)
        states = {}
        try:
            for role in roles:
                docker("wait", names[role], stdout=subprocess.DEVNULL, timeout=780)
                state = json.loads(output("inspect", "--format", "{{json .State}}", names[role]))
                states[role] = {k: state[k] for k in ("Status", "ExitCode", "OOMKilled")}
                if states[role] != {"Status": "exited", "ExitCode": 0, "OOMKilled": False}:
                    raise RuntimeError(f"{role} failed; see the trial logs")
            for file in ("report.json", "receipt-groups.bin"):
                docker("cp", names["mock"] + ":/lab/" + file, str(directory / file))
        finally:
            write_json(directory / "finish.json", dict(finishedUtc=utc(), states=states))
            for role in roles:
                with (directory / (role + ".log")).open("w") as log:
                    docker("logs", names[role], stdout=log, stderr=subprocess.STDOUT)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("runtime", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("synthetic_campaign_id_file", type=Path)
    parser.add_argument("--grouped-100k", action="store_true", help="Pin the isolated receipt Mock to 768 MiB and send 100k")
    args = parser.parse_args()
    selected = run_grouped if args.grouped_100k else run
    selected(args.runtime.resolve(), args.output, args.synthetic_campaign_id_file.resolve())
