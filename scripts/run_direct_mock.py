"""Run one direct 10k HTTP Mock trial on the scheduled experiment's instrumented runtime."""
import argparse
import hashlib
import json
from pathlib import Path
import subprocess
import tempfile
import uuid

from experiments.summarize_campaign_processes import binary_manifest
from run_shared_cpu_comparison import IMAGES, docker, output, utc, write_json

MAIN = "dev.jinhyeon.notificationlab.campaign.batch.DirectMockAcceptance"
PROBE = Path(__file__).resolve().parent / "experiments" / "DirectMockAcceptance.java"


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


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("runtime", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("synthetic_campaign_id_file", type=Path)
    args = parser.parse_args()
    run(args.runtime.resolve(), args.output, args.synthetic_campaign_id_file.resolve())
