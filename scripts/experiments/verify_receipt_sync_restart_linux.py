"""Run the same SIGKILL/replay probe on four local Docker CPUs with a 768 MiB cgroup."""
import argparse
import json
import subprocess
import tempfile
import uuid
from pathlib import Path

JRE = "eclipse-temurin:21-jre"
PYTHON = "registry.access.redhat.com/ubi9/ubi-init:9.8"


def docker(*args):
    return subprocess.check_output(["docker", *args], text=True).strip()


def verify(runtime, output, javac):
    runtime = runtime.resolve()
    output = output.resolve()
    output.mkdir(parents=True, exist_ok=False)
    probe = Path(__file__).with_name("verify_receipt_sync_restart.py").resolve()
    image_ids = {name: docker("image", "inspect", "--format", "{{.Id}}", name) for name in (JRE, PYTHON)}
    name = "notification-lab-receipt-" + uuid.uuid4().hex[:12]
    label = "notification-lab.experiment=" + name
    with tempfile.TemporaryDirectory(dir=output) as classes:
        subprocess.run([javac, "--release", "21", "-proc:none", "-cp", f"{runtime}/classes:{runtime}/lib/*",
                        "-d", classes, str(probe.with_name("ReceiptRestartMock.java"))], check=True)
        docker("volume", "create", "--label", label, name)
        try:
            # Docker populates a new named volume from the existing JRE directory in the measured image.
            docker("run", "--pull=never", "--rm", "--label", label, "--network=none", "-v", name + ":/opt/java/openjdk",
                   image_ids[JRE], "/bin/true")
            result = docker("run", "--pull=never", "--rm", "--label", label, "--network=none",
                            "--cpuset-cpus=0-3", "--memory=768m", "--memory-swap=1152m",
                            "-v", name + ":/opt/jre:ro", "-v", str(runtime) + ":/runtime:ro",
                            "-v", classes + ":/observer:ro", "-v", str(probe) + ":/probe.py:ro",
                            "-v", str(output) + ":/output", "--entrypoint", "/usr/bin/python3", image_ids[PYTHON],
                            "-B", "/probe.py", "/runtime", "/output/restart", "--java", "/opt/jre/bin/java",
                            "--observer-classes", "/observer")
            print(result)
            for size in (1, 5):
                row = json.loads((output / "restart" / f"{size}.json").read_bytes())
                assert row["system"] == "Linux"
                assert row["cgroup"] == {"memory.max": "805306368", "memory.swap.max": "402653184",
                                         "cpuset.cpus.effective": "0-3"}
            (output / "images.json").write_text(json.dumps(image_ids, indent=2) + "\n")
        finally:
            docker("volume", "rm", name)


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("Run with assertions enabled")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("runtime", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--javac", default="javac")
    args = parser.parse_args()
    verify(args.runtime, args.output, args.javac)
