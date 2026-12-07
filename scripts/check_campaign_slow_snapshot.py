"""Fail only the slow-receipt export and verify the isolated Mock still acknowledges its real HTTP acceptance."""
import argparse
from pathlib import Path
import subprocess
import tempfile
import uuid

from run_shared_cpu_comparison import IMAGES


def check(runtime):
    source = Path(__file__).resolve().parent / "experiments/SlowCampaignSnapshotCheck.java"
    with tempfile.TemporaryDirectory() as scratch:
        subprocess.run(["javac", "--release", "21", "-proc:none", "-cp", f"{runtime}/classes:{runtime}/lib/*",
                        "-d", scratch, source], check=True)
        command = ["docker", "run", "--rm", "--pull=never", "--network", "none", "--workdir", "/lab",
                   "--tmpfs", "/lab/shared", "--memory=384m", "-v", f"{runtime}:/runtime:ro",
                   "-v", f"{scratch}:/probe:ro", "-e", "CAMPAIGN_EXPERIMENT_FIXED_ID=" + str(uuid.uuid4()),
                   IMAGES["app"], "java", "-Xmx128m", "-Dcampaign.delivery.targets=100000",
                   "-Dcampaign.delivery.load=true", "-Dcampaign.delivery.slowReceipts=true",
                   "-cp", "/probe:/runtime/classes:/runtime/lib/*",
                   "dev.jinhyeon.notificationlab.campaign.batch.SlowCampaignSnapshotCheck"]
        subprocess.run(command, check=True, timeout=65)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("runtime", type=Path)
    check(parser.parse_args().runtime.resolve())
