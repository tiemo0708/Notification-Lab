"""Build diagnostic Mock classes on a copy of the 100k receipt-group runtime."""
import argparse
from pathlib import Path
import shutil
import subprocess
import tempfile

from run_direct_mock import receipt_wait_sources

ROOT = Path(__file__).resolve().parents[1]
EXPERIMENTS = Path("scripts/experiments")
PATCHES = ROOT / "docs/experiments"


def prepare(runtime, destination):
    if destination.exists() or not (runtime / "classes").is_dir():
        raise ValueError("Provide a receipt-group runtime and a new output directory")
    destination.parent.mkdir(parents=True, exist_ok=True)
    # git apply resolves --include against the enclosing worktree, so stage source patches outside it.
    with tempfile.TemporaryDirectory() as scratch, tempfile.TemporaryDirectory(dir=destination.parent) as staging:
        work = Path(scratch).resolve()
        mock_sources = receipt_wait_sources(work)
        isolated = EXPERIMENTS / "IsolatedCampaignMock.java"
        timing = EXPERIMENTS / "ReceiptGroupTiming.java"
        (work / EXPERIMENTS).mkdir(parents=True)
        for source in (isolated, timing):
            shutil.copyfile(ROOT / source, work / source)
        for layer in ("receipt-commit-segments", "file-io", "receipt-sync", "receipt-group-timing"):
            patch = PATCHES / f"s9-scheduled-campaign-{layer}.patch"
            subprocess.run(["git", "apply", "--no-index", "--include=" + str(isolated), patch], cwd=work, check=True)
        for layer in ("s9-campaign-slow-receipts.patch", "s9-campaign-slow-receipts-export.patch"):
            subprocess.run(["git", "apply", "--no-index", PATCHES / layer], cwd=work, check=True)
        output = Path(staging) / "runtime"
        shutil.copytree(runtime, output)
        classes = output / "classes"
        subprocess.run(["javac", "--release", "21", "-parameters", "-g", "-proc:none",
                        "-cp", f"{classes}:{output}/lib/*", "-d", classes, *mock_sources, work / timing,
                        work / isolated, ROOT / EXPERIMENTS / "DirectReceiptWait.java",
                        ROOT / EXPERIMENTS / "SlowCampaignRequests.java"], check=True)
        output.rename(destination)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("runtime", type=Path)
    parser.add_argument("destination", type=Path)
    options = parser.parse_args()
    prepare(options.runtime.resolve(), options.destination.resolve())
