"""Hold a local Mock checkpoint, verify real HTTP timeouts and reconcile the retry receipts."""
import argparse
from pathlib import Path
import subprocess
import tempfile

from experiments.direct_receipt_wait import verify_store_control
from run_direct_mock import PROBE, receipt_wait_sources


def check(runtime, output):
    with tempfile.TemporaryDirectory() as temp:
        source = Path(temp)
        classes = source / "classes"
        classes.mkdir()
        classpath = f"{runtime / 'classes'}:{runtime / 'lib' / '*'}"
        probes = [*receipt_wait_sources(source), PROBE.with_name("DirectReceiptWait.java"),
                  PROBE.with_name("DirectReceiptWaitCheck.java")]
        subprocess.run(["javac", "--release", "21", "-proc:none", "-parameters", "-g", "-cp", classpath,
                        "-d", classes, *probes], check=True)
        subprocess.run(["java", "-cp", f"{classes}:{classpath}", "dev.jinhyeon.notificationmock.DirectReceiptWaitCheck",
                        output], check=True, timeout=60)
    return verify_store_control(output / "check.json")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("runtime", type=Path)
    parser.add_argument("output", type=Path, help="New directory for the synthetic H2 store and evidence")
    args = parser.parse_args()
    print(check(args.runtime.resolve(), args.output.resolve()))
