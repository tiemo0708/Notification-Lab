"""Run two local 100k campaign pairs with a fixed quiet interval before each pair."""
import argparse
import os
from pathlib import Path
import subprocess
import sys
import time

from run_shared_cpu_comparison import IMAGES, output, utc, write_json


FLAGS = (
    "--compare unforced-retry --request-partitions 4 --guarded-result-update false "
    "--http-cpu-window --isolated-roles --isolated-mock-memory-mib 768 "
    "--mock-memory-boundaries-only --campaign-precheck-batch true --precheck-100k "
    "--receipt-sync-batch-size 5 --receipt-group-timing --slow-receipts "
    "--receipt-storage volume --file-io"
).split()
REST_SECONDS = 120


def require_idle():
    if output("ps", "-q"):
        raise RuntimeError("The paired campaign needs the local Docker VM to have no other running containers")


def vm_snapshot():
    # One network-isolated, read-only container reads VM-wide, non-identifying counters.
    data = output("run", "--rm", "--pull=never", "--network", "none", "--read-only",
                  IMAGES["redis"], "sh", "-ec",
                  "awk '/^btime / {print $1, $2}' /proc/stat; "
                  "awk '/^(MemAvailable|Dirty|Writeback):/ {print $1, $2}' /proc/meminfo; "
                  "awk '{print $1, $NF}' /proc/pressure/io")
    return {key.rstrip(":"): int(value.removeprefix("total="))
            for key, value in (line.split() for line in data.splitlines())}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("runtime", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("synthetic_campaign_id_file", type=Path)
    args = parser.parse_args()
    context = os.environ.get("DOCKER_CONTEXT")
    endpoint = os.environ.get("DOCKER_HOST")
    if context or not endpoint:
        selected = [context] if context else []
        endpoint = output("context", "inspect", "--format", "{{.Endpoints.docker.Host}}", *selected)
    if not endpoint.startswith("unix://"):
        parser.error("This benchmark requires a local Unix Docker socket")
    require_idle()
    args.output.mkdir(parents=True, exist_ok=False)
    session = dict(restSeconds=REST_SECONDS, conditioning=[], rounds=[])

    def save():
        pending = args.output / "sessions.tmp"
        write_json(pending, session)
        pending.replace(args.output / "sessions.json")

    driver = Path(__file__).with_name("run_shared_cpu_comparison.py")
    for pair in (1, 2):
        require_idle()
        condition = dict(pair=pair, before=vm_snapshot(), startedUtc=utc())
        session["conditioning"].append(condition)
        save()
        print(f"Pair {pair}: idle {REST_SECONDS}s", flush=True)
        start = time.monotonic()
        time.sleep(REST_SECONDS)
        condition.update(elapsedSeconds=time.monotonic() - start, finishedUtc=utc(), after=vm_snapshot())
        save()
        for position in ("first", "repeat"):
            require_idle()
            name = f"pair-{pair}-{position}"
            row = dict(pair=pair, position=position, directory=name, startedUtc=utc())
            session["rounds"].append(row)
            save()
            print(f"Starting {name}", flush=True)
            with (args.output / (name + ".log")).open("w") as log:
                result = subprocess.run([sys.executable, "-B", driver, args.runtime, args.output / name,
                                         args.synthetic_campaign_id_file, *FLAGS], stdout=log, stderr=subprocess.STDOUT)
            row.update(finishedUtc=utc(), exitCode=result.returncode)
            save()
            if result.returncode:
                raise RuntimeError(f"{name} exited with {result.returncode}. Evidence retained in {args.output}")
    require_idle()


if __name__ == "__main__":
    main()
