"""Run a direct HTTP Mock trial with the scheduled experiment's instrumented runtime."""
import argparse
from contextlib import ExitStack
import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import secrets
import shutil
import subprocess
import tempfile
import uuid

from experiments.summarize_campaign_processes import binary_manifest
from run_shared_cpu_comparison import IMAGES, docker, grant_file_observer, mysql_flags, output, utc, wait_ready, write_json

MAIN = "dev.jinhyeon.notificationlab.campaign.batch.DirectMockAcceptance"
PROBE = Path(__file__).resolve().parent / "experiments" / "DirectMockAcceptance.java"
GROUP_PROBE = PROBE.with_name("DirectMockReceiptTrial.java")
FEED = PROBE.with_name("DirectReceiptFeed.java")
DB_PROBE = PROBE.with_name("DirectWorkerMysqlLoad.java")
FILE_PROBE = PROBE.with_name("CampaignFileIo.java")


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


def backing_mount(mountinfo, filename):
    """Return the most specific kernel mount containing the known container path."""
    path = PurePosixPath(filename)
    candidates = []
    for line in mountinfo.splitlines():
        before, after = line.split(" - ", 1)
        fields = before.split()
        point = PurePosixPath(fields[4])
        if path.is_relative_to(point):
            candidates.append((len(point.parts), dict(mountPoint=str(point), device=fields[2],
                                                       filesystem=after.split()[0], writable="rw" in fields[5].split(","))))
    return max(candidates, key=lambda candidate: candidate[0])[1]


def storage_evidence(container, filename, destination, *, expected_volume=None):
    wait_ready(container, "test", "-s", filename)
    mount = backing_mount(output("exec", container, "cat", "/proc/self/mountinfo"), filename)
    mounts = json.loads(output("inspect", "--format", "{{json .Mounts}}", container))
    covering = [m for m in mounts if PurePosixPath(filename).is_relative_to(m["Destination"])]
    if mount["mountPoint"] != destination or not mount["writable"]:
        raise RuntimeError(f"Unexpected kernel mount for {filename}: {mount}")
    if destination == "/":
        if covering:
            raise RuntimeError(f"Expected the container writable layer for {filename}")
        return dict(file=filename, dockerMount="writable-layer", **mount)
    entry = next((m for m in covering if m["Destination"] == destination), {})
    if (entry.get("Type") != "volume" or entry.get("Driver") != "local" or not entry.get("RW")
            or (expected_volume is not None and entry.get("Name") != expected_volume)):
        raise RuntimeError(f"Expected a writable local volume at {destination}")
    return dict(file=filename, dockerMount="volume", volumeDriver=entry["Driver"], **mount)


def receipt_wait_sources(directory):
    root = PROBE.parents[2]
    package = Path("src/mockServer/java/dev/jinhyeon/notificationmock")
    files = [package / (name + ".java") for name in ("MockPushEndpoint", "MockAcceptanceStore")]
    (directory / package).mkdir(parents=True)
    for file in files:
        shutil.copyfile(root / file, directory / file)
    includes = ["--include=" + str(file) for file in files]
    for patch in ("s9-scheduled-campaign-receipt-group-timing.patch", "s9-direct-receipt-wait.patch"):
        subprocess.run(["git", "apply", "--no-index", *includes, root / "docs/experiments" / patch],
                       cwd=directory, check=True)
    return [directory / file for file in files]


def run_grouped(runtime, directory, campaign_file, *, mysql_load=False, resource_waits=False, receipt_storage=None,
                timeout_io=False, inject_timeout=False, receipt_wait=False):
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
    jobs = (*roles, "db-load") if mysql_load else roles
    names = {role: label + "-" + role for role in (*jobs, "mysql")}
    labels = ["--label", "notification-lab.experiment=" + label]
    probes = [PROBE, GROUP_PROBE, FEED, FILE_PROBE, PROBE.with_name("DirectHttpWindow.java"),
              PROBE.with_name("DirectTimeoutIo.java"), PROBE.with_name("DirectReceiptWait.java")] + ([DB_PROBE] if mysql_load else [])
    db_env = dict(os.environ, MYSQL_PASSWORD=secrets.token_hex(24), MYSQL_ROOT_PASSWORD=secrets.token_hex(24))
    if resource_waits and mysql_load:
        db_env["LAB_IO_PASSWORD"] = secrets.token_hex(24)
    mysql = {}
    if mysql_load:
        mysql = dict(imageId=output("image", "inspect", IMAGES["mysql"], "--format", "{{.Id}}"),
                     tag=IMAGES["mysql"], cpus=2, ramMiB=2048, jdbcLanes=4, batchSize=5,
                     receiptFeed="Linux shared memory; one writer per lane", cleanRestartAfterSeeding=True)
    launch = dict(startedUtc=utc(), runtime=binary_manifest(runtime),
               imageId=image, localUnixSocket=True, roles=list(roles), cpus="0-3", network="none + shared loopback",
               targets=100_000, warm=2400, clientProcesses=2, sendersPerClient=2, mockRamMiB=768,
               mockSwapMiB=384, mockMaxHeapMiB=128, receiptSyncBatchSize=5, receiptSyncWaitMs=1,
               **({"resourceWaits": dict(jfrRepository="/dev/shm", markEvery=2000, linuxEvery=10000,
                                         mysqlFileHistory=mysql_load)} if resource_waits else {}),
               **({"receiptStorage": receipt_storage} if receipt_storage else {}),
               **({"timeoutIo": dict(sampleMs=200, lookbackMs=4000, followMs=1400,
                                     responseTimeoutMs=1000, injected=inject_timeout)} if timeout_io else {}),
               **({"workerMysql": mysql} if mysql_load else {}))
    with tempfile.TemporaryDirectory() as compiled, ExitStack() as cleanup:
        if receipt_wait:
            source_dir = Path(cleanup.enter_context(tempfile.TemporaryDirectory()))
            probes.extend(receipt_wait_sources(source_dir))
            launch["receiptWait"] = dict(groupHistory=8192, waitsPerRequest=32)
        launch["sources"] = {p.name: hashlib.sha256(p.read_bytes()).hexdigest() for p in probes}
        write_json(directory / "launch.json", launch)
        subprocess.run(["javac", "--release", "21", "-proc:none", *(["-parameters", "-g"] if receipt_wait else []), "-d", compiled, "-cp",
                        f"{runtime / 'classes'}:{runtime / 'lib' / '*'}", *map(str, probes)], check=True)
        docker("volume", "create", *labels, label, stdout=subprocess.DEVNULL)
        cleanup.callback(docker, "volume", "rm", label, stdout=subprocess.DEVNULL)
        receipt_volume = label + "-receipts"
        if receipt_storage == "volume":
            docker("volume", "create", "--driver", "local", *labels, receipt_volume, stdout=subprocess.DEVNULL)
            cleanup.callback(docker, "volume", "rm", receipt_volume, stdout=subprocess.DEVNULL)
        def create_job(role):
            name = names[role]
            mock = role == "mock"
            net = "none" if mock else "container:" + names["mock"]
            memory = ["--memory=768m", "--memory-swap=1152m"] if mock else ["--memory=448m"]
            heap = ["-Xms64m", "-Xmx128m"] if mock else ["-Xms96m", "-Xmx320m"]
            if role in ("0", "1"):
                heap += ["-Ddirect.failureSlot=" + role]
            if timeout_io and role in roles:
                heap += ["-Ddirect.timeoutIo=true"]
            if inject_timeout and mock:
                heap += ["-Ddirect.injectTimeout=true"]
            if receipt_wait and mock:
                heap += ["-Ddirect.receiptWait=true"]
            options = (["--ipc=shareable"] if mock else ["--ipc=container:" + names["mock"]]) if mysql_load else []
            if mock and receipt_storage == "volume":
                options += ["--mount", f"type=volume,source={receipt_volume},target=/lab/.mock-data,volume-nocopy"]
            if resource_waits and mock:
                options += ["--cgroupns=host"]
                heap += ["-Dcampaign.delivery.fileIo=true", "-XX:FlightRecorderOptions=repository=/dev/shm"]
                if mysql_load:
                    options += ["-e", "LAB_IO_PASSWORD"]
            entry = "dev.jinhyeon.notificationlab.campaign.batch.DirectMockReceiptTrial"
            if role == "db-load":
                entry = "dev.jinhyeon.notificationlab.worker.DirectWorkerMysqlLoad"
                options += ["-e", "MYSQL_PASSWORD"]
            docker("create", "--name", name, *labels, "--pull=never", "--network", net, "--cpuset-cpus", "0-3",
                   *options, *memory, "--volume", label + ":/lab/shared", "--workdir=/lab", image, "java", *heap,
                   "-XX:ActiveProcessorCount=4", "-Dcampaign.delivery.precheck100k=true",
                   *(["-Ddirect.workerMysqlLoad=true"] if mysql_load else []),
                   "-Dcampaign.delivery.receiptGroupTiming=true", "-cp", "/probe:/runtime/classes:/runtime/lib/*",
                   entry, role, stdout=subprocess.DEVNULL, env=db_env)
            cleanup.callback(docker, "rm", "--force", "--volumes", name, stdout=subprocess.DEVNULL)
            docker("cp", str(runtime), name + ":/runtime")
            docker("cp", compiled, name + ":/probe")
            docker("cp", str(campaign_file), name + ":/campaign-id")
            docker("start", name, stdout=subprocess.DEVNULL)
        states = {}
        try:
            create_job("mock")
            if mysql_load:
                db = names["mysql"]
                docker("create", "--pull=never", "--name", db, *labels, "--network", "container:" + names["mock"],
                       *(["--cgroupns=host"] if resource_waits else []),
                       "--cpuset-cpus", "0-3", "--cpus=2", "--memory=2g", "-e", "MYSQL_DATABASE=notification_lab",
                       "-e", "MYSQL_USER=notification_test", "-e", "MYSQL_PASSWORD", "-e", "MYSQL_ROOT_PASSWORD",
                       mysql["imageId"], *mysql_flags(resource_waits),
                       *(["--performance-schema-consumer-events-waits-history=ON",
                          "--performance-schema-instrument=wait/synch/cond/sql/Item_func_sleep::cond=ON"] if timeout_io else []),
                       stdout=subprocess.DEVNULL, env=db_env)
                cleanup.callback(docker, "rm", "--force", "--volumes", db, stdout=subprocess.DEVNULL)
                mysql_ready = ["sh", "-ec", 'MYSQL_PWD="$MYSQL_PASSWORD" mysql -h 127.0.0.1 -u notification_test notification_lab -Nse "SELECT 1"']
                docker("start", db, stdout=subprocess.DEVNULL)
                wait_ready(db, *mysql_ready)
                create_job("db-load")
                docker("exec", names["db-load"], "sh", "-ec",
                       "until test -f /lab/shared/db-prepared; do test ! -f /lab/shared/mock-failed; sleep 1; done", timeout=500)
                docker("stop", "--timeout", "90", db, stdout=subprocess.DEVNULL)
                if output("inspect", "--format", "{{.State.ExitCode}}", db) != "0":
                    raise RuntimeError("MySQL did not shut down cleanly after preparation")
                docker("start", db, stdout=subprocess.DEVNULL)
                wait_ready(db, *mysql_ready)
                if resource_waits:
                    grant_file_observer(db, db_env, clock_markers=timeout_io)
                    group = output("exec", db, "cat", "/proc/1/cgroup")
                    if not group.startswith("0::/") or group == "0::/":
                        raise RuntimeError("Expected a dedicated MySQL cgroup")
                    docker("exec", "-i", names["mock"], "sh", "-ec", "cat > /lab/shared/mysql-cgroup",
                           input=group + "\n")
                docker("exec", names["db-load"], "sh", "-ec",
                       "echo true > /lab/shared/db-resumed.tmp && mv /lab/shared/db-resumed.tmp /lab/shared/db-resumed")
            if receipt_storage:
                volume = receipt_storage == "volume"
                h2 = storage_evidence(names["mock"], "/lab/.mock-data/acceptances.mv.db",
                                      "/lab/.mock-data" if volume else "/", expected_volume=receipt_volume if volume else None)
                storage = dict(layout=receipt_storage, engineDriver=output("info", "--format", "{{.Driver}}"), h2=h2)
                if mysql_load:
                    storage["mysql"] = storage_evidence(names["mysql"], "/var/lib/mysql/ibdata1", "/var/lib/mysql")
                write_json(directory / "storage.json", storage)
            for role in ("0", "1"):
                create_job(role)
            for role in jobs:
                docker("wait", names[role], stdout=subprocess.DEVNULL, timeout=780)
                state = json.loads(output("inspect", "--format", "{{json .State}}", names[role]))
                states[role] = {k: state[k] for k in ("Status", "ExitCode", "OOMKilled")}
                if states[role] != {"Status": "exited", "ExitCode": 0, "OOMKilled": False}:
                    if role == "mock":
                        for partial in ("partial-mock-acceptance.json", *(("direct-io-tail.json",) if timeout_io else ())):
                            subprocess.run(["docker", "cp", names["mock"] + ":/lab/" + partial, str(directory / partial)],
                                           stdout=subprocess.DEVNULL)
                    raise RuntimeError(f"{role} failed; see the trial logs")
            for file in ("report.json", "receipt-groups.bin", *(("file-io.json",) if resource_waits else ())):
                docker("cp", names["mock"] + ":/lab/" + file, str(directory / file))
            if mysql_load:
                for file in ("db-report.json", "db-commits.bin"):
                    docker("cp", names["db-load"] + ":/lab/" + file, str(directory / file))
                docker("stop", "--timeout", "90", db, stdout=subprocess.DEVNULL)
                state = json.loads(output("inspect", "--format", "{{json .State}}", db))
                states["mysql"] = {k: state[k] for k in ("Status", "ExitCode", "OOMKilled")}
                if states["mysql"] != {"Status": "exited", "ExitCode": 0, "OOMKilled": False}:
                    raise RuntimeError("MySQL did not stop cleanly")
            if timeout_io:
                # All original completion artifacts have already been recovered, even if the optional export failed.
                docker("cp", names["mock"] + ":/lab/direct-io-tail.json", str(directory / "direct-io-tail.json"))
        finally:
            write_json(directory / "finish.json", dict(finishedUtc=utc(), states=states))
            for role in (*jobs, *(("mysql",) if mysql_load else ())):
                with (directory / (role + ".log")).open("w") as log:
                    subprocess.run(["docker", "logs", names[role]], stdout=log, stderr=subprocess.STDOUT)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("runtime", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("synthetic_campaign_id_file", type=Path)
    parser.add_argument("--grouped-100k", action="store_true", help="Pin the isolated receipt Mock to 768 MiB and send 100k")
    parser.add_argument("--worker-mysql-load", action="store_true", help="Run worker claim and result transactions alongside direct HTTP")
    parser.add_argument("--resource-waits", action="store_true", help="Measure receipt file flushes and cgroup CPU/I/O waits")
    parser.add_argument("--receipt-storage", choices=("layer", "volume"), help="Select and verify the H2 receipt file mount")
    parser.add_argument("--timeout-io", action="store_true", help="Capture file syncs and VM disk waits around an interruption")
    parser.add_argument("--inject-timeout", action="store_true", help="Hold one synthetic Mock reply for a timeout rehearsal")
    parser.add_argument("--receipt-wait", action="store_true", help="Match the failing HTTP call to its receipt group and store monitor waits")
    args = parser.parse_args()
    if (args.worker_mysql_load or args.resource_waits or args.receipt_storage) and not args.grouped_100k:
        parser.error("--worker-mysql-load, --resource-waits and --receipt-storage require --grouped-100k")
    if args.timeout_io and not (args.worker_mysql_load and args.resource_waits):
        parser.error("--timeout-io requires --worker-mysql-load and --resource-waits")
    if args.inject_timeout and not args.timeout_io:
        parser.error("--inject-timeout requires --timeout-io")
    if args.receipt_wait and not args.timeout_io:
        parser.error("--receipt-wait requires --timeout-io")
    paths = (args.runtime.resolve(), args.output, args.synthetic_campaign_id_file.resolve())
    if args.grouped_100k:
        run_grouped(*paths, mysql_load=args.worker_mysql_load, resource_waits=args.resource_waits,
                    receipt_storage=args.receipt_storage, timeout_io=args.timeout_io, inject_timeout=args.inject_timeout,
                    receipt_wait=args.receipt_wait)
    else:
        run(*paths)
