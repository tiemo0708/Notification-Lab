"""Run the prepared synthetic campaign on a fresh, private Docker network."""

import argparse
from contextlib import ExitStack
import json
import os
from pathlib import Path
import secrets
import shutil
import subprocess
import uuid

from scripts.run_shared_cpu_comparison import IMAGES, KAFKA_ENV, docker, output, wait_ready


def build_runtime(root, base, runtime):
    shutil.copytree(base, runtime)
    mock = root / "src/mockServer/java/dev/jinhyeon/notificationmock"
    sources = [mock / name for name in ("PreparedPushBatch.java", "PreparedPushEndpoint.java")]
    sources.append(root / "scripts/experiments/PreparedCampaignTrial.java")
    subprocess.run(["javac", "--release", "21", "-parameters", "-proc:none", "-d", str(runtime / "classes"),
                    "-cp", f"{runtime}/classes:{runtime}/lib/*", *map(str, sources)], check=True, cwd=root)


def run(directory, base, targets, verify_restart):
    directory.mkdir(parents=True, exist_ok=False)
    runtime = directory / "runtime"
    build_runtime(Path(__file__).resolve().parent.parent, base, runtime)
    run_id = str(uuid.uuid4())
    network = "notification-lab-prepared-" + uuid.uuid4().hex[:12]
    label = f"notification-lab.experiment={network}"
    names = {role: f"{network}-{role}" for role in ("mysql", "kafka", "mock", "trial")}
    volume = f"{network}-receipts"
    env = dict(os.environ, MYSQL_ROOT_PASSWORD=secrets.token_hex(24), MYSQL_PASSWORD=secrets.token_hex(24))
    storage = ["--mount", f"type=volume,source={volume},target=/receipt"]
    classpath = ["-cp", "/runtime/classes:/runtime/lib/*"]
    images = {role: output("image", "inspect", "--format", "{{.Id}}", IMAGES[role]) for role in ("mysql", "kafka", "app")}

    with ExitStack() as cleanup:
        docker("network", "create", "--internal", "--label", label, network, stdout=subprocess.DEVNULL)
        cleanup.callback(docker, "network", "rm", network, stdout=subprocess.DEVNULL)
        docker("volume", "create", "--label", label, volume, stdout=subprocess.DEVNULL)
        cleanup.callback(docker, "volume", "rm", volume, stdout=subprocess.DEVNULL)

        def create(role, image, flags, command=()):
            name = names[role]
            if role == "trial":
                network_options = ["--network", "container:" + names["mock"]]
            else:
                network_options = ["--network", network, "--network-alias", role]
            docker("create", "--pull=never", "--name", name, "--label", label, *network_options,
                   *flags, images[image], *command, stdout=subprocess.DEVNULL, env=env)
            cleanup.callback(docker, "rm", "--force", "--volumes", name, stdout=subprocess.DEVNULL)
            return name

        mysql = create("mysql", "mysql", ["--cpus=2", "--memory=2g", "-e", "MYSQL_DATABASE=notification_lab",
                       "-e", "MYSQL_USER=notification_test", "-e", "MYSQL_PASSWORD", "-e", "MYSQL_ROOT_PASSWORD"],
                       ["--default-time-zone=+00:00", "--innodb-buffer-pool-size=536870912",
                        "--sync-binlog=1", "--innodb-flush-log-at-trx-commit=1"])
        kafka = create("kafka", "kafka", ["--cpus=1", "--memory=1g",
                       *(option for key, value in KAFKA_ENV.items() for option in ("-e", f"{key}={value}"))])
        mock = create("mock", "app", ["--cpus=3", "--memory=1g", *storage],
                      ["java", "-Xmx512m", *classpath,
                       "dev.jinhyeon.notificationmock.MockServerApplication", "--mock.prepared.enabled=true",
                       "--mock.prepared.campaign=" + run_id, "--mock.prepared.targets=" + str(targets),
                       "--mock.prepared.page-size=1000", "--mock.prepared.journal=/receipt/prepared",
                       "--mock.http.idempotency-file=/receipt/realtime/acceptances",
                       "--mock.http.response-delay-ms=1", "--logging.level.root=WARN", "--spring.main.banner-mode=off"])
        trial = create("trial", "app", ["--cpus=4", "--memory=2g", "-e", "MYSQL_PASSWORD",
                       "--mount", f"type=volume,source={volume},target=/receipt,readonly"],
                       ["java", "-Xmx1024m", *classpath,
                        "dev.jinhyeon.notificationlab.experiments.PreparedCampaignTrial",
                        run_id, str(targets), "/receipt/prepared", "/prepared-report.json"])
        for name in (mock, trial):
            docker("cp", str(runtime), name + ":/runtime")
        for name in (mysql, kafka, mock):
            docker("start", name, stdout=subprocess.DEVNULL)
        wait_ready(mysql, "sh", "-ec",
                   'MYSQL_PWD="$MYSQL_PASSWORD" mysql -h 127.0.0.1 -u notification_test notification_lab -Nse "SELECT 1"')
        wait_ready(kafka, "/opt/kafka/bin/kafka-topics.sh", "--bootstrap-server", "kafka:9094", "--list")
        print(f"Prepared campaign containers ready for {targets:,} synthetic targets", flush=True)
        try:
            with (directory / "console.log").open("w") as log:
                docker("start", "--attach", trial, stdout=log, stderr=subprocess.STDOUT, timeout=420)
        finally:
            with (directory / "mock.log").open("w") as log:
                docker("logs", mock, stdout=log, stderr=subprocess.STDOUT)
        docker("cp", trial + ":/prepared-report.json", str(directory / "result.json"))
        result = json.loads((directory / "result.json").read_text())
        if verify_restart:
            docker("kill", "--signal", "KILL", mock, stdout=subprocess.DEVNULL)
            docker("start", mock, stdout=subprocess.DEVNULL)
            docker("exec", mock, "java", *classpath, "dev.jinhyeon.notificationlab.experiments.PreparedCampaignTrial",
                   "--verify-mock-restart", run_id, str(targets), "/receipt/prepared", timeout=50)
            result["mockRestartReplayBatches"] = 2
            (directory / "result.json").write_text(json.dumps(result, indent=2) + "\n")
        print(json.dumps(result, indent=2), flush=True)
        if targets == 1_000_000 and not (result["within60Seconds"] and result["realtimeP95Within50Ms"]):
            raise SystemExit("The million-notification trial missed its latency objectives")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("base_runtime", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--targets", type=int, default=100_000, choices=(10_000, 100_000, 1_000_000))
    parser.add_argument("--verify-mock-restart", action="store_true",
                        help="Kill and restart only the disposable Mock, then verify two stored batches")
    args = parser.parse_args()
    run(args.output.resolve(), args.base_runtime.resolve(), args.targets, args.verify_mock_restart)
