"""Run the scheduled 10k campaign on private, CPU-pinned Linux containers.

The runtime directory contains classes/ and lib/ from the scheduled benchmark
with s9-scheduled-campaign-shared-cpuset.patch applied. The campaign-rate
comparison additionally uses s9-scheduled-campaign-four-cpu-quota.patch.
The campaign-processes comparison uses s9-scheduled-campaign-two-processes.patch
and scripts/experiments/CampaignWorkerProcesses.java. The warm-http diagnostic also
uses s9-scheduled-campaign-warm-http.patch, WarmHttpTimings.java and TimedLeaseManager.java.
The warm-routing comparison also requires s9-scheduled-campaign-warm-routing.patch.
For warm-partitions, apply s9-scheduled-campaign-warm-partitions.patch and compile
CampaignWarmupPartitions.java, CampaignWorkerProcesses.java and the current WarmHttpTimings.java.
For response-retry, also apply s9-scheduled-campaign-single-response-retry.patch and compile
CampaignRetryEvidence.java and DelayedCampaignResponse.java. For unforced-retry, add
s9-scheduled-campaign-unforced-retry.patch and compile UnforcedCampaignEvidence.java.
For --guarded-result-update, use the result-SQL tracing runtime and apply
s9-scheduled-campaign-guarded-result-update.patch to its WorkerStore and DeliveryTiming sources.
For --http-cpu-window, add CampaignCpuWindow.java and s9-scheduled-campaign-http-cpu-window.patch.
For --isolated-roles, add IsolatedCampaignMock.java and s9-scheduled-campaign-isolated-roles.patch.
Both Mock memory modes use MockMemoryProfile.java and s9-scheduled-campaign-mock-memory.patch.
For --campaign-precheck-batch, add CampaignPermitPrecheck.java and s9-scheduled-campaign-precheck-batch.patch.
For --precheck-100k, also apply s9-scheduled-campaign-precheck-100k.patch and compile the updated evidence helpers.
For realtime timeout checkpoints, apply s9-scheduled-campaign-timeout-checkpoint.patch and compile
CampaignAcceptanceCheckpoint.java, CampaignTimeoutRehearsal.java and IsolatedCampaignMock.java with the pilot.
For --segment-timing, apply s9-scheduled-campaign-receipt-commit-segments.patch on this runtime
and compile CampaignReceiptSegments.java alongside the patched classes.
For --file-io, layer s9-scheduled-campaign-file-io.patch and CampaignFileIo.java on that runtime.
For --commit-file-overlap, use the timeout-checkpoint runtime with s9-scheduled-campaign-commit-file-overlap.patch
and CampaignCommitSync.java. The observer records on the coordinator and shares its monotonic clock with the API.
For --commit-session-waits, also apply s9-scheduled-campaign-commit-session-waits.patch to CampaignCommitSync.java
and compile it with CampaignSessionWaits.java.
For --campaign-write-limit, add s9-scheduled-campaign-write-limit.patch to the pilot and compile CampaignWriteLimit.java.
For --extended-timeouts, apply s9-scheduled-campaign-mock-checkpoint-timeout.patch to the commit file overlap
version of IsolatedCampaignMock.java and recompile it.
For --campaign-http-limit, apply s9-scheduled-campaign-http-concurrency.patch to the write-limit pilot and
precheck worker sources, then compile them with CampaignHttpCalls.java and CampaignMockHttpWindows.java.
For --campaign-completion-batch-size, layer s9-scheduled-campaign-result-batch-size.patch on the Outbox preload pilot.
For --campaign-claim-batch-size, then layer s9-scheduled-campaign-claim-batch-size.patch.
For --campaign-http-batch-size, then layer s9-scheduled-campaign-http-batch.patch and compile the Mock and HTTP provider.
For --realtime-mysql-layout, additionally apply s9-scheduled-campaign-realtime-mysql.patch
and compile CampaignDeliveryPilotTest.java and UnforcedCampaignEvidence.java.
For --campaign-mysql-cpus, apply s9-scheduled-campaign-mysql-cpu-affinity.patch and compile SharedCpuSystem.java.
For --receipt-sync-batch-size, compile the current Mock sources and apply s9-scheduled-campaign-receipt-sync.patch to the isolated Mock harness.
For --receipt-group-timing, layer s9-scheduled-campaign-receipt-group-timing.patch and compile ReceiptGroupTiming.java.
All images must be cached.
"""
import argparse
import json
import os
import secrets
import subprocess
import time
import uuid
from contextlib import ExitStack
from datetime import datetime, timezone
from pathlib import Path, PurePosixPath

IMAGES = {"mysql": "mysql:8.4.8", "kafka": "apache/kafka:4.0.2",
          "redis": "redis:7.4.11-alpine", "app": "eclipse-temurin:21-jre"}
MEMORY_PROFILE_FLAG = "-Dcampaign.delivery.mockMemoryProfile=true"
JUNIT_LIMIT = "-Djunit.jupiter.execution.timeout.test.method.default="
MOCK_CHECKPOINT_LIMIT = "-Dcampaign.delivery.mockCheckpointMinutes=15"
CAMPAIGN_HTTP_LIMIT = "-Dcampaign.delivery.workerHttpLimit="
CAMPAIGN_HTTP_BATCH_SIZE = "-Dcampaign.delivery.httpBatchSize="
CAMPAIGN_COMPLETION_BATCH_SIZE = "-Dcampaign.delivery.resultCommitSize="
CAMPAIGN_CLAIM_BATCH_SIZE = "-Dcampaign.delivery.claimBatchSize="
CAMPAIGN_PRELOAD_DISCOVERY_DELAY = "-Dapp.worker.campaign-preload-discovery-delay-ms="
COORDINATOR_MIB_BY_MOCK_MIB = {256: 896, 384: 768, 768: 768}
FLAGS = [
    "-Xms128m", "-Xmx768m", "-XX:ActiveProcessorCount=4",
    JUNIT_LIMIT + "10m",
    "-Dcampaign.delivery.load=false", "-Dcampaign.delivery.targets=10000",
    "-Dcampaign.delivery.scheduleLeadSeconds=100", "-Dcampaign.delivery.partitionComparison=true",
    "-Dcampaign.delivery.campaignPartitions=4", "-Dcampaign.delivery.consumerComparison=true",
    "-Dcampaign.delivery.campaignConsumers=4", CAMPAIGN_COMPLETION_BATCH_SIZE + "5",
    "-Dcampaign.delivery.balancedPartitionRouting=false",
    "-Dcampaign.delivery.apiTiming=true", "-Dcampaign.delivery.campaignWorkerDbTiming=true",
    "-Dcampaign.delivery.transientQuotaRecovery=true", "-Dapp.worker.campaign-claim-batch-enabled=true",
    "-Dapp.worker.campaign-attempt-multirow-enabled=true", "-Dapp.worker.campaign-event-lookup-batch-enabled=false",
    "-Dcampaign.delivery.mysqlCpuLimit=2",
]
KAFKA_ENV = {
    "KAFKA_NODE_ID": "1", "KAFKA_PROCESS_ROLES": "broker,controller",
    "KAFKA_LISTENERS": "BROKER://:9094,CONTROLLER://:9093", "KAFKA_ADVERTISED_LISTENERS": "BROKER://kafka:9094",
    "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP": "CONTROLLER:PLAINTEXT,BROKER:PLAINTEXT",
    "KAFKA_INTER_BROKER_LISTENER_NAME": "BROKER", "KAFKA_CONTROLLER_LISTENER_NAMES": "CONTROLLER",
    "KAFKA_CONTROLLER_QUORUM_VOTERS": "1@kafka:9093", "KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR": "1",
    "KAFKA_OFFSETS_TOPIC_NUM_PARTITIONS": "1", "KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR": "1",
    "KAFKA_TRANSACTION_STATE_LOG_MIN_ISR": "1", "KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS": "0",
    "KAFKA_LOG_FLUSH_INTERVAL_MESSAGES": "9223372036854775807", "KAFKA_HEAP_OPTS": "-Xms256m -Xmx512m",
}

def docker(*args, **kwargs):
    return subprocess.run(["docker", *args], check=True, text=True, **kwargs)

def output(*args, **kwargs):
    return docker(*args, stdout=subprocess.PIPE, **kwargs).stdout.strip()

def write_json(path, value):
    path.write_text(json.dumps(value, indent=2) + "\n")

def utc():
    return datetime.now(timezone.utc).isoformat()

def mysql_flags(file_io):
    flags = ["--default-time-zone=+00:00", "--innodb-buffer-pool-size=536870912"]
    if file_io:
        flags += ["--performance-schema-events-waits-history-long-size=65536",
                  "--performance-schema-instrument=wait/%=OFF", "--performance-schema-instrument=idle=OFF",
                  "--performance-schema-consumer-events-waits-current=ON",
                  "--performance-schema-consumer-events-waits-history-long=ON"]
        for instrument in ("sql/binlog", "innodb/innodb_log_file", "innodb/innodb_data_file"):
            flags.append("--performance-schema-instrument=wait/io/file/" + instrument + "=ON")
    return flags

SESSION_INSTRUMENTS = (
    "statement/sql/commit", "stage/sql/waiting for handler commit",
    "wait/synch/cond/sql/MYSQL_BIN_LOG::COND_done", "wait/synch/mutex/sql/MYSQL_BIN_LOG::LOCK_log",
    "wait/synch/mutex/sql/MYSQL_BIN_LOG::LOCK_sync", "wait/synch/mutex/sql/MYSQL_BIN_LOG::LOCK_commit",
    "wait/io/file/sql/binlog", "wait/io/file/innodb/innodb_log_file", "wait/io/file/innodb/innodb_data_file",
)
SESSION_HISTORY = {"statements": 32, "stages": 32, "waits": 128}


def session_mysql_flags():
    flags = ["--performance-schema-instrument=" + name + "=ON" for name in SESSION_INSTRUMENTS]
    for kind, size in SESSION_HISTORY.items():
        flags.extend([f"--performance-schema-consumer-events-{kind}-{mode}=ON" for mode in ("current", "history")])
        flags.append(f"--performance-schema-events-{kind}-history-size={size}")
    return flags


def verify_session_instruments(name):
    def query(sql):
        return output("exec", "-i", name, "sh", "-ec",
                      'MYSQL_PWD="$MYSQL_ROOT_PASSWORD" exec mysql -u root -BN performance_schema', input=sql)
    names = ",".join("'" + instrument + "'" for instrument in SESSION_INSTRUMENTS)
    timed = query("SELECT NAME FROM setup_instruments WHERE ENABLED='YES' AND TIMED='YES' AND NAME IN (" + names + ")").splitlines()
    consumers = set(query("SELECT NAME FROM setup_consumers WHERE ENABLED='YES'").splitlines())
    needed = {f"events_{kind}_{mode}" for kind in SESSION_HISTORY for mode in ("current", "history")}
    sizes = [int(n) for n in query("SELECT " + ",".join(
        f"@@performance_schema_events_{kind}_history_size" for kind in SESSION_HISTORY)).split()]
    actual = dict(zip(SESSION_HISTORY, sizes, strict=True))
    if set(timed) != set(SESSION_INSTRUMENTS) or not needed <= consumers or actual != SESSION_HISTORY:
        raise RuntimeError("MySQL session instruments, history consumers or retention sizes did not match")
    return dict(timed=sorted(timed), consumers=sorted(needed), historySlots=actual, mysqlVersion=query("SELECT VERSION()"))


def grant_file_observer(name, env, *, clock_markers=False, commit_overlap=False, session_waits=False):
    clock_grant = ("GRANT SELECT ON performance_schema.events_waits_history TO 'lab_io_observer'@'%';"
                   if clock_markers else "")
    session_grants = ("GRANT SELECT (THREAD_ID,TYPE,PROCESSLIST_ID) ON performance_schema.threads TO 'lab_io_observer'@'%';\n"
                      "GRANT SELECT ON performance_schema.events_waits_current TO 'lab_io_observer'@'%';"
                      if commit_overlap else "")
    if session_waits:
        for table, columns in (
            ("events_statements_current", "THREAD_ID,EVENT_ID,END_EVENT_ID,EVENT_NAME"),
            ("events_statements_history", "THREAD_ID,EVENT_ID,END_EVENT_ID,EVENT_NAME,TIMER_WAIT"),
            ("events_stages_history", "THREAD_ID,EVENT_ID,NESTING_EVENT_ID,NESTING_EVENT_TYPE,EVENT_NAME,TIMER_WAIT"),
        ):
            session_grants += f"\nGRANT SELECT ({columns}) ON performance_schema.{table} TO 'lab_io_observer'@'%';"
    docker("exec", "-i", "-e", "LAB_IO_PASSWORD", name, "sh", "-ec", f"""
        MYSQL_PWD="$MYSQL_ROOT_PASSWORD" mysql -u root <<SQL
CREATE USER 'lab_io_observer'@'%' IDENTIFIED BY '$LAB_IO_PASSWORD';
GRANT SELECT ON performance_schema.events_waits_history_long TO 'lab_io_observer'@'%';
GRANT SELECT ON performance_schema.file_summary_by_event_name TO 'lab_io_observer'@'%';
{clock_grant}
{session_grants}
SQL
    """, env=env)

def wait_ready(name, *command):
    deadline = time.monotonic() + 120
    while time.monotonic() < deadline:
        try:
            docker("exec", name, *command, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=12)
            return
        except (subprocess.CalledProcessError, subprocess.TimeoutExpired):
            if output("inspect", "--format", "{{.State.Running}}", name) != "true":
                break
            time.sleep(1)
    raise RuntimeError(f"{name} did not become ready")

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


def storage_evidence(container, filename, destination, *, expected_volume=None, expected_directory=None):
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
    if expected_directory is not None:
        if entry.get("Type") != "bind" or entry.get("Source") != str(expected_directory) or not entry.get("RW"):
            raise RuntimeError(f"Expected a writable bind mount at {destination}")
        return dict(file=filename, dockerMount="bind", **mount)
    if (entry.get("Type") != "volume" or entry.get("Driver") != "local" or not entry.get("RW")
            or (expected_volume is not None and entry.get("Name") != expected_volume)):
        raise RuntimeError(f"Expected a writable local volume at {destination}")
    return dict(file=filename, dockerMount="volume", volumeDriver=entry["Driver"], **mount)


def scheduled_receipt_storage(names, layout, receipt_volume, receipt_directory=None):
    # The isolated Mock chooses a new H2 basename each run. Read its actual file before the coordinator starts.
    mock = names["mock"]
    wait_ready(mock, "test", "-s", "/lab/shared/mock-ready")
    filename = output("exec", mock, "sh", "-ec",
                      'set -- /lab/.mock-data/*.mv.db; test "$#" -eq 1; test -s "$1"; echo "$1"')
    h2 = storage_evidence(mock, filename, "/lab/.mock-data" if layout in ("volume", "bind") else "/",
                          expected_volume=receipt_volume, expected_directory=receipt_directory)
    mysql = storage_evidence(names["mysql"], "/var/lib/mysql/ibdata1", "/var/lib/mysql")
    return dict(layout=layout, engineDriver=output("info", "--format", "{{.Driver}}"), h2=h2, mysql=mysql)


def cpu_ids(value):
    result = set()
    for part in value.split(","):
        ends = list(map(int, part.split("-")))
        if len(ends) > 2 or ends[0] < 0 or ends[-1] < ends[0]:
            raise ValueError(f"Invalid CPU list {value}")
        result.update(range(ends[0], ends[-1] + 1))
    return result

class FailedPartitionTrial(RuntimeError):
    """A finished partition pilot wrote a failing JUnit report."""


WORKER_START = """
slot=$1
shift
launch=/lab/shared/$slot.start
for i in $(seq 1 900); do
    [ -f "$launch" ] && break
    sleep 0.2
done
{
    IFS= read -r port
    IFS= read -r LAB_WORKER_QUOTA_KEY
} < "$launch"
export LAB_WORKER_QUOTA_KEY
exec java "$@" dev.jinhyeon.notificationlab.campaign.batch.CampaignWorkerProcesses "$slot" "$port" 2
"""


def run_case(root, runtime, campaign_id, index, mask, images, *, campaign_rate=200, compare_rate=False,
             consumers_per_process=None, warm_http=False, routing=None, request_partitions=None,
             delayed_response=False, observe_unforced=False, guarded_result_update=None, http_cpu_window=False,
             isolated_roles=False, isolated_mock_memory_mib=256, mock_memory_profile=False,
             mock_memory_boundaries_only=False, campaign_precheck_batch=None, precheck_100k=False,
             reproduce_realtime_timeout=None, segment_timing=False, file_io=False, receipt_sync_batch_size=None,
             receipt_group_timing=False, slow_receipts=False, receipt_storage=None, commit_file_overlap=False,
             commit_session_waits=False, campaign_write_limit=None, schedule_lead_seconds=None,
             extended_timeouts=False, campaign_http_limit=None, receipt_directory=None, checkpoint_minutes=15,
             campaign_preload=False, campaign_preload_discovery_delay_ms=None, campaign_completion_batch_size=None,
             campaign_claim_batch_size=None, campaign_http_batch_size=None, realtime_mysql_layout=None,
             campaign_mysql_cpus=None):
    measure_mock_memory = mock_memory_profile or mock_memory_boundaries_only
    if measure_mock_memory and (not isolated_roles or (mock_memory_profile and mock_memory_boundaries_only)):
        raise ValueError("Select one Mock memory mode with isolated roles")
    label_suffix = f"-{campaign_rate}qps" if compare_rate else ""
    flags = [*FLAGS, f"-Dcampaign.delivery.campaignRate={campaign_rate}"]
    if campaign_completion_batch_size is not None:
        flags[flags.index(CAMPAIGN_COMPLETION_BATCH_SIZE + "5")] = CAMPAIGN_COMPLETION_BATCH_SIZE + str(campaign_completion_batch_size)
    if campaign_claim_batch_size is not None:
        flags.append(CAMPAIGN_CLAIM_BATCH_SIZE + str(campaign_claim_batch_size))
    if campaign_http_batch_size is not None:
        flags.append(CAMPAIGN_HTTP_BATCH_SIZE + str(campaign_http_batch_size))
    if realtime_mysql_layout is not None:
        flags.append(f"-Dcampaign.delivery.realtimeMysqlLayout={realtime_mysql_layout}")
    if campaign_mysql_cpus is not None:
        flags.append(f"-Dcampaign.delivery.mysqlCpuSet={campaign_mysql_cpus}")
    targets = 100_000 if precheck_100k else 10_000
    if receipt_sync_batch_size is not None:
        flags.append(f"-Dcampaign.delivery.receiptSyncBatchSize={receipt_sync_batch_size}")
    if receipt_group_timing:
        flags.append("-Dcampaign.delivery.receiptGroupTiming=true")
    if slow_receipts:
        flags.append("-Dcampaign.delivery.slowReceipts=true")
    if segment_timing or receipt_group_timing:
        flags.append("-Dcampaign.delivery.segmentTiming=true")
    if file_io:
        flags.append("-Dcampaign.delivery.fileIo=true")
    if commit_session_waits:
        flags.append("-Dcampaign.delivery.commitSessionWaits=true")
    if campaign_write_limit is not None:
        flags.append(f"-Dcampaign.delivery.workerWriteLimit={campaign_write_limit}")
    if campaign_http_limit is not None:
        flags.append(CAMPAIGN_HTTP_LIMIT + str(campaign_http_limit))
    if campaign_preload:
        flags.append("-Dapp.worker.campaign-preload-enabled=true")
    if campaign_preload_discovery_delay_ms is not None:
        flags.append(CAMPAIGN_PRELOAD_DISCOVERY_DELAY + str(campaign_preload_discovery_delay_ms))
    if commit_file_overlap:
        flags.append("-Dcampaign.delivery.commitFileOverlap=true")
    use_long_timeouts = commit_file_overlap or extended_timeouts
    junit_minutes = checkpoint_minutes + 10 if checkpoint_minutes > 15 else 20
    if use_long_timeouts:
        # Preparation, delivery and final reconciliation all count against the JUnit wall clock.
        flags[flags.index(JUNIT_LIMIT + "10m")] = f"{JUNIT_LIMIT}{junit_minutes}m"
    if extended_timeouts:
        flags.append(f"-Dcampaign.delivery.mockCheckpointMinutes={checkpoint_minutes}")
    if reproduce_realtime_timeout:
        flags.append(f"-Dcampaign.delivery.reproduceRealtimeTimeout={reproduce_realtime_timeout}")
    if precheck_100k:
        flags = [flag for flag in flags if not flag.startswith(("-Dcampaign.delivery.load=", "-Dcampaign.delivery.targets="))]
        flags.extend(("-Dcampaign.delivery.load=true", f"-Dcampaign.delivery.targets={targets}", "-Dcampaign.delivery.precheck100k=true"))
    if guarded_result_update is not None:
        flags.append(f"-Dapp.worker.campaign-guarded-result-update-enabled={guarded_result_update}")
    if campaign_precheck_batch is not None:
        flags.append(f"-Dapp.worker.campaign-precheck-batch-enabled={campaign_precheck_batch}")
    if http_cpu_window:
        flags.append("-Dcampaign.delivery.httpCpuWindow=true")
    if measure_mock_memory:
        flags.append(MEMORY_PROFILE_FLAG)
    if isolated_roles:
        flags.append("-Dcampaign.delivery.isolatedRoles=true")
    if consumers_per_process is not None:
        label_suffix = f"-2x{consumers_per_process}"
        replacements = {"campaign.delivery.campaignConsumers": consumers_per_process,
                        "campaign.delivery.campaignPartitions": 6 if request_partitions is None else request_partitions,
                        "campaign.delivery.scheduleLeadSeconds": 120}
        if warm_http:
            label_suffix += "-warm-http"
            replacements["campaign.delivery.scheduleLeadSeconds"] = 140
            flags.append("-Dcampaign.delivery.warmHttpTiming=true")
            if routing is not None:
                label_suffix += "-" + routing
                replacements["campaign.delivery.balancedPartitionRouting"] = str(routing == "ordinal-round-robin").lower()
            if request_partitions is not None:
                label_suffix += f"-{request_partitions}part"
        if schedule_lead_seconds is not None:
            replacements["campaign.delivery.scheduleLeadSeconds"] = schedule_lead_seconds
        flags = [flag for flag in flags if flag.partition("=")[0].removeprefix("-D") not in replacements]
        flags.extend(f"-D{key}={value}" for key, value in replacements.items())
        flags.append("-Dcampaign.delivery.twoWorkerProcesses=true")
    if delayed_response and observe_unforced:
        raise ValueError("The unforced trial cannot inject a delayed response")
    if delayed_response:
        flags.append("-Dcampaign.delivery.delayOneReply=true")
        label_suffix += "-response-retry"
    if observe_unforced:
        flags.append("-Dcampaign.delivery.observeUnforced=true")
        label_suffix += "-unforced-retry"
    case = root / f"{index:02}-{len(cpu_ids(mask))}cpu{label_suffix}"
    case.mkdir()
    network = "notification-lab-cpu-" + uuid.uuid4().hex[:12]
    peers = ("mock", "campaign-a", "campaign-b") if isolated_roles else ()
    mysql_roles = ("mysql", "mysql-realtime") if realtime_mysql_layout == "dedicated" else ("mysql",)
    names = {role: f"{network}-{role}" for role in (*mysql_roles, "kafka", "redis", "app", *peers)}
    env = dict(os.environ, MYSQL_ROOT_PASSWORD=secrets.token_hex(24), MYSQL_PASSWORD=secrets.token_hex(24),
               CAMPAIGN_EXPERIMENT_FIXED_ID=campaign_id)
    label = f"notification-lab.experiment={network}"
    started = utc()
    print("START", case.name, mask, started, flush=True)
    with ExitStack() as stack:
        docker("network", "create", "--internal", "--label", label, network, stdout=subprocess.DEVNULL)
        stack.callback(docker, "network", "rm", network, stdout=subprocess.DEVNULL)

        def create(role, options, command=()):
            name = names[role]
            # The application's Redis simulator accepts only loopback. The app and Redis
            # share a network namespace while retaining independent CPU and memory cgroups.
            network_options = (["--network", "container:" + names["redis"]] if role == "app" or role in peers
                               else ["--network", network, "--network-alias", role])
            if isolated_roles and (role == "app" or role in peers):
                network_options += ["--pid", "container:" + names["redis"], "--volume", network + ":/lab/shared"]
            image_role = "app" if role in peers else role
            if role == "mysql-realtime":
                image_role = "mysql"
            role_mask = campaign_mysql_cpus if role == "mysql" and campaign_mysql_cpus is not None else mask
            docker("create", "--pull=never", "--name", name, "--label", label, *network_options,
                   "--cgroupns=host", "--cpuset-cpus", role_mask,
                   *options, images[image_role], *command, stdout=subprocess.DEVNULL, env=env)
            stack.callback(docker, "rm", "--force", "--volumes", name, stdout=subprocess.DEVNULL)
            return name

        if file_io or commit_file_overlap:
            env["LAB_IO_PASSWORD"] = secrets.token_hex(24)
        mysql_options = mysql_flags(file_io or commit_file_overlap)
        if commit_file_overlap:
            mysql_options += ["--performance-schema-consumer-events-waits-history=ON",
                              "--performance-schema-instrument=wait/synch/cond/sql/Item_func_sleep::cond=ON"]
        if commit_session_waits:
            mysql_options += session_mysql_flags()
        if realtime_mysql_layout is not None:
            mysql_options += ["--performance-schema-instrument=statement/sql/commit=ON",
                              "--performance-schema-instrument=wait/synch/cond/sql/MYSQL_BIN_LOG::COND_done=ON"]
        mysql_environment = ["-e", "MYSQL_DATABASE=notification_lab", "-e", "MYSQL_USER=notification_test",
                             "-e", "MYSQL_PASSWORD", "-e", "MYSQL_ROOT_HOST=%", "-e", "MYSQL_ROOT_PASSWORD"]
        create("mysql", ["--cpus=2", "--memory=2g", *mysql_environment], mysql_options)
        if realtime_mysql_layout == "dedicated":
            create("mysql-realtime", ["--cpus=1", "--memory=1g", *mysql_environment], mysql_options)
        kafka_options = ["--cpus=1", "--memory=1g"]
        for key, value in KAFKA_ENV.items():
            kafka_options.extend(["-e", key + "=" + value])
        create("kafka", kafka_options)
        create("redis", ["--cpus=1", "--memory=256m"],
               ["redis-server", "--maxmemory", "128mb", "--maxmemory-policy", "noeviction"])
        for role in (*mysql_roles, "kafka", "redis"):
            docker("start", names[role], stdout=subprocess.DEVNULL)
        for role in mysql_roles:
            wait_ready(names[role], "sh", "-ec", 'MYSQL_PWD="$MYSQL_PASSWORD" mysql -h 127.0.0.1 -u notification_test notification_lab -Nse "SELECT 1"')
        if file_io or commit_file_overlap:
            grant_file_observer(names["mysql"], env, clock_markers=commit_file_overlap,
                                commit_overlap=commit_file_overlap, session_waits=commit_session_waits)
        if commit_session_waits:
            write_json(case / "mysql-session-instruments.json", verify_session_instruments(names["mysql"]))
        wait_ready(names["kafka"], "/opt/kafka/bin/kafka-topics.sh", "--bootstrap-server", "kafka:9094", "--list")
        wait_ready(names["redis"], "redis-cli", "PING")
        # The 768 MiB Mock adds RAM to the 384 MiB layout without taking RAM from the coordinator.
        app_memory = f"{COORDINATOR_MIB_BY_MOCK_MIB[isolated_mock_memory_mib]}m" if isolated_roles else "2g"
        app_options = ["--memory=" + app_memory, "--workdir=/lab", "-e", "MYSQL_PASSWORD", "-e", "MYSQL_ROOT_PASSWORD",
                       "-e", "CAMPAIGN_EXPERIMENT_FIXED_ID"]
        if commit_file_overlap:
            app_options.extend(["-e", "LAB_IO_PASSWORD"])
        db_cgroups = []
        for role in ("mysql", "kafka", "redis"):
            db_cgroups.extend(["-e", "LAB_CGROUP_" + role.upper() + "=" + output("exec", names[role], "cat", "/proc/1/cgroup")])
        app_options.extend(db_cgroups)
        if isolated_roles:
            docker("volume", "create", "--label", label, network, stdout=subprocess.DEVNULL)
            stack.callback(docker, "volume", "rm", network, stdout=subprocess.DEVNULL)
            receipt_volume = None
            if receipt_storage == "volume":
                receipt_volume = network + "-receipts"
                docker("volume", "create", "--driver", "local", "--label", label, receipt_volume, stdout=subprocess.DEVNULL)
                stack.callback(docker, "volume", "rm", receipt_volume, stdout=subprocess.DEVNULL)
            shared = ["-Dcampaign.delivery.sharedCpuSet=" + mask, "-cp", "/runtime/classes:/runtime/lib/*"]
            forwarded = [f for f in flags if f.startswith(("-Dcampaign.delivery.", "-Dapp.worker."))]
            for role in peers:
                if role == "mock":
                    options = [f"--memory={isolated_mock_memory_mib}m", "-e", "CAMPAIGN_EXPERIMENT_FIXED_ID", *db_cgroups]
                    if receipt_volume:
                        options.extend(["--mount", f"type=volume,source={receipt_volume},target=/lab/.mock-data,volume-nocopy"])
                    if receipt_directory is not None:
                        options.extend(["--mount", f"type=bind,source={receipt_directory},target=/lab/.mock-data"])
                    if isolated_mock_memory_mib == 768:
                        options.append("--memory-swap=1152m")  # Same 384 MiB swap allowance as the 384 MiB control.
                    command = ["java", "-Xms64m", "-Xmx128m", "-XX:ActiveProcessorCount=4", *forwarded, *shared,
                               "dev.jinhyeon.notificationlab.campaign.batch.IsolatedCampaignMock"]
                    if file_io:
                        options.extend(["-e", "LAB_IO_PASSWORD"])
                        command.insert(1, "-XX:FlightRecorderOptions=repository=/dev/shm")
                else:
                    options = ["--memory=448m", "-e", "MYSQL_PASSWORD", "-e", "MYSQL_ROOT_PASSWORD", *db_cgroups,
                               "-e", "LAB_WORKER_MOCK=http://127.0.0.1:18081", "-e", "LAB_WORKER_WINDOW_DIR=/lab/shared"]
                    command = ["sh", "-eu", "-c", WORKER_START, "worker-start", role, "-Xms96m", "-Xmx320m",
                               "-XX:ActiveProcessorCount=4", *forwarded, *shared]
                peer = create(role, ["--workdir=/lab", *options], command)
                docker("cp", str(runtime), peer + ":/runtime")
                docker("start", peer, stdout=subprocess.DEVNULL)
                group = output("exec", peer, "cat", "/proc/self/cgroup")
                app_options.extend(["-e", "LAB_CGROUP_" + role.upper().replace("-", "_") + "=" + group])
                if role == "mock" and precheck_100k and measure_mock_memory:
                    cgroup = "/sys/fs/cgroup" + group.removeprefix("0::")
                    limits = output("exec", peer, "sh", "-c",
                                    'cat "$1/memory.max" && { cat "$1/memory.swap.max" 2>/dev/null || echo unavailable; }',
                                    "read-mock-limits", cgroup).splitlines()
                    memory_max, swap_max = limits
                    write_json(case / "mock-memory-limits.json", {"memory.max": memory_max, "memory.swap.max": swap_max})
            if receipt_storage:
                write_json(case / "storage.json", scheduled_receipt_storage(names, receipt_storage, receipt_volume))
            if receipt_directory is not None:
                write_json(case / "storage.json", scheduled_receipt_storage(names, "bind", None, receipt_directory))
        if mock_memory_boundaries_only:
            # The Mock reads both boundaries. The coordinator owns the optional sampling thread.
            flags.remove(MEMORY_PROFILE_FLAG)
        app = create("app", app_options, ["java", *flags, "-Dcampaign.delivery.sharedCpuSet=" + mask,
                            "-cp", "/runtime/classes:/runtime/lib/*",
                            "dev.jinhyeon.notificationlab.campaign.batch.ScheduledCampaignMain"])
        docker("cp", str(runtime), app + ":/runtime")
        launch = dict(startedUtc=started, cpuSet=mask, campaignRate=campaign_rate, flags=flags,
                      images=images, network="internal bridge, no published ports")
        if realtime_mysql_layout is not None:
            launch["realtimeMysqlLayout"] = realtime_mysql_layout
            launch["mysqlResources"] = {role: json.loads(output("inspect", "--format",
                '{"cpuNano":{{.HostConfig.NanoCpus}},"memoryBytes":{{.HostConfig.Memory}},"cpuSet":"{{.HostConfig.CpusetCpus}}"}',
                names[role])) for role in mysql_roles}
        attach_timeout = (junit_minutes + 2) * 60 if use_long_timeouts else 780
        if extended_timeouts:
            launch.update(mysqlOptions=mysql_options, testAttachTimeoutSeconds=attach_timeout)
        if measure_mock_memory:
            launch["peerExperimentFlags"] = forwarded
        write_json(case / "launch.json", launch)
        with (case / "console.log").open("w") as log:
            try:
                docker("start", "--attach", app, stdout=log, stderr=subprocess.STDOUT, timeout=attach_timeout)
            except subprocess.CalledProcessError:
                pass  # Inspect the test's status and collect its evidence even on failure.
        state = json.loads(output("inspect", "--format", "{{json .State}}", app))
        if state["Running"] or state["Status"] != "exited":
            raise RuntimeError("Benchmark did not exit")
        write_json(case / "finish.json", dict(finishedUtc=utc(), exitCode=state["ExitCode"], oomKilled=state["OOMKilled"]))
        docker("cp", app + ":/lab/build/reports", str(case / "reports"))
        if isolated_roles:
            peer_states = {}
            for role in peers:
                with (case / (role + ".log")).open("w") as log:
                    docker("logs", names[role], stdout=log, stderr=subprocess.STDOUT)
                if state["ExitCode"] == 0:
                    docker("wait", names[role], stdout=subprocess.DEVNULL, timeout=25)
                peer = json.loads(output("inspect", "--format", "{{json .State}}", names[role]))
                peer_states[role] = {k: peer[k] for k in ("Status", "ExitCode", "OOMKilled")}
            write_json(case / "peer-exits.json", peer_states)
            if state["ExitCode"] == 0 and any(p != {"Status": "exited", "ExitCode": 0, "OOMKilled": False}
                                             for p in peer_states.values()):
                raise RuntimeError("An isolated role exited abnormally")
            if receipt_sync_batch_size is not None and state["ExitCode"] == 0:
                docker("cp", app + ":/lab/shared/receipt-sync.json", str(case / "receipt-sync.json"))
            if slow_receipts:
                # The Mock publishes the timeout snapshot before acknowledging the coordinator's cutoff.
                capture = case / "slow-receipts.json"
                copied = subprocess.run(["docker", "cp", app + ":/lab/shared/slow-receipts.json",
                                         str(capture)], capture_output=True, text=True)
                if copied.returncode or not capture.is_file():
                    write_json(case / "slow-receipts-error.json",
                               {"copyExitCode": copied.returncode, "regularFile": capture.is_file()})
            if (segment_timing or receipt_group_timing) and state["ExitCode"] == 0:
                receipt_trace = "receipt-groups.bin" if receipt_group_timing else "receipt-segments.bin"
                for filename in (receipt_trace, "window-campaign-a.bin", "window-campaign-b.bin"):
                    docker("cp", app + ":/lab/shared/" + filename, str(case / filename))
                if file_io:
                    docker("cp", app + ":/lab/shared/file-io.json", str(case / "file-io.json"))
        files = list((case / "reports").rglob("result.json"))
        if len(files) != 1:
            raise RuntimeError("Expected exactly one final report")
        report = json.loads(files[0].read_bytes())
        if request_partitions is not None and report.get("result") == "FAIL" and state["ExitCode"] != 0 and not state["OOMKilled"]:
            raise FailedPartitionTrial(f"{case.name}: {report.get('failureType')}")
        if consumers_per_process is not None and (
                report.get("result") != "PASS" or state["ExitCode"] != 0 or state["OOMKilled"]
                or report.get("consumersPerWorkerProcess") != consumers_per_process
                or report.get("totalCampaignConsumers") != 2 * consumers_per_process
                or report.get("workerProcessesExitedCleanly") is not True):
            raise RuntimeError(f"Two-process verification failed for {case.name}; inspect its saved reports")
        if measure_mock_memory:
            traces = list((case / "reports").rglob("mock-memory-samples.json"))
            boundaries = report.get("campaignCpuWindow", {})
            if (len(traces) != int(mock_memory_profile) or (traces and not json.loads(traces[0].read_bytes()))
                    or not all(boundaries.get(side, {}).get("mockMemory") for side in ("start", "end"))):
                raise RuntimeError(f"Missing Mock memory measurements in {case.name}")
        if warm_http and (report.get("warmVerifiedMappings") != 2400 or (not (delayed_response or observe_unforced) and
                          report.get("campaignHttpTiming", {}).get("CLIENT_LEASE", {}).get("count") != 10_000)):
            raise RuntimeError(f"Missing warm-up or HTTP timing evidence in {case.name}")
        if routing is not None and (report.get("campaignPartitionRouting") != routing
                or report.get("campaignRoundRobinEnabled") is not (routing == "ordinal-round-robin")
                or report.get("verifiedMeasuredChunkRoutes") != targets // 100 or report.get("verifiedWarmChunkRoutes") != 24):
            raise RuntimeError(f"Missing per-record routing or matched warm-up evidence in {case.name}")
        if routing is not None and request_partitions is None and report.get("warmTargetsByPartition") != [400] * 6:
            raise RuntimeError(f"Per-partition warm-up changed in {case.name}")
        if request_partitions is not None and (report.get("campaignRequestPartitions") != request_partitions
                or report.get("warmFixtureRoutedBeforeBaseline") != 24
                or sorted(report.get("warmTargetsByAssignedConsumer", {}).values()) != [600] * 4):
            raise RuntimeError(f"Unexpected topic size or unequal consumer warm-up in {case.name}")
        if compare_rate and report.get("result") == "PASS":
            if report.get("redisQuotaPolicy", {}).get("campaignRate") != campaign_rate or "quotaAfterSend" not in report:
                raise RuntimeError("Campaign-rate comparison requires measured Redis settings and final counters")
        if delayed_response or observe_unforced:
            if delayed_response:
                from experiments.verify_campaign_response_retry import summarize
                proof = summarize(case, runtime)
            else:
                from experiments.verify_unforced_campaign import summarize
                proof = summarize(case, runtime, expected_cpu_count=len(cpu_ids(mask)))
            write_json(root / "summary.json", proof)
            print("END", case.name, "event reconciliation passed", flush=True)
            if slow_receipts and not (case / "slow-receipts.json").is_file():
                raise RuntimeError("Reconciliation saved; the slow receipt evidence is missing")
        else:
            print("END", case.name, report.get("result"), report.get("mockAcceptanceElapsedMs"),
                  "mixed p95", report.get("mixedApiLatencyMs", {}).get("p95"), flush=True)
        if state["ExitCode"] != 0 or state["OOMKilled"] or report.get("result") != "PASS":
            # A Redis budget assertion may fail after all deliveries reconcile.
            # Keep that measurement and continue the predeclared order only for this known case.
            complete = report.get("verifiedCampaignDbAccepted") == report.get("targets") == 10_000
            budget = report.get("quotaDiagnostics", {}).get("campaign", {}).get("unavailableByReason", {})
            if state["OOMKilled"] or not (complete and budget.get("TIMEOUT", 0) > 0
                    and "[campaign permit count]" in (case / "console.log").read_text()):
                raise RuntimeError(f"Inspect {case.name} before continuing")

def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("runtime", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("synthetic_campaign_id_file", type=Path)
    parser.add_argument("--two-cpus", default="0-1")
    parser.add_argument("--four-cpus", default="0-3")
    parser.add_argument("--campaign-cpus", help="Explicit CPU list for one unforced campaign run (two or four CPUs)")
    parser.add_argument("--compare", choices=["shared-cpus", "campaign-rate", "campaign-processes", "warm-http", "warm-routing", "warm-partitions", "response-retry", "unforced-retry"], default="shared-cpus",
                        help="compare CPUs, permits, consumers, routing or partitions, time warm HTTP, or reconcile deliveries with or without a delayed response")
    parser.add_argument("--request-partitions", type=int, choices=(4, 6),
                        help="campaign request partitions for unforced-retry (default: 6)")
    parser.add_argument("--campaign-rates", type=int, nargs=2, choices=(200, 400, 1000),
                        metavar=("FIRST", "SECOND"),
                        help="campaign permits per second, tested in FIRST/SECOND/SECOND/FIRST order (default 200 400)")
    parser.add_argument("--guarded-result-update", choices=("false", "true"),
                        help="Campaign success ownership check in the unforced result-SQL experiment")
    parser.add_argument("--http-cpu-window", action="store_true",
                        help="Save campaign HTTP durations and app/MySQL CPU counters during unforced-retry")
    parser.add_argument("--isolated-roles", action="store_true",
                        help="Place the Mock and both campaign worker JVMs in separate cgroups on the same four CPUs")
    parser.add_argument("--isolated-mock-memory-mib", type=int, choices=tuple(COORDINATOR_MIB_BY_MOCK_MIB),
                        help="Mock RAM cap in MiB (default 256). At 384 and 768 the coordinator stays at 768 MiB")
    memory = parser.add_mutually_exclusive_group()
    memory.add_argument("--mock-memory-profile", action="store_true",
                        help="Sample the isolated Mock cgroup and bracket the drain with JVM memory readings")
    memory.add_argument("--mock-memory-boundaries-only", action="store_true",
                        help="Read Mock memory at both drain boundaries with no coordinator sampling thread")
    parser.add_argument("--campaign-precheck-batch", choices=("false", "true"),
                        help="Compare one-target and up-to-five-target checks before Redis admission")
    parser.add_argument("--precheck-100k", action="store_true",
                        help="Measure 100,000 prepared targets with aggregate precheck counts and per-acceptance timing")
    parser.add_argument("--receipt-sync-batch-size", type=int, choices=(1, 5),
                        help="Compare durable Mock receipt groups with a fixed 1 ms collection window")
    parser.add_argument("--receipt-group-timing", action="store_true",
                        help="Record group collection, durable writes and the two workers' JDBC commits")
    parser.add_argument("--slow-receipts", action="store_true",
                        help="Keep the ten slowest campaign requests at the Mock and their receipt-group waits")
    storage = parser.add_mutually_exclusive_group()
    storage.add_argument("--receipt-storage", choices=("layer", "volume"),
                         help="Select and verify the isolated Mock's H2 storage before the scheduled run")
    storage.add_argument("--receipt-directory", type=Path,
                         help="Bind the isolated Mock's H2 storage to an existing empty directory")
    parser.add_argument("--segment-timing", action="store_true",
                        help="Capture Mock receipt writes and actual worker commits for each 10,000 acceptances")
    parser.add_argument("--commit-file-overlap", action="store_true",
                        help="Bracket realtime JDBC commits against completed MySQL redo and binlog syncs")
    parser.add_argument("--commit-session-waits", action="store_true",
                        help="Identify nested waits belonging to a live realtime MySQL COMMIT")
    parser.add_argument("--campaign-write-limit", type=int, choices=(1, 2),
                        help="Limit simultaneous write transactions in each isolated campaign worker JVM")
    parser.add_argument("--campaign-http-limit", type=int, choices=(2, 3),
                        help="Limit simultaneous provider HTTP calls in each isolated campaign worker JVM")
    parser.add_argument("--campaign-completion-batch-size", type=int, choices=(5, 10),
                        help="Limit successful results per MySQL commit in the isolated campaign workers")
    parser.add_argument("--campaign-claim-batch-size", type=int, choices=(5, 10),
                        help="Limit campaign claims per MySQL commit while retaining five-send HTTP windows")
    parser.add_argument("--campaign-http-batch-size", type=int, choices=(1, 5),
                        help="Send one or up to five campaign notifications per HTTP Mock request")
    parser.add_argument("--realtime-mysql-layout", choices=("shared", "dedicated"),
                        help="Run the scheduled campaign with realtime on the campaign MySQL or its own instance")
    parser.add_argument("--campaign-mysql-cpus",
                        help="Run only campaign MySQL on two guest CPUs outside the shared workload CPU set")
    parser.add_argument("--schedule-lead-seconds", type=int,
                        help="Allow this many seconds for preloading, warmup and baseline before scheduled delivery")
    parser.add_argument("--campaign-preload", action="store_true",
                        help="Load prepared scheduled campaign membership before dispatch")
    parser.add_argument("--campaign-preload-discovery-delay-ms", type=int,
                        help="Delay between scheduled discovery runs for the campaign preload comparison")
    parser.add_argument("--extended-timeouts", action="store_true",
                        help="Use the same JUnit, Docker and Mock timeouts with detailed tracing on or off")
    parser.add_argument("--mock-checkpoint-minutes", type=int, choices=(15, 30), default=15,
                        help="Mock checkpoint wait with --extended-timeouts (default: 15)")
    parser.add_argument("--file-io", action="store_true",
                        help="Observe Linux I/O pressure, H2 file forces and MySQL file sync waits")
    parser.add_argument("--reproduce-realtime-timeout", choices=("baseline", "mixed"),
                        help="Hold the first realtime POST in this phase until its five-second client deadline")
    args = parser.parse_args()
    if args.receipt_storage and not args.isolated_roles:
        parser.error("--receipt-storage requires the isolated Mock")
    if args.receipt_directory is not None:
        args.receipt_directory = args.receipt_directory.resolve()
        if (not args.isolated_roles or not args.receipt_directory.is_dir()
                or any(args.receipt_directory.iterdir()) or "," in str(args.receipt_directory)):
            parser.error("--receipt-directory requires the isolated Mock and an empty directory without commas")
    if args.campaign_cpus is not None and (args.compare != "unforced-retry"
                                           or len(cpu_ids(args.campaign_cpus)) not in (2, 4)):
        parser.error("--campaign-cpus requires an unforced run and a list of two or four CPUs")
    if args.campaign_preload and not (args.isolated_roles and args.compare == "unforced-retry"):
        parser.error("--campaign-preload requires the isolated unforced campaign workers")
    if args.campaign_preload_discovery_delay_ms is not None and (
            not args.campaign_preload or args.campaign_preload_discovery_delay_ms <= 0):
        parser.error("--campaign-preload-discovery-delay-ms requires --campaign-preload and a positive delay")
    if args.mock_checkpoint_minutes != 15 and not args.extended_timeouts:
        parser.error("--mock-checkpoint-minutes requires --extended-timeouts")
    if args.slow_receipts and not args.receipt_group_timing:
        parser.error("--slow-receipts requires --receipt-group-timing")
    if args.receipt_group_timing and args.receipt_sync_batch_size is None:
        parser.error("--receipt-group-timing requires --receipt-sync-batch-size")
    if args.receipt_sync_batch_size is not None and not (
            args.precheck_100k and args.mock_memory_boundaries_only and args.isolated_mock_memory_mib == 768
            and args.campaign_precheck_batch == "true" and not args.segment_timing and not args.reproduce_realtime_timeout):
        parser.error("--receipt-sync-batch-size requires grouped 100k prechecks, 768 MiB and boundary-only measurements")
    if args.file_io and not ((args.segment_timing or args.receipt_group_timing) and args.isolated_mock_memory_mib == 768
                             and args.mock_memory_boundaries_only and args.campaign_precheck_batch == "true"
                             and not args.reproduce_realtime_timeout):
        parser.error("--file-io requires segment or receipt-group timing and the 768 MiB boundary-only Mock")
    if args.commit_file_overlap and not (args.compare == "unforced-retry" and args.isolated_roles):
        parser.error("--commit-file-overlap requires the isolated scheduled campaign")
    if args.commit_session_waits and not args.commit_file_overlap:
        parser.error("--commit-session-waits requires --commit-file-overlap")
    if args.campaign_write_limit is not None and not (args.isolated_roles and args.compare == "unforced-retry"):
        parser.error("--campaign-write-limit requires the isolated unforced campaign workers")
    if args.campaign_http_limit is not None and not (args.isolated_roles and args.compare == "unforced-retry"):
        parser.error("--campaign-http-limit requires the isolated unforced campaign workers")
    if args.campaign_completion_batch_size is not None and not (args.isolated_roles and args.compare == "unforced-retry"):
        parser.error("--campaign-completion-batch-size requires the isolated unforced campaign workers")
    if args.campaign_claim_batch_size is not None and not (
            args.isolated_roles and args.compare == "unforced-retry" and args.campaign_http_limit is not None):
        parser.error("--campaign-claim-batch-size requires isolated unforced workers with bounded campaign HTTP")
    if args.campaign_http_batch_size is not None and not (
            args.isolated_roles and args.compare == "unforced-retry" and args.campaign_http_limit is not None
            and args.campaign_claim_batch_size is not None):
        parser.error("--campaign-http-batch-size requires isolated unforced workers with bounded HTTP and grouped claims")
    if args.realtime_mysql_layout is not None and not (
            args.campaign_http_batch_size == 5 and args.campaign_http_limit == 2):
        parser.error("--realtime-mysql-layout requires the unforced trial with five-item HTTP batches and four HTTP slots")
    if args.campaign_mysql_cpus is not None:
        mysql_cpus = sorted(cpu_ids(args.campaign_mysql_cpus))
        if (args.realtime_mysql_layout != "dedicated" or len(mysql_cpus) != 2
                or cpu_ids(args.campaign_cpus or args.four_cpus).intersection(mysql_cpus)):
            parser.error("--campaign-mysql-cpus requires dedicated realtime MySQL and two disjoint CPUs")
        first, last = mysql_cpus
        args.campaign_mysql_cpus = f"{first}-{last}" if last == first + 1 else f"{first},{last}"
    if args.schedule_lead_seconds is not None and (args.schedule_lead_seconds <= 0 or args.compare != "unforced-retry"):
        parser.error("--schedule-lead-seconds requires a positive lead for the unforced scheduled campaign")
    if args.extended_timeouts and not (args.isolated_roles and args.compare == "unforced-retry"):
        parser.error("--extended-timeouts requires the isolated unforced campaign")
    if args.segment_timing and not args.precheck_100k:
        parser.error("--segment-timing requires --precheck-100k")
    if args.reproduce_realtime_timeout and not (args.isolated_roles and args.compare == "unforced-retry"):
        parser.error("The realtime timeout rehearsal requires the isolated scheduled campaign with unforced provider responses")
    if args.precheck_100k and not (args.isolated_roles and args.campaign_precheck_batch is not None):
        parser.error("--precheck-100k requires --isolated-roles and an explicit --campaign-precheck-batch value")
    if args.campaign_precheck_batch is not None and args.compare != "unforced-retry":
        parser.error("--campaign-precheck-batch requires --compare unforced-retry")
    measure_mock_memory = args.mock_memory_profile or args.mock_memory_boundaries_only
    if measure_mock_memory and not args.isolated_roles:
        parser.error("Mock memory measurements require --isolated-roles")
    if args.isolated_mock_memory_mib is not None and not args.isolated_roles:
        parser.error("--isolated-mock-memory-mib requires --isolated-roles")
    if args.isolated_roles and not (args.http_cpu_window and args.request_partitions == 4 and args.guarded_result_update == "false"):
        parser.error("--isolated-roles requires --http-cpu-window, four request partitions and the existing result path")
    if args.http_cpu_window and args.compare != "unforced-retry":
        parser.error("--http-cpu-window requires --compare unforced-retry")
    if args.guarded_result_update is not None and args.compare != "unforced-retry":
        parser.error("--guarded-result-update is supported with --compare unforced-retry")
    if args.request_partitions is not None and args.compare != "unforced-retry":
        parser.error("--request-partitions requires --compare unforced-retry")
    if args.campaign_rates and args.compare != "campaign-rate":
        parser.error("--campaign-rates requires --compare campaign-rate")
    if args.campaign_rates and args.campaign_rates[0] == args.campaign_rates[1]:
        parser.error("Choose two distinct campaign rates")
    runtime = args.runtime.resolve()
    if args.campaign_mysql_cpus is not None:
        helper = runtime / "classes/dev/jinhyeon/notificationlab/campaign/batch/SharedCpuSystem.class"
        if not helper.is_file() or b"campaign.delivery.mysqlCpuSet" not in helper.read_bytes():
            parser.error("Compile the campaign MySQL CPU affinity overlay")
    if args.realtime_mysql_layout is not None:
        pilot = runtime / "classes/dev/jinhyeon/notificationlab/campaign/batch/CampaignDeliveryPilotTest.class"
        if not pilot.is_file() or b"campaign.delivery.realtimeMysqlLayout" not in pilot.read_bytes():
            parser.error("Compile the realtime MySQL comparison overlay")
    if args.slow_receipts and not (runtime / "classes/dev/jinhyeon/notificationlab/experiments/SlowCampaignRequests.class").is_file():
        parser.error("Build the diagnostic Mock with scripts/prepare_campaign_slow_receipts.py")
    if args.receipt_group_timing and not (runtime / "classes/dev/jinhyeon/notificationlab/experiments/ReceiptGroupTiming.class").is_file():
        parser.error("Compile the receipt-group timing overlay for this measurement")
    if args.commit_file_overlap and not (runtime / "classes/dev/jinhyeon/notificationlab/campaign/batch/CampaignCommitSync.class").is_file():
        parser.error("Compile the JDBC commit/file overlap overlay")
    if args.commit_session_waits:
        package = runtime / "classes/dev/jinhyeon/notificationlab/campaign/batch"
        if (not (package / "CampaignSessionWaits.class").is_file()
                or b"campaign.delivery.commitSessionWaits" not in (package / "CampaignCommitSync.class").read_bytes()):
            parser.error("Compile CampaignSessionWaits with the patched CampaignCommitSync")
    if args.campaign_write_limit is not None:
        package = runtime / "classes/dev/jinhyeon/notificationlab/campaign/batch"
        if (not (package / "CampaignWriteLimit.class").is_file()
                or b"campaign.delivery.workerWriteLimit" not in (package / "CampaignDeliveryPilotTest.class").read_bytes()):
            parser.error("Compile CampaignWriteLimit with the patched worker pilot")
    if args.campaign_http_limit is not None:
        worker = runtime / "classes/dev/jinhyeon/notificationlab/worker"
        pilot = runtime / "classes/dev/jinhyeon/notificationlab/campaign/batch"
        listener_class = worker / "NotificationWorker.class"
        if (not (worker / "CampaignHttpCalls.class").is_file()
                or not (pilot / "CampaignMockHttpWindows.class").is_file()
                or not listener_class.is_file()
                or b"setCampaignHttpCalls" not in listener_class.read_bytes()
                or not (pilot / "CampaignDeliveryPilotTest$CampaignHttpConfiguration.class").is_file()):
            parser.error("Compile the campaign HTTP concurrency worker and pilot with their helpers")
    if args.campaign_completion_batch_size is not None:
        package = runtime / "classes/dev/jinhyeon/notificationlab"
        option = b"app.worker.campaign-completion-batch-size"
        classes = (package / "campaign/batch/CampaignDeliveryPilotTest.class",
                   package / "config/CampaignCompletionConfiguration.class")
        if not all(file.is_file() and option in file.read_bytes() for file in classes):
            parser.error("Compile the configurable campaign result batch and pilot")
    if args.campaign_claim_batch_size is not None:
        package = runtime / "classes/dev/jinhyeon/notificationlab"
        option = b"campaign.delivery.claimBatchSize"
        classes = (package / "worker/NotificationWorker.class", package / "campaign/batch/CampaignDeliveryPilotTest.class")
        if not all(file.is_file() and option in file.read_bytes() for file in classes):
            parser.error("Compile the configurable campaign claim batch and pilot")
    if args.campaign_http_batch_size is not None:
        namespace = runtime / "classes/dev/jinhyeon"
        option = b"campaign.delivery.httpBatchSize"
        compiled = {
            "notificationlab/worker/NotificationWorker.class": option,
            "notificationlab/campaign/batch/CampaignDeliveryPilotTest.class": option,
            "notificationlab/provider/HttpPushProvider.class": b"/pushes/batch",
            "notificationmock/MockPushEndpoint.class": b"/pushes/batch",
        }
        if not all((namespace / path).is_file() and token in (namespace / path).read_bytes()
                   for path, token in compiled.items()):
            parser.error("Compile the campaign HTTP batch worker, pilot, provider and Mock endpoint")
    if args.campaign_preload and not (runtime / "classes/dev/jinhyeon/notificationlab/worker/CampaignTargetPreloader.class").is_file():
        parser.error("Compile CampaignTargetPreloader before enabling the experiment")
    if args.extended_timeouts:
        mock = runtime / "classes/dev/jinhyeon/notificationlab/campaign/batch/IsolatedCampaignMock.class"
        if not mock.is_file() or b"campaign.delivery.mockCheckpointMinutes" not in mock.read_bytes():
            parser.error("Compile IsolatedCampaignMock with the configurable checkpoint timeout patch")
    if args.file_io and not (runtime / "classes/dev/jinhyeon/notificationlab/campaign/batch/CampaignFileIo.class").is_file():
        parser.error("Compile the scheduled file I/O overlay for --file-io")
    if args.segment_timing and not (
            runtime / "classes/dev/jinhyeon/notificationlab/experiments/CampaignReceiptSegments.class").is_file():
        parser.error("Compile CampaignReceiptSegments with s9-scheduled-campaign-receipt-commit-segments.patch")
    if not (runtime / "classes/dev/jinhyeon/notificationlab/campaign/batch/SharedCpuSystem.class").is_file():
        parser.error("Patched scheduled-campaign runtime required")
    if args.compare == "campaign-processes" and not (
            runtime / "classes/dev/jinhyeon/notificationlab/campaign/batch/CampaignWorkerProcesses.class").is_file():
        parser.error("Two-process scheduled-campaign runtime required")
    if args.compare in ("warm-http", "warm-routing", "warm-partitions", "response-retry", "unforced-retry") and not (
            runtime / "classes/dev/jinhyeon/notificationlab/experiments/TimedLeaseManager.class").is_file():
        parser.error("The warm HTTP diagnostic overlay is required")
    if args.compare in ("warm-partitions", "response-retry", "unforced-retry") and not (
            runtime / "classes/dev/jinhyeon/notificationlab/campaign/batch/CampaignWarmupPartitions.class").is_file():
        parser.error("The per-consumer warm-up fixture is required")
    if args.compare == "response-retry" and not (
            runtime / "classes/dev/jinhyeon/notificationexperiment/DelayedCampaignResponse.class").is_file():
        parser.error("The single delayed-response overlay is required")
    if args.compare == "unforced-retry" and not (
            runtime / "classes/dev/jinhyeon/notificationlab/campaign/batch/UnforcedCampaignEvidence.class").is_file():
        parser.error("The unforced campaign observation overlay is required")
    if args.campaign_precheck_batch is not None and not (
            runtime / "classes/dev/jinhyeon/notificationlab/worker/CampaignPermitPrecheck.class").is_file():
        parser.error("A scheduled runtime with the campaign permit precheck is required")
    campaign_id = str(uuid.UUID(args.synthetic_campaign_id_file.read_text().strip()))
    if args.precheck_100k or args.reproduce_realtime_timeout:
        pilot = runtime / "classes/dev/jinhyeon/notificationlab/campaign/batch"
        if not all((pilot / name).is_file() for name in ("CampaignAcceptanceCheckpoint.class", "CampaignTimeoutRehearsal.class")):
            parser.error("Build the scheduled runtime with s9-scheduled-campaign-timeout-checkpoint.patch to retain timeout evidence")
    if args.http_cpu_window and not (runtime / "classes/dev/jinhyeon/notificationlab/campaign/batch/CampaignCpuWindow.class").is_file():
        parser.error("The HTTP and CPU timing overlay is required")
    if measure_mock_memory and not (runtime / "classes/dev/jinhyeon/notificationlab/campaign/batch/MockMemoryProfile.class").is_file():
        parser.error("The Mock memory measurement overlay is required")
    if args.isolated_roles and not (runtime / "classes/dev/jinhyeon/notificationlab/campaign/batch/IsolatedCampaignMock.class").is_file():
        parser.error("The isolated campaign role overlay is required")
    small, large = cpu_ids(args.two_cpus), cpu_ids(args.four_cpus)
    if len(small) != 2 or len(large) != 4 or not small < large:
        parser.error("Use nested CPU lists with 2 and 4 CPUs")
    images = {role: output("image", "inspect", "--format", "{{.Id}}", image) for role, image in IMAGES.items()}
    args.output.mkdir(parents=True, exist_ok=False)
    write_json(args.output / "environment.json", dict(images=IMAGES, imageIds=images,
               docker=json.loads(output("info", "--format", '{"vcpus":{{.NCPU}},"memoryBytes":{{.MemTotal}},"cgroup":"{{.CgroupVersion}}","architecture":"{{.Architecture}}"}'))))
    if args.compare in ("response-retry", "unforced-retry"):
        run_case(args.output, runtime, campaign_id, 1, args.campaign_cpus or args.four_cpus, images, campaign_rate=1000,
                 consumers_per_process=2, warm_http=True, routing="ordinal-round-robin",
                 request_partitions=args.request_partitions or 6,
                 delayed_response=args.compare == "response-retry", observe_unforced=args.compare == "unforced-retry",
                 guarded_result_update=args.guarded_result_update, http_cpu_window=args.http_cpu_window,
                 isolated_roles=args.isolated_roles, isolated_mock_memory_mib=args.isolated_mock_memory_mib or 256,
                 mock_memory_profile=args.mock_memory_profile, mock_memory_boundaries_only=args.mock_memory_boundaries_only,
                 campaign_precheck_batch=args.campaign_precheck_batch, precheck_100k=args.precheck_100k,
                 reproduce_realtime_timeout=args.reproduce_realtime_timeout, segment_timing=args.segment_timing,
                 file_io=args.file_io, receipt_sync_batch_size=args.receipt_sync_batch_size,
                 receipt_group_timing=args.receipt_group_timing, slow_receipts=args.slow_receipts,
                 receipt_storage=args.receipt_storage, commit_file_overlap=args.commit_file_overlap,
                 commit_session_waits=args.commit_session_waits, campaign_write_limit=args.campaign_write_limit,
                 schedule_lead_seconds=args.schedule_lead_seconds, extended_timeouts=args.extended_timeouts,
                 campaign_http_limit=args.campaign_http_limit, receipt_directory=args.receipt_directory,
                 checkpoint_minutes=args.mock_checkpoint_minutes, campaign_preload=args.campaign_preload,
                 campaign_preload_discovery_delay_ms=args.campaign_preload_discovery_delay_ms,
                 campaign_completion_batch_size=args.campaign_completion_batch_size,
                 campaign_claim_batch_size=args.campaign_claim_batch_size,
                 campaign_http_batch_size=args.campaign_http_batch_size, realtime_mysql_layout=args.realtime_mysql_layout,
                 campaign_mysql_cpus=args.campaign_mysql_cpus)
        return
    if args.compare == "warm-partitions":
        failures = []
        for index, count in enumerate((6, 4, 4, 6), start=1):
            try:
                run_case(args.output, runtime, campaign_id, index, args.four_cpus, images,
                         campaign_rate=1000, consumers_per_process=2, warm_http=True,
                         routing="ordinal-round-robin", request_partitions=count)
            except FailedPartitionTrial as failure:
                print("FAIL", failure, flush=True)
                failures.append(str(failure))
        if failures:
            raise RuntimeError("Partition comparison has failed trials: " + ", ".join(failures))
        return
    if args.compare == "warm-routing":
        order = ("default-key-hash", "ordinal-round-robin", "ordinal-round-robin", "default-key-hash")
        for index, routing in enumerate(order, start=1):
            run_case(args.output, runtime, campaign_id, index, args.four_cpus, images,
                     campaign_rate=1000, consumers_per_process=2, warm_http=True, routing=routing)
        return
    if args.compare == "warm-http":
        for index in (1, 2):
            run_case(args.output, runtime, campaign_id, index, args.four_cpus, images,
                     campaign_rate=1000, consumers_per_process=2, warm_http=True)
        return
    if args.compare == "campaign-processes":
        for index, consumers in enumerate((2, 3, 3, 2), start=1):
            run_case(args.output, runtime, campaign_id, index, args.four_cpus, images,
                     campaign_rate=1000, consumers_per_process=consumers)
        return
    if args.compare == "campaign-rate":
        first, second = args.campaign_rates or (200, 400)
        cases = [(args.four_cpus, rate) for rate in (first, second, second, first)]
    else:
        cases = [(mask, 200) for mask in (args.two_cpus, args.four_cpus, args.four_cpus, args.two_cpus)]
    for index, (mask, rate) in enumerate(cases, start=1):
        run_case(args.output, runtime, campaign_id, index, mask, images,
                 campaign_rate=rate, compare_rate=args.compare == "campaign-rate")

if __name__ == "__main__":
    main()
