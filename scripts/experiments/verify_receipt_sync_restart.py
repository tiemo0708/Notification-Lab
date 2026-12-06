"""Kill a disposable HTTP Mock immediately after its 202 responses, then replay on the same H2 file."""
import argparse
import json
import os
import platform
import signal
import socket
import subprocess
import tempfile
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, closing, contextmanager
from http.client import HTTPConnection
from pathlib import Path
from threading import Barrier


def request(conn, method, path, body=None, key=None, *, receipt_groups=False):
    headers = {"Content-Type": "application/json", "Idempotency-Key": key} if key else {}
    conn.request(method, path, body, headers)
    response = conn.getresponse()
    payload = json.loads(response.read())
    if receipt_groups:
        sizes = dict(item.split("=") for item in response.getheader("X-Lab-Receipt-Groups").split(","))
        return response.status, payload, {size: int(count) for size, count in sizes.items()}
    return response.status, payload


@contextmanager
def mock(java, classpath, database, port, size, log, entrypoint):
    with log.open("wb") as stream:
        proc = subprocess.Popen([
            java, "-Xms64m", "-Xmx128m", "-XX:ActiveProcessorCount=4", "-cp", classpath,
            entrypoint,
            "--server.address=127.0.0.1", f"--server.port={port}", "--mock.http.max-in-flight=8",
            "--mock.http.mode=SUCCESS", "--mock.http.response-delay-ms=1",
            f"--mock.http.receipt-sync-batch-size={size}", "--mock.http.receipt-sync-wait-ms=1",
            f"--mock.http.idempotency-file={database}", "--logging.level.root=WARN", "--spring.main.banner-mode=off",
        ], stdout=stream, stderr=subprocess.STDOUT)
        try:
            deadline = time.monotonic() + 25
            while time.monotonic() < deadline and proc.poll() is None:
                try:
                    with closing(HTTPConnection("127.0.0.1", port, timeout=2)) as conn:
                        status, config = request(conn, "GET", "/mock/config")
                    if (status == 200 and config["idempotencyFile"] == str(database)
                            and config["receiptSyncBatchSize"] == size and config["receiptSyncWaitMs"] == 1):
                        break
                except OSError:
                    pass
                time.sleep(0.05)
            else:
                raise RuntimeError(f"Mock failed to start; see {log}")
            yield proc
        finally:
            if proc.poll() is None:
                proc.terminate()
                try:
                    proc.wait(timeout=12)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait()


def trial(runtime, output, java, size, observer_classes=None):
    paths = [runtime / "classes", runtime / "lib/*"]
    entrypoint = str(Path(__file__).with_name("ReceiptRestartMock.java").resolve())
    if observer_classes is not None:
        paths.insert(0, observer_classes)
        entrypoint = "ReceiptRestartMock"
    cp = os.pathsep.join(map(str, paths))
    with tempfile.TemporaryDirectory() as tmp, socket.socket() as available:
        database = Path(tmp) / "receipts"
        available.bind(("127.0.0.1", 0))
        port = available.getsockname()[1]
        available.close()
        keys = [str(uuid.uuid4()) for _ in range(size)]
        bodies = [json.dumps(dict(notificationId=key, recipientId="synthetic", title="synthetic", body="test")) for key in keys]
        with mock(java, cp, database, port, size, output / f"{size}-initial.log", entrypoint) as first:
            with ExitStack() as stack, ThreadPoolExecutor(max_workers=size) as pool:
                conns = [stack.enter_context(closing(HTTPConnection("127.0.0.1", port, timeout=8))) for _ in keys]
                for conn, body in zip(conns, bodies):
                    # Warm validation on each connection. An invalid key cannot create a receipt.
                    assert request(conn, "POST", "/pushes", body, "invalid-key")[0] == 400
                    assert request(conn, "GET", "/mock/stats")[1]["storedAcceptances"] == 0
                barrier = Barrier(size, timeout=8)

                def send(i):
                    barrier.wait()
                    status, receipt, groups = request(conns[i], "POST", "/pushes", bodies[i], keys[i], receipt_groups=True)
                    return time.monotonic_ns(), status, receipt, groups

                originals = list(pool.map(send, range(size)))
                # No intervening request, graceful shutdown, file copy, or sleep.
                first.kill()
                signalled = time.monotonic_ns()
                assert first.wait(timeout=8) == -signal.SIGKILL
            assert all(row[1] == 202 for row in originals)
            groups = {str(k): max(row[3][str(k)] for row in originals) for k in range(1, size + 1)}
            assert sum(int(k) * count for k, count in groups.items()) == size
            ids = [row[2]["providerMessageId"] for row in originals]
            assert len(set(ids)) == size and all(value.startswith("http-mock-") for value in ids)
            assert database.with_suffix(".mv.db").is_file()
        with mock(java, cp, database, port, size, output / f"{size}-restart.log", entrypoint) as second:
            assert second.pid != first.pid
            with closing(HTTPConnection("127.0.0.1", port, timeout=8)) as conn:
                initial = request(conn, "GET", "/mock/stats")[1]
                assert initial["storedAcceptances"] == size and initial["accepted"] == initial["idempotencyReplays"] == 0
                for key, body, receipt in zip(keys, bodies, ids):
                    status, replay = request(conn, "POST", "/pushes", body, key)
                    assert status == 202 and replay["providerMessageId"] == receipt
                status, conflict = request(conn, "POST", "/pushes", bodies[0].replace('"test"', '"changed"'), keys[0])
                assert status == 409 and conflict["errorCode"] == "MOCK_IDEMPOTENCY_CONFLICT"
                stats = request(conn, "GET", "/mock/stats")[1]
                assert stats["storedAcceptances"] == stats["idempotencyReplays"] == size and stats["accepted"] == 0
        cgroup = Path("/sys/fs/cgroup")
        resources = {p.name: p.read_text().strip() for p in (cgroup / "memory.max", cgroup / "memory.swap.max",
                     cgroup / "cpuset.cpus.effective") if p.is_file()}
        return dict(system=platform.system(), architecture=platform.machine(), cgroup=resources, sizeLimit=size, waitMs=1, firstProcessExit=-signal.SIGKILL, freshJvm=True, acked=size,
                    lastAckToKillMs=(signalled - max(row[0] for row in originals)) / 1e6,
                    checkpointGroupsBeforeKill=groups, restoredBeforeRetry=initial["storedAcceptances"], sameReceiptReplays=size,
                    newAcceptancesAfterRestart=stats["accepted"], changedPayloadStatus=status)


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("Run with assertions enabled")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("runtime", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--java", default="java")
    parser.add_argument("--observer-classes", type=Path, help="Compiled ReceiptRestartMock for a JRE-only host")
    args = parser.parse_args()
    args.output.mkdir(parents=True, exist_ok=False)
    for limit in (1, 5):
        result = trial(args.runtime.resolve(), args.output, args.java, limit, args.observer_classes)
        (args.output / f"{limit}.json").write_text(json.dumps(result, indent=2) + "\n")
        print(json.dumps(result), flush=True)
