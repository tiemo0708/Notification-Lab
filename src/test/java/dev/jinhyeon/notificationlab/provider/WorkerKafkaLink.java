package dev.jinhyeon.notificationlab.provider;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.DataInputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketException;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.requests.HeartbeatRequest;
import org.apache.kafka.common.requests.JoinGroupRequest;
import org.apache.kafka.common.requests.RequestHeader;
import org.apache.kafka.common.requests.SyncGroupRequest;
import org.testcontainers.kafka.KafkaContainer;

/** Loopback-only, plaintext Kafka link for the disposable Worker pair. No payloads are logged. */
final class WorkerKafkaLink implements AutoCloseable {
    private static final int LISTENER = 19092;
    private static final String HOST = "127.0.0.1";
    private final ExecutorService io = Executors.newVirtualThreadPerTaskExecutor();
    private final AtomicReference<Exception> failure = new AtomicReference<>();
    private ServerSocket listener;
    private int delayMs;
    private long probeMicros;
    private volatile Members watched;
    private volatile StartupSync startup;

    private static final class Members {
        final String group;
        final String owner;
        final String standby;
        final long watchStart = System.nanoTime();
        long heartbeatRequestBytes;
        int ownerBeats;
        int standbyBeats;
        volatile long lastOwnerBeat;
        long standbyJoin;
        long beforeResumeBeat;
        long afterResumeBeat;
        int joins;
        int generation = -1;
        int generationChanges;

        Members(String group, List<String> ids) {
            this.group = group;
            owner = ids.getFirst();
            standby = ids.getLast();
        }

        synchronized void forwarded(byte[] frame, long time) {
            var data = ByteBuffer.wrap(frame, 4, frame.length - 4).slice();
            short key = data.getShort(0);
            if (key != ApiKeys.HEARTBEAT.id && key != ApiKeys.JOIN_GROUP.id) return;
            var header = RequestHeader.parse(data);
            if (key == ApiKeys.HEARTBEAT.id) {
                var beat = HeartbeatRequest.parse(data, header.apiVersion()).data();
                if (!group.equals(beat.groupId())) return;
                if (generation != -1 && generation != beat.generationId()) generationChanges++;
                generation = beat.generationId();
                // The original process may rejoin with a new ID. The standby ID must remain stable.
                if (beforeResumeBeat != 0 && afterResumeBeat == 0 && !standby.equals(beat.memberId())) {
                    afterResumeBeat = time;
                }
                if (owner.equals(beat.memberId())) {
                    lastOwnerBeat = time;
                    ownerBeats++;
                }
                if (standby.equals(beat.memberId())) standbyBeats++;
                // Count just the two observed Workers' Kafka requests, including the four-byte length.
                if (owner.equals(beat.memberId()) || standby.equals(beat.memberId())) heartbeatRequestBytes += frame.length;
            } else {
                var join = JoinGroupRequest.parse(data, header.apiVersion()).data();
                if (!group.equals(join.groupId())) return;
                joins++;
                if (standby.equals(join.memberId()) && standbyJoin == 0) {
                    standbyJoin = time;
                }
            }
        }
    }

    KafkaContainer configure(KafkaContainer broker) {
        if (!Boolean.getBoolean("preparedFcm.kafkaLink")) return broker;
        try {
            listener = new ServerSocket();
            listener.bind(new InetSocketAddress(HOST, 0), 32);
        } catch (IOException error) {
            throw new UncheckedIOException(error);
        }
        broker.addExposedPort(LISTENER);
        return broker.withListener("0.0.0.0:" + LISTENER, this::address);
    }

    String workerAddress(KafkaContainer broker) {
        return listener == null ? broker.getBootstrapServers() : address();
    }

    private String address() {
        return HOST + ":" + listener.getLocalPort();
    }

    void start(KafkaContainer broker, int oneWayMs) throws Exception {
        assertThat(listener).as("Run preparedFcmKafkaDelayTrial to enable the isolated listener").isNotNull();
        delayMs = oneWayMs;
        var target = new InetSocketAddress(HOST, broker.getMappedPort(LISTENER));
        io.execute(() -> {
            try {
                // Bound total accepted connections per case as well as each direction's frame queue.
                for (int i = 0; i < 64; i++) {
                    Socket worker = listener.accept();
                    io.execute(() -> connect(worker, target));
                }
                failure.compareAndSet(null, new IOException("Kafka link connection budget exceeded"));
            } catch (IOException error) {
                if (!listener.isClosed()) failure.compareAndSet(null, error);
            }
        });
        try (var probe = Admin.create(Map.of("bootstrap.servers", address()))) {
            // Verify the advertised listener too. Changing only bootstrap.servers would bypass the delay.
            var nodes = probe.describeCluster().nodes().get(10, TimeUnit.SECONDS);
            assertThat(nodes).singleElement().satisfies(node ->
                    assertThat(node.host() + ":" + node.port()).isEqualTo(address()));
            long[] times = new long[5];
            for (int i = 0; i < times.length; i++) {
                long start = System.nanoTime();
                probe.describeCluster().nodes().get(5, TimeUnit.SECONDS);
                times[i] = TimeUnit.NANOSECONDS.toMicros(System.nanoTime() - start);
            }
            Arrays.sort(times);
            probeMicros = times[2];
            assertThat(probeMicros).isGreaterThanOrEqualTo(2_000L * delayMs);
        }
    }

    private void connect(Socket worker, InetSocketAddress target) {
        try (worker; var broker = new Socket()) {
            broker.connect(target, 3_000);
            worker.setTcpNoDelay(true);
            broker.setTcpNoDelay(true);
            io.execute(() -> forward(broker, worker, false));
            forward(worker, broker, true);
        } catch (IOException error) {
            if (!io.isShutdown()) failure.compareAndSet(null, error);
        }
    }

    private record Frame(byte[] data, long due) { }

    // Delay complete frames independently so pipelined requests do not pay for earlier frames again.
    private void forward(Socket from, Socket to, boolean request) {
        var queue = new ArrayBlockingQueue<Frame>(16);
        var reader = io.submit(() -> {
            try (from) {
                var input = new DataInputStream(from.getInputStream());
                while (true) {
                    int length = input.readInt();
                    if (length < 4 || length > 1_048_576) throw new IOException("Invalid lab Kafka frame size");
                    byte[] bytes = new byte[4 + length];
                    ByteBuffer.wrap(bytes).putInt(length);
                    input.readFully(bytes, 4, length);
                    queue.put(new Frame(bytes, System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(delayMs)));
                }
            } catch (EOFException | SocketException closed) {
                // Either peer can retire an idle connection.
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
            } catch (IOException error) {
                if (!io.isShutdown()) failure.compareAndSet(null, error);
            }
        });
        try (to) {
            var output = to.getOutputStream();
            while (!from.isClosed()) {
                var frame = queue.poll(250, TimeUnit.MILLISECONDS);
                if (frame == null) continue;
                TimeUnit.NANOSECONDS.sleep(frame.due() - System.nanoTime());
                var gate = startup;
                if (gate != null) gate.beforeWrite(from, to, request, frame.data());
                output.write(frame.data());
                var members = watched;
                if (request && members != null) members.forwarded(frame.data(), System.nanoTime());
            }
        } catch (SocketException closed) {
            // The other direction has already closed this connection.
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        } catch (Exception error) {
            if (!io.isShutdown()) failure.compareAndSet(null, error);
        } finally {
            reader.cancel(true);
        }
    }

    // Only the opt-in startup race holds one response, matched by both connection and correlation ID.
    private static final class StartupSync {
        final String group;
        final String member;
        final CountDownLatch held = new CountDownLatch(1);
        final CountDownLatch release = new CountDownLatch(1);
        int correlation;
        int generation;
        volatile Socket connection;

        StartupSync(String group, String member) {
            this.group = group;
            this.member = member;
        }

        void beforeWrite(Socket from, Socket to, boolean request, byte[] frame) throws InterruptedException {
            var data = ByteBuffer.wrap(frame, 4, frame.length - 4).slice();
            if (request && data.getShort(0) == ApiKeys.SYNC_GROUP.id) {
                var header = RequestHeader.parse(data);
                var sync = SyncGroupRequest.parse(data, header.apiVersion()).data();
                if (group.equals(sync.groupId()) && member.equals(sync.memberId())) {
                    correlation = header.correlationId();
                    generation = sync.generationId();
                    connection = to;
                }
            } else if (!request && from == connection && data.getInt(0) == correlation) {
                held.countDown();
                if (!release.await(3, TimeUnit.SECONDS)) throw new IllegalStateException("Startup SyncGroup timed out");
            }
        }
    }

    void holdNextSync(String group, String member) {
        startup = new StartupSync(group, member);
    }

    int releaseSync() throws InterruptedException {
        var gate = startup;
        try {
            assertThat(gate.held.await(2, TimeUnit.SECONDS)).isTrue();
            return gate.generation;
        } finally {
            startup = null;
            gate.release.countDown();
        }
    }

    void watch(String group, List<String> members) {
        if (listener != null) watched = new Members(group, members);
    }

    void verifyBeforeStop(int generation) {
        var sample = watched;
        if (sample == null) return;
        synchronized (sample) {
            long windowMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - sample.watchStart);
            System.out.printf("FCM_PRE generation=%d changes=%d joins=%d ownerBeats=%d standbyBeats=%d "
                            + "windowMs=%d heartbeatRequestBytes=%d%n",
                    sample.generation, sample.generationChanges, sample.joins, sample.ownerBeats, sample.standbyBeats,
                    windowMs, sample.heartbeatRequestBytes);
            assertThat(windowMs).isPositive();
            assertThat(sample.heartbeatRequestBytes).isPositive();
            assertThat(failure.get()).isNull();
            assertThat(sample.generation).isEqualTo(generation);
            assertThat(sample.generationChanges).isZero();
            assertThat(sample.joins).isZero();
        }
    }

    void awaitOwnerBeatAge(int targetMs) throws InterruptedException {
        var sample = watched;
        long previous = sample.lastOwnerBeat;
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
        while (sample.lastOwnerBeat == previous) {
            if (System.nanoTime() >= deadline) throw new AssertionError("No new owner heartbeat");
            Thread.sleep(2);
        }
        long due = sample.lastOwnerBeat + TimeUnit.MILLISECONDS.toNanos(targetMs);
        TimeUnit.NANOSECONDS.sleep(due - System.nanoTime());
    }

    void snapshot(long stop, int seconds) {
        var sample = watched;
        if (sample == null) return;
        synchronized (sample) {
            assertThat(failure.get()).isNull();
            assertThat(sample.ownerBeats).isGreaterThan(20);
            assertThat(sample.standbyBeats).isGreaterThan(20);
            if (seconds == 5) assertThat(sample.standbyJoin).isZero();
            // Zero denotes a killed owner, which never resumes.
            if (seconds == 0 || seconds == 12) assertThat(sample.standbyJoin).isGreaterThan(stop);
            if (seconds > 0) sample.beforeResumeBeat = sample.lastOwnerBeat;
            System.out.printf("FCM_LINK oneWayMs=%d probeMedianUs=%d ownerBeats=%d standbyBeats=%d "
                            + "lastOwnerBeatToStopMs=%d standbyJoinMs=%d%n", delayMs, probeMicros,
                    sample.ownerBeats, sample.standbyBeats, TimeUnit.NANOSECONDS.toMillis(stop - sample.lastOwnerBeat),
                    sample.standbyJoin == 0 ? -1 : TimeUnit.NANOSECONDS.toMillis(sample.standbyJoin - stop));
        }
    }

    void reportRecovery(int targetAgeMs, int ownerExtra, int standbyExtra, boolean standbyRead) {
        var sample = watched;
        synchronized (sample) {
            assertThat(failure.get()).isNull();
            assertThat(sample.afterResumeBeat).isGreaterThan(sample.beforeResumeBeat);
            assertThat(ownerExtra).isNotNegative();
            assertThat(standbyExtra).isNotNegative();
            System.out.printf("FCM_RECOVERY targetAgeMs=%d beatGapMs=%d joins=%d ownerAssignments=%d "
                            + "standbyAssignments=%d standbyRead=%b%n", targetAgeMs,
                    TimeUnit.NANOSECONDS.toMillis(sample.afterResumeBeat - sample.beforeResumeBeat),
                    sample.joins, ownerExtra, standbyExtra, standbyRead);
        }
    }

    @Override
    public void close() throws Exception {
        if (listener != null) listener.close();
        io.shutdownNow();
        assertThat(io.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
        assertThat(failure.get()).isNull();
    }
}
