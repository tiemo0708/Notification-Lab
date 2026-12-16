package dev.jinhyeon.notificationlab.provider;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpServer;
import dev.jinhyeon.notificationlab.campaign.batch.RealtimeAdmissionProcess;
import dev.jinhyeon.notificationlab.campaign.batch.SeparateJvmSelect;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.HttpTimeoutException;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.common.TopicPartition;
import org.awaitility.core.ConditionTimeoutException;
import org.springframework.core.io.ClassPathResource;
import org.springframework.jdbc.core.JdbcTemplate;
import redis.clients.jedis.Jedis;

/** One bounded REALTIME client and a separate, loopback-only HTTP provider in the test JVM. */
final class StandbyRealtimeProbe implements AutoCloseable {
    static final boolean TIMING = Boolean.getBoolean("preparedFcm.realtimeTiming");
    private static final String TOPIC = "notification.requested.v1";
    private static final String GROUP = "notification-worker-v1";
    private static final int SAMPLES = 32;
    private static final int INTERVAL_MS = 160; // Below the reserved 8/s, fits inside the 6s hold.
    private final ObjectMapper json = new ObjectMapper();
    private final HttpServer mock;
    private final HttpClient http = HttpClient.newHttpClient();
    private final AtomicInteger calls = new AtomicInteger();
    private final Map<UUID, Long> requests = new LinkedHashMap<>();
    private final Map<UUID, Long> accepted = new ConcurrentHashMap<>();
    private final Path receipts;
    private final RealtimeTrialJournal journal;
    private final AtomicInteger replayCalls = new AtomicInteger();
    private int verifiedThrough;

    Path progressFile() { return journal.file(); }
    private URI endpoint;
    private Path appLog;

    StandbyRealtimeProbe(Path directory, int redisPort) throws IOException {
        try (var client = new Jedis("127.0.0.1", redisPort)) {
            client.eval(new ClassPathResource("redis/initialize-split-quota.lua").getContentAsString(StandardCharsets.UTF_8),
                    List.of("notification-lab:provider:mock:quota"), List.of("10", "10", "2", "2"));
        }
        journal = new RealtimeTrialJournal(directory);
        receipts = Files.createDirectory(directory.resolve("realtime-receipts"));
        mock = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 8);
        mock.createContext("/pushes", exchange -> {
            try (exchange) {
                calls.incrementAndGet();
                UUID id = UUID.fromString(json.readTree(exchange.getRequestBody()).path("notificationId").asText());
                if (!id.toString().equals(exchange.getRequestHeaders().getFirst("Idempotency-Key"))) {
                    exchange.sendResponseHeaders(400, -1);
                    return;
                }
                var path = receipts.resolve(id.toString());
                try {
                    Files.writeString(path, "http-mock-" + UUID.randomUUID(), StandardOpenOption.CREATE_NEW,
                            StandardOpenOption.WRITE, StandardOpenOption.SYNC);
                    accepted.put(id, System.nanoTime());
                } catch (FileAlreadyExistsException replay) {
                    replayCalls.incrementAndGet();
                    // Return the original receipt. The call counter still exposes a duplicate attempt.
                }
                var body = json.writeValueAsBytes(Map.of("providerMessageId", Files.readString(path)));
                exchange.getResponseHeaders().set("Content-Type", "application/json");
                exchange.sendResponseHeaders(202, body.length);
                exchange.getResponseBody().write(body);
            }
        });
        mock.start();
    }

    int port() { return mock.getAddress().getPort(); }

    void warmUp(Path log, JdbcTemplate db, Admin admin) throws Exception {
        appLog = log;
        var port = Pattern.compile("Tomcat started on port (\\d+) \\(http\\)").matcher(Files.readString(log));
        assertThat(port.find()).as("REALTIME application port").isTrue();
        endpoint = URI.create("http://127.0.0.1:" + port.group(1) + "/notifications");
        run("warmup", 8, db, admin);
    }

    void measure(String phase, JdbcTemplate db, Admin admin) throws Exception {
        run(phase, SAMPLES, db, admin);
    }

    private void run(String phase, int count, JdbcTemplate db, Admin admin) throws Exception {
        var ids = new ArrayList<UUID>();
        var apiUs = new ArrayList<Long>();
        checkpoint(phase, "START", count, apiUs, null, Map.of());
        long started = System.nanoTime();
        long next = started;
        for (int i = 0; i < count; i++) {
            String key = UUID.randomUUID().toString();
            var request = HttpRequest.newBuilder(endpoint).timeout(Duration.ofSeconds(5))
                    .header("Content-Type", "application/json")
                    .header("Idempotency-Key", key)
                    .POST(HttpRequest.BodyPublishers.ofString("""
                            {"recipientId":"synthetic","title":"realtime","body":"test"}
                            """));
            if (TIMING) request.header(RealtimeAdmissionProcess.ORDINAL, Integer.toString(requests.size() + 1));
            var post = request.build();
            TimeUnit.NANOSECONDS.sleep(next - System.nanoTime());
            var clientEvent = new SeparateJvmSelect.Post();
            clientEvent.ordinal = requests.size() + 1;
            clientEvent.begin();
            long sent = System.nanoTime();
            next = sent + TimeUnit.MILLISECONDS.toNanos(INTERVAL_MS);
            HttpResponse<byte[]> response;
            try {
                response = http.send(post, HttpResponse.BodyHandlers.ofByteArray());
            } catch (HttpTimeoutException timeout) {
                recordFailure(timeout, phase, count, apiUs, key, sent, db, admin);
                throw timeout;
            } finally {
                clientEvent.commit();
            }
            apiUs.add(TimeUnit.NANOSECONDS.toMicros(System.nanoTime() - sent));
            assertThat(response.statusCode()).isEqualTo(202);
            var id = UUID.fromString(json.readTree(response.body()).path("notificationId").asText());
            assertThat(requests.putIfAbsent(id, sent)).isNull();
            ids.add(id);
        }
        // Never release the campaign receipt to make a stalled REALTIME probe pass.
        try {
            await().alias(phase + " REALTIME offset and receipt").pollInterval(Duration.ofMillis(30))
                    .atMost(Duration.ofSeconds(10)).until(() -> accepted.size() == requests.size()
                            && committed(admin).stream().mapToLong(Long::longValue).sum() == requests.size()
                            && published(db) == requests.size());
        } catch (ConditionTimeoutException timeout) {
            // A timed-out wait is distinct from an unacknowledged POST.
            recordFailure(timeout, phase, count, apiUs, null, started, db, admin);
            throw timeout;
        }
        var offsets = committed(admin);
        verifyOffsets(admin, offsets);
        verifyReceipts(db, requests.keySet());
        if (TIMING) exportTimings(count);
        var acceptUs = ids.stream().map(id -> TimeUnit.NANOSECONDS.toMicros(accepted.get(id) - requests.get(id))).toList();
        long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started);
        verifiedThrough = requests.size();
        checkpoint(phase, "VERIFIED", count, apiUs, null, Map.of("offsets", offsets,
                "published", verifiedThrough, "acceptUs", acceptUs, "elapsedMs", elapsedMs));
        System.out.printf("FCM_REALTIME phase=%s count=%d elapsedMs=%d calls=%d receipts=%d offsets=%s apiUs=%s acceptUs=%s%n",
                phase, count, elapsedMs, calls.get(), accepted.size(),
                csv(offsets), csv(apiUs), csv(acceptUs));
    }

    private void checkpoint(String phase, String state, int count, List<Long> apiUs,
                            Integer unconfirmed, Map<String, Object> evidence) throws IOException {
        journal.write(new RealtimeTrialJournal.Entry(phase, state, count, verifiedThrough, requests.size(),
                unconfirmed, count - apiUs.size() - (unconfirmed == null ? 0 : 1), calls.get(), accepted.size(),
                replayCalls.get(), apiUs, evidence));
    }

    private void recordFailure(Exception failure, String phase, int count, List<Long> apiUs, String key,
                               long started, JdbcTemplate db, Admin admin) {
        Integer ordinal = key == null ? null : requests.size() + 1;
        int receiptsAtTimeout = accepted.size();
        int callsAtTimeout = calls.get();
        String positions = "unavailable";
        var evidence = new LinkedHashMap<String, Object>();
        evidence.put("elapsedUs", TimeUnit.NANOSECONDS.toMicros(System.nanoTime() - started));
        // Persist the client boundary before any potentially unavailable admin or database read.
        try {
            checkpoint(phase, key == null ? "WAIT_TIMEOUT" : "POST_TIMEOUT", count, apiUs, ordinal, evidence);
        } catch (Exception error) {
            failure.addSuppressed(error);
        }
        try {
            var offsets = committed(admin);
            positions = csv(offsets);
            evidence.put("offsets", offsets);
            verifyOffsets(admin, offsets);
            evidence.put("endsMatchNoRetryOrDlq", true);
        } catch (Exception | AssertionError error) {
            failure.addSuppressed(error);
            if (error instanceof InterruptedException) Thread.currentThread().interrupt();
        }
        try {
            evidence.put("published", published(db));
            var known = new HashSet<>(requests.keySet());
            if (key != null) {
                var result = db.queryForList("SELECT notification_id FROM notification "
                                + "WHERE traffic_class = 'REALTIME' AND idempotency_key = ?",
                        String.class, key.getBytes(StandardCharsets.UTF_8));
                if (result.size() == 1) {
                    var id = UUID.fromString(result.getFirst());
                    if (!known.add(id)) throw new IllegalStateException("Reused notification");
                    evidence.put("unconfirmedHasMockReceipt", accepted.containsKey(id));
                }
            }
            // A missing row at this instant is not proof of loss. Never retry or advance an offset here.
            verifyReceipts(db, known);
            evidence.put("matchedDurableReceipts", known.size());
        } catch (Exception | AssertionError error) {
            failure.addSuppressed(error);
        }
        if (key == null) {
            System.out.printf("FCM_REALTIME_TIMEOUT phase=%s expected=%d calls=%d receipts=%d "
                            + "offsetsAfter=%s publishedAfter=%s apiUs=%s%n",
                    phase, requests.size(), callsAtTimeout, receiptsAtTimeout, positions,
                    evidence.getOrDefault("published", -1), csv(apiUs));
        }
        try {
            evidence.put("diagnosticErrors", failure.getSuppressed().length);
            checkpoint(phase, "AFTER_TIMEOUT", count, apiUs, ordinal, evidence);
        } catch (Exception error) {
            failure.addSuppressed(error);
        }
    }

    // Pair by synthetic ordinal only. Child and client clocks have separate origins.
    private void exportTimings(int count) throws IOException {
        var rows = Files.readAllLines(appLog).stream().filter(line -> line.startsWith("FCM_JDBC ")).toList();
        assertThat(rows.size()).as("one submission trace per POST").isEqualTo(requests.size());
        for (int i = rows.size() - count; i < rows.size(); i++) {
            var row = rows.get(i);
            assertThat(row).matches("FCM_JDBC n=" + (i + 1)
                    + " serverNs=\\d+ storeNs=\\d+ jdbcNs=\\d+ acquireNs=\\d+ commitNs=\\d+ releaseNs=\\d+ autoNs=\\d+ sqlNs=\\d+(,\\d+){3}");
            System.out.println(row);
        }
    }

    private static String csv(List<Long> samples) {
        return samples.stream().map(String::valueOf).collect(Collectors.joining(","));
    }

    private static int published(JdbcTemplate db) {
        return db.queryForObject("""
                SELECT COUNT(*) FROM outbox_event
                WHERE traffic_class = 'REALTIME' AND status = 'PUBLISHED'
                """, Integer.class);
    }

    private static List<Long> committed(Admin admin) throws Exception {
        var offsets = admin.listConsumerGroupOffsets(GROUP).partitionsToOffsetAndMetadata().get(3, TimeUnit.SECONDS);
        var positions = new ArrayList<Long>();
        for (int i = 0; i < 3; i++) {
            var offset = offsets.get(new TopicPartition(TOPIC, i));
            positions.add(offset == null ? 0L : offset.offset());
        }
        return positions;
    }

    private static void verifyOffsets(Admin admin, List<Long> offsets) throws Exception {
        var query = new LinkedHashMap<TopicPartition, OffsetSpec>();
        for (String topic : List.of(TOPIC, TOPIC + ".retry", TOPIC + ".dlq")) {
            for (int i = 0; i < 3; i++) query.put(new TopicPartition(topic, i), OffsetSpec.latest());
        }
        var ends = admin.listOffsets(query).all().get(3, TimeUnit.SECONDS);
        ends.forEach((partition, end) -> assertThat(end.offset())
                .isEqualTo(TOPIC.equals(partition.topic()) ? offsets.get(partition.partition()) : 0L));
    }

    private void verifyReceipts(JdbcTemplate db, Set<UUID> expected) throws IOException {
        int total = expected.size();
        assertThat(calls.get()).isEqualTo(total);
        assertThat(accepted.keySet().equals(expected)).isTrue();
        var rows = db.queryForList("""
                SELECT n.notification_id, n.provider_message_id FROM notification n
                JOIN delivery_task t ON t.notification_id = n.notification_id
                JOIN delivery_attempt a ON a.task_id = t.task_id
                JOIN outbox_event o ON o.notification_id = n.notification_id
                WHERE n.traffic_class = 'REALTIME' AND n.status = 'PROVIDER_ACCEPTED'
                  AND t.attempt_count = 1 AND a.attempt_no = 1 AND a.outcome = 'PROVIDER_ACCEPTED'
                  AND o.traffic_class = 'REALTIME' AND o.event_type = 'NOTIFICATION_REQUESTED'
                  AND o.status = 'PUBLISHED' AND o.attempt_count = 1
                """);
        assertThat(rows.size()).isEqualTo(total);
        var remaining = new HashSet<>(expected);
        for (var row : rows) {
            var id = UUID.fromString((String) row.get("notification_id"));
            assertThat(remaining.remove(id)).isTrue();
            assertThat(Files.readString(receipts.resolve(id.toString())).equals(row.get("provider_message_id"))).isTrue();
        }
        assertThat(remaining.isEmpty()).isTrue();
    }

    @Override
    public void close() {
        mock.stop(0);
        http.close();
    }
}
