package dev.jinhyeon.notificationlab.experiments;

import com.fasterxml.jackson.databind.ObjectMapper;
import dev.jinhyeon.notificationlab.NotificationLabApplication;
import dev.jinhyeon.notificationprotocol.PreparedPushBatch;
import dev.jinhyeon.notificationprotocol.PreparedPushBatch.Plan;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.sql.Connection;
import java.sql.DriverManager;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.LockSupport;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.IntegerDeserializer;
import org.apache.kafka.common.serialization.IntegerSerializer;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.web.servlet.context.ServletWebServerApplicationContext;

/** Local scheduled campaign experiment backed by MySQL, Kafka and the durable HTTP Mock. */
public final class PreparedCampaignTrial {
    private static final int PAGE_SIZE = 1000;
    private static final int CONSUMERS = 8;
    private static final int RATE = 40_000;
    private static final int WARM_PROBES = 50;
    private static final String BROKER = "kafka:9094";
    private static final String DB_URL = "jdbc:mysql://mysql:3306/notification_lab?allowPublicKeyRetrieval=true&useSSL=false";
    private static final URI MOCK = URI.create("http://127.0.0.1:18081" + PreparedPushBatch.PATH);
    private static final ObjectMapper JSON = new ObjectMapper();
    private final Plan plan;
    private final String topic;
    private final Path journal;
    private final Path report;
    private final byte[][] payloads;
    private final byte[][] digests;
    private final AtomicLong lastAcceptance = new AtomicLong();
    private final AtomicInteger replays = new AtomicInteger();
    private final AtomicLong nextPermit = new AtomicLong(System.nanoTime());
    private final AtomicBoolean running = new AtomicBoolean(true);
    private final CountDownLatch armed = new CountDownLatch(CONSUMERS);
    private final CountDownLatch trigger = new CountDownLatch(1);
    private final HttpClient http = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1)
            .connectTimeout(Duration.ofSeconds(2)).build();

    public static void main(String[] args) throws Exception {
        if (args[0].equals("--verify-mock-restart")) {
            var plan = new Plan(UUID.fromString(args[1]), Integer.parseInt(args[2]), PAGE_SIZE);
            verifyMockRestart(plan, Path.of(args[3]).resolve(plan.campaign().toString()));
            return;
        }
        var plan = new Plan(UUID.fromString(args[0]), Integer.parseInt(args[1]), PAGE_SIZE);
        new PreparedCampaignTrial(plan, Path.of(args[2]), Path.of(args[3])).run();
    }

    private PreparedCampaignTrial(Plan plan, Path journal, Path report) {
        this.plan = plan;
        this.topic = "prepared." + plan.campaign();
        this.journal = journal.resolve(plan.campaign().toString());
        this.report = report;
        this.payloads = new byte[plan.batches()][];
        this.digests = new byte[plan.batches()][];
    }

    private void run() throws Exception {
        try (var app = (ServletWebServerApplicationContext) new SpringApplicationBuilder(NotificationLabApplication.class)
                .web(WebApplicationType.SERVLET).run("--server.port=0", "--server.address=127.0.0.1",
                        "--spring.datasource.url=" + DB_URL, "--spring.datasource.username=notification_test",
                        "--spring.datasource.password=" + System.getenv("MYSQL_PASSWORD"),
                        "--spring.kafka.bootstrap-servers=" + BROKER,
                        "--app.provider.mode=HTTP", "--app.provider.http.base-url=http://127.0.0.1:18081",
                        "--app.worker.consumers=3", "--app.worker.max-active=3",
                        "--logging.level.root=WARN", "--spring.main.banner-mode=off")) {
            URI realtime = URI.create("http://127.0.0.1:" + app.getWebServer().getPort() + "/notifications");
            long preparationStarted = System.nanoTime();
            prepare();
            double preparationSeconds = (System.nanoTime() - preparationStarted) / 1e9;
            try (Admin admin = Admin.create(Map.of("bootstrap.servers", BROKER))) {
                admin.createTopics(List.of(new NewTopic(topic, CONSUMERS, (short) 1)))
                        .all().get(15, TimeUnit.SECONDS);
            }
            for (int i = 0; i < WARM_PROBES; i++) {
                probe(realtime, i);
                Thread.sleep(200);
            }
            awaitRealtime(WARM_PROBES);
            measure(realtime, preparationSeconds);
        } finally {
            http.close();
        }
    }

    private void prepare() throws Exception {
        try (var db = database(); var schema = db.createStatement()) {
            try (var settings = schema.executeQuery("SELECT @@innodb_flush_log_at_trx_commit, @@sync_binlog, @@log_bin")) {
                check(settings.next() && settings.getInt(1) == 1 && settings.getInt(2) == 1 && settings.getInt(3) == 1,
                        "Prepared campaign requires durable MySQL commits");
            }
            schema.execute("""
                    CREATE TABLE IF NOT EXISTS prepared_campaign_delivery (
                        campaign CHAR(36) NOT NULL, batch_no INT NOT NULL,
                        request_hash BINARY(32) NOT NULL, published BOOLEAN NOT NULL DEFAULT FALSE,
                        receipt MEDIUMBLOB, PRIMARY KEY(campaign, batch_no)
                    ) ENGINE=InnoDB
                    """);
            db.setAutoCommit(false);
            try (var insert = db.prepareStatement(
                    "INSERT INTO prepared_campaign_delivery (campaign, batch_no, request_hash) VALUES (?, ?, ?)")) {
                for (int batch = 0; batch < plan.batches(); batch++) {
                    payloads[batch] = PreparedPushBatch.request(plan, batch, "Notification-Lab synthetic campaign");
                    digests[batch] = PreparedPushBatch.hash(payloads[batch]);
                    insert.setString(1, plan.campaign().toString());
                    insert.setInt(2, batch);
                    insert.setBytes(3, digests[batch]);
                    insert.addBatch();
                }
                insert.executeBatch();
                db.commit();
            }
        }
        System.out.printf("PREPARED targets=%d batches=%d%n", plan.targets(), plan.batches());
    }

    private void measure(URI realtime, double preparationSeconds) throws Exception {
        try (var producer = new KafkaProducer<Integer, Integer>(
                Map.of("bootstrap.servers", BROKER, "acks", "all", "enable.idempotence", true,
                        "request.timeout.ms", 10_000, "delivery.timeout.ms", 30_000),
                new IntegerSerializer(), new IntegerSerializer());
             var pool = Executors.newFixedThreadPool(CONSUMERS + 1)) {
            var workers = new ArrayList<Future<Integer>>();
            try {
                for (int partition = 0; partition < CONSUMERS; partition++) {
                    int assigned = partition;
                    workers.add(pool.submit(() -> consume(assigned)));
                }
                check(armed.await(20, TimeUnit.SECONDS), "Campaign workers did not arm");
                producer.partitionsFor(topic);
                Future<List<Probe>> realtimeProbe = pool.submit(() -> {
                    trigger.await();
                    var samples = new ArrayList<Probe>();
                    while (running.get() && samples.size() < 700) {
                        samples.add(probe(realtime, WARM_PROBES + samples.size()));
                        Thread.sleep(200);
                    }
                    return samples;
                });
                Instant triggeredAt = Instant.now();
                long start = System.nanoTime();
                trigger.countDown();
                publish(producer);
                int completed = 0;
                for (var worker : workers) {
                    long budget = TimeUnit.MINUTES.toNanos(3) - (System.nanoTime() - start);
                    completed += worker.get(Math.max(1, budget), TimeUnit.NANOSECONDS);
                }
                running.set(false);
                long drained = System.nanoTime();
                check(completed == plan.batches(), "Workers did not finish every prepared batch");
                var probes = realtimeProbe.get(10, TimeUnit.SECONDS);
                awaitRealtime(WARM_PROBES + probes.size());
                long last = lastAcceptance.get();
                check(last >= start && last <= drained, "No valid campaign acceptance time");
                List<Double> mixed = probes.stream().filter(probe -> probe.startedAt() <= last)
                        .map(Probe::milliseconds).sorted().toList();
                check(!mixed.isEmpty(), "No realtime samples while the campaign was sending");
                long receipts = verifyReceipts();
                long offsets = verifyOffsets();
                check(receipts == plan.targets() && offsets == plan.batches(), "Prepared campaign did not reconcile");
                double seconds = (last - start) / 1e9;
                double p95 = mixed.get(Math.ceilDiv(mixed.size() * 95, 100) - 1);
                var result = new java.util.LinkedHashMap<String, Object>();
                result.put("triggeredAtUtc", triggeredAt.toString());
                result.put("targets", plan.targets());
                result.put("pageSize", PAGE_SIZE);
                result.put("batches", plan.batches());
                result.put("consumers", CONSUMERS);
                result.put("upstreamAttemptLimitPerSecond", RATE);
                result.put("uniqueMockAcceptances", receipts);
                result.put("preparationSeconds", preparationSeconds);
                result.put("lastAcceptanceSeconds", seconds);
                result.put("dbAndKafkaDrainSeconds", (drained - start) / 1e9);
                result.put("acceptancesPerSecond", receipts / seconds);
                result.put("realtimeSamples", mixed.size());
                result.put("realtimeP95Ms", p95);
                result.put("matchedDatabaseReceipts", receipts);
                result.put("committedKafkaRecords", offsets);
                result.put("idempotentReplays", replays.get());
                result.put("lost", 0);
                result.put("duplicateAcceptances", 0);
                result.put("within60Seconds", seconds <= 60);
                result.put("realtimeP95Within50Ms", p95 <= 50);
                JSON.writerWithDefaultPrettyPrinter().writeValue(report.toFile(), result);
                System.out.printf("VERIFIED targets=%d acceptance=%.3fs realtimeP95=%.2fms%n", receipts, seconds, p95);
            } finally {
                running.set(false);
                trigger.countDown();
            }
        }
    }

    private void publish(KafkaProducer<Integer, Integer> producer) throws Exception {
        var pending = new ArrayList<Future<RecordMetadata>>(plan.batches());
        for (int batch = 0; batch < plan.batches(); batch++) {
            pending.add(producer.send(new ProducerRecord<>(topic, batch % CONSUMERS, batch, batch)));
        }
        for (var ack : pending) ack.get(30, TimeUnit.SECONDS);
        try (var db = database(); var update = db.prepareStatement(
                "UPDATE prepared_campaign_delivery SET published = TRUE WHERE campaign = ?")) {
            update.setString(1, plan.campaign().toString());
            check(update.executeUpdate() == plan.batches(), "The prepared outbox did not mark all acknowledged batches");
        }
    }

    private int consume(int partition) throws Exception {
        try (var consumer = new KafkaConsumer<Integer, Integer>(Map.of(
                "bootstrap.servers", BROKER, "group.id", topic, "enable.auto.commit", false,
                "auto.offset.reset", "earliest", "max.poll.records", 16, "default.api.timeout.ms", 10_000),
                new IntegerDeserializer(), new IntegerDeserializer());
             var db = database()) {
            var assigned = new TopicPartition(topic, partition);
            consumer.assign(List.of(assigned));
            consumer.position(assigned);
            armed.countDown();
            trigger.await();
            int finished = 0;
            int expected = Math.ceilDiv(Math.max(0, plan.batches() - partition), CONSUMERS);
            while (running.get() && finished < expected) {
                var records = consumer.poll(Duration.ofMillis(150)).records(assigned);
                for (var record : records) {
                    int batch = record.value();
                    check(record.key() == batch && batch == partition + finished * CONSUMERS
                                    && batch < plan.batches(),
                            "Unexpected prepared outbox event order");
                    deliver(db, batch);
                    finished++;
                }
                // All receipts covered by this offset have already committed to MySQL.
                if (!records.isEmpty()) {
                    consumer.commitSync(Map.of(assigned, new OffsetAndMetadata(records.getLast().offset() + 1)));
                }
            }
            return finished;
        }
    }

    private void deliver(Connection db, int batch) throws Exception {
        byte[] receipt = send(batch);
        try (var update = db.prepareStatement("""
                UPDATE prepared_campaign_delivery SET receipt = ?
                WHERE campaign = ? AND batch_no = ? AND request_hash = ? AND receipt IS NULL
                """)) {
            update.setBytes(1, receipt);
            update.setString(2, plan.campaign().toString());
            update.setInt(3, batch);
            update.setBytes(4, digests[batch]);
            if (update.executeUpdate() == 1) return;
        }
        try (var read = db.prepareStatement("""
                SELECT receipt FROM prepared_campaign_delivery
                WHERE campaign = ? AND batch_no = ? AND request_hash = ?
                """)) {
            read.setString(1, plan.campaign().toString());
            read.setInt(2, batch);
            read.setBytes(3, digests[batch]);
            try (var rows = read.executeQuery()) {
                check(rows.next() && Arrays.equals(receipt, rows.getBytes(1)), "Prepared result conflict");
            }
        }
    }

    private byte[] send(int batch) throws Exception {
        var request = HttpRequest.newBuilder(MOCK).timeout(Duration.ofSeconds(5))
                .header("Content-Type", "application/octet-stream")
                .POST(HttpRequest.BodyPublishers.ofByteArray(payloads[batch])).build();
        for (int attempt = 1; attempt <= 4; attempt++) {
            awaitPermit(plan.count(batch));
            try {
                var response = http.send(request, HttpResponse.BodyHandlers.ofInputStream());
                try (var stream = response.body()) {
                    if (response.statusCode() == 202) {
                        byte[] bytes = stream.readNBytes(PreparedPushBatch.MAX_RESPONSE_BYTES + 1);
                        long receivedAt = System.nanoTime();
                        check(PreparedPushBatch.validReceipt(plan, batch, digests[batch], bytes),
                                "Invalid durable Mock receipt");
                        lastAcceptance.accumulateAndGet(receivedAt, Math::max);
                        if (response.headers().firstValue("X-Idempotent-Replay").orElse("").equals("true")) {
                            replays.incrementAndGet();
                        }
                        return bytes;
                    }
                    check(response.statusCode() == 503 || response.statusCode() == 429, "Mock rejected a prepared batch");
                }
            } catch (IOException failedAttempt) {
                if (attempt == 4) throw failedAttempt;
            }
            Thread.sleep(25L * (1 << (attempt - 1)));
        }
        throw new IOException("Prepared HTTP retry budget exhausted");
    }

    private static void verifyMockRestart(Plan plan, Path journal) throws Exception {
        try (var probe = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(1)).build()) {
            for (int batch : new int[] {0, plan.batches() - 1}) {
                byte[] body = PreparedPushBatch.request(plan, batch, "Notification-Lab synthetic campaign");
                byte[] expected = Files.readAllBytes(journal.resolve(batch + ".receipt"));
                var request = HttpRequest.newBuilder(MOCK).timeout(Duration.ofSeconds(2))
                        .header("Content-Type", "application/octet-stream")
                        .POST(HttpRequest.BodyPublishers.ofByteArray(body)).build();
                HttpResponse<byte[]> response = null;
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(25);
                while (response == null && System.nanoTime() < deadline) {
                    try {
                        response = probe.send(request, HttpResponse.BodyHandlers.ofByteArray());
                    } catch (IOException notStarted) {
                        Thread.sleep(150);
                    }
                }
                check(response != null && response.statusCode() == 202
                                && response.headers().firstValue("X-Idempotent-Replay").orElse("").equals("true")
                                && Arrays.equals(expected, response.body())
                                && PreparedPushBatch.validReceipt(plan, batch, PreparedPushBatch.hash(body), response.body()),
                        "Mock restart failed receipt replay");
            }
        }
    }

    private void awaitPermit(int recipients) throws InterruptedException {
        long now = System.nanoTime();
        long reserved = nextPermit.getAndUpdate(next -> Math.max(next, now) + recipients * 1_000_000_000L / RATE);
        long wait;
        while ((wait = reserved - System.nanoTime()) > 0) {
            if (Thread.interrupted()) throw new InterruptedException();
            LockSupport.parkNanos(wait);
        }
    }

    private record Probe(long startedAt, double milliseconds) { }

    private Probe probe(URI realtime, int ordinal) throws Exception {
        byte[] body = JSON.writeValueAsBytes(Map.of("recipientId", "prepared-realtime-" + ordinal,
                "title", "Prepared realtime probe", "body", "synthetic body"));
        var request = HttpRequest.newBuilder(realtime).timeout(Duration.ofSeconds(5))
                .header("Content-Type", "application/json").POST(HttpRequest.BodyPublishers.ofByteArray(body)).build();
        long start = System.nanoTime();
        var response = http.send(request, HttpResponse.BodyHandlers.discarding());
        long elapsed = System.nanoTime() - start;
        check(response.statusCode() == 202, "Realtime API did not accept a probe");
        return new Probe(start, elapsed / 1e6);
    }

    private void awaitRealtime(int targets) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(25);
        try (var db = database(); var query = db.prepareStatement("""
                SELECT COUNT(*) FROM notification
                WHERE recipient_id LIKE 'prepared-realtime-%' AND status = 'PROVIDER_ACCEPTED'
                """)) {
            while (System.nanoTime() < deadline) {
                try (var rows = query.executeQuery()) {
                    if (rows.next() && rows.getInt(1) == targets) return;
                }
                Thread.sleep(100);
            }
        }
        throw new IllegalStateException("Realtime deliveries did not reconcile");
    }

    private long verifyReceipts() throws Exception {
        try (var files = Files.list(journal)) {
            check(files.filter(file -> file.getFileName().toString().matches("[0-9]+\\.receipt")).count()
                    == plan.batches(), "Unexpected number of durable Mock receipt files");
        }
        long count = 0;
        try (var db = database(); var query = db.prepareStatement("""
                SELECT batch_no, request_hash, published, receipt FROM prepared_campaign_delivery
                WHERE campaign = ? ORDER BY batch_no
                """)) {
            query.setString(1, plan.campaign().toString());
            try (var rows = query.executeQuery()) {
                for (int batch = 0; batch < plan.batches(); batch++) {
                    check(rows.next() && rows.getInt(1) == batch && rows.getBoolean(3)
                            && MessageDigest.isEqual(rows.getBytes(2), digests[batch]), "Invalid prepared DB state");
                    Path file = journal.resolve(batch + ".receipt");
                    check(Files.size(file) <= PreparedPushBatch.MAX_RESPONSE_BYTES, "Mock receipt exceeds its size limit");
                    byte[] receipt = Files.readAllBytes(file);
                    check(PreparedPushBatch.validReceipt(plan, batch, digests[batch], receipt)
                            && Arrays.equals(receipt, rows.getBytes(4)), "MySQL and Mock receipt mismatch");
                    count += plan.count(batch);
                }
                check(!rows.next(), "Unexpected prepared DB rows");
            }
        }
        return count;
    }

    private long verifyOffsets() throws Exception {
        try (Admin admin = Admin.create(Map.of("bootstrap.servers", BROKER))) {
            var committed = admin.listConsumerGroupOffsets(topic).partitionsToOffsetAndMetadata().get(15, TimeUnit.SECONDS);
            var queries = new java.util.HashMap<TopicPartition, org.apache.kafka.clients.admin.OffsetSpec>();
            for (int partition = 0; partition < CONSUMERS; partition++) {
                queries.put(new TopicPartition(topic, partition), org.apache.kafka.clients.admin.OffsetSpec.latest());
            }
            var ends = admin.listOffsets(queries).all().get(15, TimeUnit.SECONDS);
            long count = 0;
            for (var end : ends.entrySet()) {
                var offset = committed.get(end.getKey());
                long latest = end.getValue().offset();
                check((offset == null ? 0 : offset.offset()) == latest, "Kafka partition has uncommitted work");
                count += latest;
            }
            return count;
        }
    }

    private static Connection database() throws Exception {
        return DriverManager.getConnection(DB_URL, "notification_test", System.getenv("MYSQL_PASSWORD"));
    }

    private static void check(boolean condition, String message) {
        if (!condition) throw new IllegalStateException(message);
    }

}
