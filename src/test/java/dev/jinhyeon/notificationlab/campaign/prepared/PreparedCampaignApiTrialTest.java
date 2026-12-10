package dev.jinhyeon.notificationlab.campaign.prepared;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.github.dockerjava.api.model.PortBinding;
import com.github.dockerjava.api.model.Ports;
import dev.jinhyeon.notificationlab.NotificationLabApplication;
import dev.jinhyeon.notificationlabtest.WorkerProcess;
import dev.jinhyeon.notificationmock.MockServerApplication;
import dev.jinhyeon.notificationprotocol.PreparedPushBatch;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.DriverManager;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.CleanupMode;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.web.servlet.context.ServletWebServerApplicationContext;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.MySQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;

@Tag("prepared-campaign-api-trial")
@Testcontainers
class PreparedCampaignApiTrialTest {
    private static final int TARGETS = Integer.parseInt(System.getProperty("preparedCampaign.targets", "100000"));
    private static final boolean LARGE_RUN = TARGETS == 1_000_000;
    private static final int BATCHES = TARGETS / PreparedPushBatch.PAGE_SIZE;
    private static final int REALTIME_PROBE_DELAY_MS = 25;
    private static final TopicPartition FIRST = new TopicPartition(PreparedCampaignDelivery.TOPIC, 0);
    private static final Duration READY_TIMEOUT = Duration.ofSeconds(35);
    private static final ObjectMapper JSON = new ObjectMapper();

    @Container
    static final MySQLContainer<?> MYSQL = mysqlContainer();
    @Container
    static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka:4.0.2")
            .withEnv("KAFKA_HEAP_OPTS", "-Xms256m -Xmx512m")
            .withCreateContainerCmdModifier(cmd -> cmd.getHostConfig().withPortBindings(
                    Arrays.stream(cmd.getExposedPorts()).map(port ->
                            new PortBinding(Ports.Binding.bindIpAndPort("127.0.0.1", 0), port)).toList()));
    @Container
    static final GenericContainer<?> REDIS = new GenericContainer<>("redis:7.4.11-alpine").withExposedPorts(6379)
            .withCreateContainerCmdModifier(cmd -> cmd.getHostConfig().withPortBindings(
                    Arrays.stream(cmd.getExposedPorts()).map(port ->
                            new PortBinding(Ports.Binding.bindIpAndPort("127.0.0.1", 0), port)).toList()));

    @TempDir(cleanup = CleanupMode.ON_SUCCESS)
    Path directory;
    private final List<Process> children = new ArrayList<>();

    @Test
    @Timeout(260)
    void verifiesPreparedCampaignThroughTheApi() throws Exception {
        Path journal = directory.resolve("prepared");
        boolean sharedMysql = Boolean.getBoolean("preparedCampaign.sharedMysql");
        try (var dedicated = sharedMysql ? null : mysqlContainer()) {
            if (dedicated != null) dedicated.start();
            run(journal, sharedMysql ? MYSQL : dedicated);
        } finally {
            for (Process child : children) if (child.isAlive()) stop(child, true);
        }
    }

    private void run(Path journal, MySQLContainer<?> realtimeDatabase) throws Exception {
        URI mock = startHttpProcess("mock", MockProcess.class, null, List.of("--server.port=0",
                "--mock.prepared.enabled=true", "--mock.prepared.journal=" + journal,
                "--mock.http.idempotency-file=" + directory.resolve("realtime"), "--mock.http.response-delay-ms=1",
                "--logging.level.root=WARN"));
        URI realtime = startHttpProcess("realtime", WorkerProcess.class, realtimeDatabase,
                arguments("REALTIME", realtimeDatabase, mock, true, true));
        try (var campaign = startApp(MYSQL, arguments("CAMPAIGN", MYSQL, mock, true, false));
             var http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(3)).build();
             var admin = Admin.create(Map.of("bootstrap.servers", KAFKA.getBootstrapServers(),
                     "default.api.timeout.ms", 5000, "request.timeout.ms", 3000))) {
            var db = campaign.getBean(JdbcTemplate.class);
            assertThat(db.queryForObject("SELECT @@innodb_flush_log_at_trx_commit * @@sync_binlog * @@log_bin", Integer.class))
                    .isEqualTo(1);
            Process first = startWorker("original", mock);
            awaitWorker(admin, first);
            var warm = new ArrayList<Double>();
            for (int i = 0; i < 30; i++) {
                Probe sample = probe(http, realtime);
                assertThat(sample.accepted()).as("Realtime API warmup request").isTrue();
                warm.add(sample.elapsedMs());
                Thread.sleep(30);
            }

            URI campaignApi = origin(campaign.getWebServer().getPort());
            Preparation prepared = prepare(http, campaignApi, db);
            var results = new LinkedHashMap<String, Object>();
            results.put("targetCountPerRun", TARGETS);
            results.put("batchSize", PreparedPushBatch.PAGE_SIZE);
            results.put("kafkaPartitions", PreparedCampaignDelivery.PARTITIONS);
            results.put("campaignHttpConnections", 8);
            results.put("relayBatchesPerPoll", PreparedCampaignDelivery.BATCHES_PER_POLL);
            results.put("relayPollDelayMs", PreparedCampaignDelivery.POLL_DELAY_MS);
            results.put("realtimeProbeDelayMs", REALTIME_PROBE_DELAY_MS);
            results.put("mysqlShared", realtimeDatabase == MYSQL);
            results.put("separateRealtimeAndMockJvm", true);
            results.put("warmupRealtimeP95Ms", percentile95(warm));
            results.put("preparationApiSeconds", prepared.apiSeconds());
            double limitSeconds = LARGE_RUN ? 60.0 : 120.0;
            results.put("lastAcceptanceLimitSeconds", limitSeconds);
            writeReport(results);

            NormalRun normal;
            try {
                normal = normalRun(http, campaignApi, realtime, db, admin, journal, prepared.id());
            } catch (Exception | AssertionError failure) {
                try {
                    results.put("incompleteNormalRun", progress(db, journal, prepared.id()));
                    writeReport(results);
                } catch (Exception reportFailure) {
                    failure.addSuppressed(reportFailure);
                }
                throw failure;
            }
            results.put("normal", normal);
            writeReport(results);
            if (!LARGE_RUN) {
                stop(first, false);
                UUID recoveryId = prepare(http, campaignApi, db).id();
                results.put("recovery", recover(http, campaignApi, mock, db, admin, journal, recoveryId));
                writeReport(results);
            }
            assertThat(normal.lastAcceptanceSeconds()).isLessThanOrEqualTo(limitSeconds);
            assertThat(normal.realtimeErrors()).isZero();
            assertThat(normal.realtimeP95Ms()).isLessThanOrEqualTo(50.0);
        }
    }

    private static MySQLContainer<?> mysqlContainer() {
        return new MySQLContainer<>("mysql:8.4.8").withDatabaseName("notification_lab")
                .withUsername("notification_test").withPassword(UUID.randomUUID().toString())
                .withCommand("--default-time-zone=+00:00", "--innodb-flush-log-at-trx-commit=1", "--sync-binlog=1")
                .withCreateContainerCmdModifier(cmd -> cmd.getHostConfig().withPortBindings(
                        Arrays.stream(cmd.getExposedPorts()).map(port ->
                                new PortBinding(Ports.Binding.bindIpAndPort("127.0.0.1", 0), port)).toList()));
    }

    private static void writeReport(Map<String, Object> results) throws Exception {
        Path report = Path.of(System.getProperty("preparedCampaign.report"));
        Files.createDirectories(report.getParent());
        JSON.writerWithDefaultPrettyPrinter().writeValue(report.toFile(), results);
    }

    private Preparation prepare(HttpClient http, URI app, JdbcTemplate db) throws Exception {
        String key = UUID.randomUUID().toString();
        String data = """
                {"name":"prepared trial","title":"준비된 캠페인","body":"Synthetic measurement only",
                 "targetCount":%d,"deliveryMode":"PREPARED"}
                """.formatted(TARGETS);
        long begin = System.nanoTime();
        var created = post(http, app, "/campaigns", data, key);
        double apiSeconds = (System.nanoTime() - begin) / 1e9;
        assertThat(created.statusCode()).isEqualTo(201);
        var body = JSON.readTree(created.body());
        UUID id = UUID.fromString(body.path("campaignId").asText());
        assertThat(body.path("preparedAt").asText()).isNotBlank();
        assertThat(body.path("status").asText()).isEqualTo("DRAFT");
        assertThat(body.path("deliveryMode").asText()).isEqualTo("PREPARED");
        assertThat(post(http, app, "/campaigns", data, key).statusCode()).isEqualTo(200);
        assertThat(post(http, app, "/campaigns", data.replace("\"PREPARED\"", "\"STANDARD\""), key).statusCode())
                .isEqualTo(409);
        assertThat(count(db, id, "published_at IS NULL AND receipt IS NULL")).isEqualTo(BATCHES);
        assertThat(db.queryForObject("SELECT COUNT(*) FROM campaign_target WHERE campaign_id=?", Integer.class, id.toString()))
                .isZero();
        System.out.printf("Prepared %,d targets via the API in %.3f seconds%n", TARGETS, apiSeconds);
        return new Preparation(id, apiSeconds);
    }

    private NormalRun normalRun(HttpClient http, URI campaign, URI realtime, JdbcTemplate db, Admin admin,
                                Path journal, UUID id) throws Exception {
        var stop = new AtomicBoolean();
        var ready = new CountDownLatch(1);
        try (var executor = Executors.newSingleThreadExecutor()) {
            var result = executor.submit(() -> {
                var samples = new ArrayList<Probe>();
                ready.countDown();
                while (!stop.get()) {
                    samples.add(probe(http, realtime));
                    Thread.sleep(REALTIME_PROBE_DELAY_MS);
                }
                return samples;
            });
            Instant trigger;
            Instant last;
            try {
                assertThat(ready.await(3, TimeUnit.SECONDS)).isTrue();
                trigger = Instant.now();
                assertThat(start(http, campaign, id)).isEqualTo(202);
                await().pollInterval(Duration.ofMillis(50)).atMost(Duration.ofSeconds(135))
                        .until(() -> count(db, id, "accepted_at IS NOT NULL") == BATCHES);
                last = db.queryForObject("SELECT MAX(accepted_at) FROM prepared_campaign_batch WHERE campaign_id=?",
                        LocalDateTime.class, id.toString()).toInstant(ZoneOffset.UTC);
            } finally {
                stop.set(true);
            }
            var samples = result.get(10, TimeUnit.SECONDS).stream()
                    .filter(sample -> !sample.started().isBefore(trigger) && !sample.started().isAfter(last))
                    .toList();
            assertThat(samples).hasSizeGreaterThanOrEqualTo(20);
            assertThat(start(http, campaign, id)).isEqualTo(200);
            var counts = reconcile(db, admin, journal, id, BATCHES);
            assertThat(counts.replayedBatches()).isZero();
            return new NormalRun(trigger.toString(), seconds(trigger, last),
                    percentile95(samples.stream().map(Probe::elapsedMs).toList()), samples.size(),
                    samples.stream().filter(sample -> !sample.accepted()).count(), counts);
        }
    }

    private Map<String, Object> progress(JdbcTemplate db, Path journal, UUID id) throws IOException {
        var progress = new LinkedHashMap<String, Object>();
        Path receipts = journal.resolve(id.toString());
        if (Files.isDirectory(receipts)) {
            try (var files = Files.list(receipts)) {
                progress.put("mockReceiptFiles", files.filter(path -> path.getFileName().toString().endsWith(".receipt")).count());
            }
        } else {
            progress.put("mockReceiptFiles", 0);
        }
        progress.put("publishedBatches", count(db, id, "published_at IS NOT NULL"));
        progress.put("committedReceiptBatches", count(db, id, "accepted_at IS NOT NULL"));
        var last = db.queryForObject("SELECT MAX(accepted_at) FROM prepared_campaign_batch WHERE campaign_id=?",
                LocalDateTime.class, id.toString());
        progress.put("lastCommittedAcceptanceAtUtc", last == null ? null : last.toInstant(ZoneOffset.UTC).toString());
        return progress;
    }

    private RecoveryRun recover(HttpClient http, URI campaign, URI mock, JdbcTemplate db, Admin admin,
                                Path journal, UUID id) throws Exception {
        assertThat(start(http, campaign, id)).isEqualTo(202);
        await().atMost(READY_TIMEOUT).until(() -> count(db, id, "published_at IS NOT NULL") == BATCHES);
        long committedBefore = committed(admin, FIRST);
        byte[] accepted;
        Path firstFile = journal.resolve(id.toString()).resolve("0.receipt");
        Process interrupted;
        int unfinished;
        try (var lock = DriverManager.getConnection(MYSQL.getJdbcUrl(), MYSQL.getUsername(), MYSQL.getPassword())) {
            var observer = new JdbcTemplate(new DriverManagerDataSource(MYSQL.getJdbcUrl(), "root", MYSQL.getPassword()));
            long connectionId;
            try (var statement = lock.createStatement(); var row = statement.executeQuery("SELECT CONNECTION_ID()")) {
                row.next();
                connectionId = row.getLong(1);
            }
            lock.setAutoCommit(false);
            try (var statement = lock.prepareStatement("""
                    SELECT batch_no FROM prepared_campaign_batch WHERE campaign_id=? AND batch_no=0 FOR UPDATE
                    """)) {
                statement.setString(1, id.toString());
                try (var row = statement.executeQuery()) { assertThat(row.next()).isTrue(); }
            }
            interrupted = startWorker("interrupted", mock);
            await().atMost(READY_TIMEOUT).until(() -> Files.isRegularFile(firstFile) && waitingOn(observer, connectionId));
            assertThat(count(db, id, "batch_no=0 AND receipt IS NULL")).isEqualTo(1);
            assertThat(committed(admin, FIRST)).isEqualTo(committedBefore);
            unfinished = count(db, id, "receipt IS NULL");
            assertThat(unfinished).isPositive();
            accepted = Files.readAllBytes(firstFile);
            stop(interrupted, true);
            assertThat(count(db, id, "batch_no=0 AND receipt IS NULL")).isEqualTo(1);
            assertThat(committed(admin, FIRST)).isEqualTo(committedBefore);
            lock.rollback();
        }
        Instant restart = Instant.now();
        Process recovery = startWorker("recovery", mock);
        var counts = reconcile(db, admin, journal, id, 2 * BATCHES);
        assertThat(count(db, id, "batch_no=0 AND replayed=TRUE")).isEqualTo(1);
        assertThat(recovery.pid()).isNotEqualTo(interrupted.pid());
        assertThat(Files.readAllBytes(firstFile)).isEqualTo(accepted);
        assertThat(db.queryForObject("""
                SELECT receipt FROM prepared_campaign_batch WHERE campaign_id=? AND batch_no=0
                """, byte[].class, id.toString())).isEqualTo(accepted);
        return new RecoveryRun(unfinished, committedBefore, committed(admin, FIRST),
                interrupted.exitValue(), seconds(restart, Instant.now()),
                HexFormat.of().formatHex(PreparedPushBatch.hash(accepted)), counts);
    }

    private static boolean waitingOn(JdbcTemplate observer, long connectionId) {
        Integer locks = observer.queryForObject("""
                SELECT COUNT(*) FROM performance_schema.data_lock_waits w
                JOIN performance_schema.threads blocker ON blocker.THREAD_ID=w.BLOCKING_THREAD_ID
                WHERE blocker.PROCESSLIST_ID=?
                """, Integer.class, connectionId);
        return locks > 0;
    }

    private Counts reconcile(JdbcTemplate db, Admin admin, Path journal, UUID id, int messages) throws Exception {
        await().pollInterval(Duration.ofMillis(75)).atMost(READY_TIMEOUT).until(() -> {
            if (count(db, id, "published_at IS NOT NULL AND receipt IS NOT NULL") != BATCHES) return false;
            var partitions = admin.describeTopics(List.of(PreparedCampaignDelivery.TOPIC)).allTopicNames()
                    .get(5, TimeUnit.SECONDS).get(PreparedCampaignDelivery.TOPIC).partitions();
            assertThat(partitions).hasSize(PreparedCampaignDelivery.PARTITIONS);
            var endQueries = new HashMap<TopicPartition, OffsetSpec>();
            for (var partition : partitions) endQueries.put(new TopicPartition(PreparedCampaignDelivery.TOPIC,
                    partition.partition()), OffsetSpec.latest());
            var latest = admin.listOffsets(endQueries).all().get(5, TimeUnit.SECONDS);
            var offsets = admin.listConsumerGroupOffsets(PreparedCampaignDelivery.GROUP).partitionsToOffsetAndMetadata()
                    .get(5, TimeUnit.SECONDS);
            return latest.values().stream().mapToLong(offset -> offset.offset()).sum() == messages
                    && latest.entrySet().stream().allMatch(entry -> offsets.containsKey(entry.getKey())
                    && offsets.get(entry.getKey()).offset() == entry.getValue().offset());
        });
        var plan = new PreparedPushBatch.Plan(id, TARGETS, PreparedPushBatch.PAGE_SIZE);
        Path receipts = journal.resolve(id.toString());
        try (var files = Files.list(receipts)) {
            assertThat(files.filter(path -> path.getFileName().toString().endsWith(".receipt")).count()).isEqualTo(BATCHES);
        }
        var targets = new HashSet<UUID>();
        var providerIds = new HashSet<UUID>();
        var rows = db.query("""
                SELECT batch_no, request_hash, receipt FROM prepared_campaign_batch WHERE campaign_id=? ORDER BY batch_no
                """, (row, index) -> new Receipt(row.getInt(1), row.getBytes(2), row.getBytes(3)), id.toString());
        for (var row : rows) {
            byte[] file = Files.readAllBytes(receipts.resolve(row.batch() + ".receipt"));
            assertThat(PreparedPushBatch.validReceipt(plan, row.batch(), row.digest(), file)).isTrue();
            assertThat(row.payload()).isEqualTo(file);
            var bytes = ByteBuffer.wrap(file).position(PreparedPushBatch.RESPONSE_HEADER);
            while (bytes.hasRemaining()) {
                assertThat(targets.add(new UUID(bytes.getLong(), bytes.getLong()))).isTrue();
                assertThat(providerIds.add(new UUID(bytes.getLong(), bytes.getLong()))).isTrue();
            }
        }
        assertThat(targets).hasSize(TARGETS);
        assertThat(providerIds).hasSize(TARGETS);
        return new Counts(targets.size(), providerIds.size(), rows.size(), messages,
                count(db, id, "replayed=TRUE"), TARGETS - targets.size(), rows.stream()
                .mapToInt(row -> plan.count(row.batch())).sum() - targets.size());
    }

    private static int count(JdbcTemplate db, UUID id, String condition) {
        return db.queryForObject("SELECT COUNT(*) FROM prepared_campaign_batch WHERE campaign_id=? AND " + condition,
                Integer.class, id.toString());
    }

    private static int start(HttpClient http, URI campaign, UUID id) throws Exception {
        return post(http, campaign, "/campaigns/" + id + "/start", null, null).statusCode();
    }

    private static Probe probe(HttpClient http, URI realtime) throws InterruptedException {
        Instant started = Instant.now();
        long began = System.nanoTime();
        boolean accepted;
        try {
            var response = post(http, realtime, "/notifications",
                    "{\"recipientId\":\"synthetic-probe\",\"title\":\"Realtime\",\"body\":\"Synthetic\"}",
                    UUID.randomUUID().toString());
            accepted = response.statusCode() == 202;
        } catch (IOException unavailable) {
            accepted = false;
        }
        return new Probe(started, (System.nanoTime() - began) / 1e6, accepted);
    }

    private static HttpResponse<String> post(HttpClient http, URI app, String path,
                                             String data, String key) throws IOException, InterruptedException {
        var request = HttpRequest.newBuilder(app.resolve(path)).timeout(Duration.ofSeconds(5));
        if (key != null) request.header("Idempotency-Key", key);
        if (data != null) request.header("Content-Type", "application/json");
        return http.send(request.POST(data == null ? HttpRequest.BodyPublishers.noBody()
                : HttpRequest.BodyPublishers.ofString(data)).build(), HttpResponse.BodyHandlers.ofString());
    }

    private static List<String> arguments(String lane, MySQLContainer<?> database, URI mock,
                                          boolean publisher, boolean worker) {
        return List.of("--server.address=127.0.0.1", "--server.port=0", "--spring.main.banner-mode=off",
                "--logging.level.root=WARN", "--spring.datasource.url=" + database.getJdbcUrl(),
                "--spring.datasource.username=" + database.getUsername(),
                "--spring.kafka.bootstrap-servers=" + KAFKA.getBootstrapServers(),
                "--spring.kafka.consumer.properties.session.timeout.ms=6000",
                "--spring.kafka.consumer.properties.heartbeat.interval.ms=1500",
                "--app.traffic.lane=" + lane, "--app.traffic.split-enabled=true",
                "--app.rate-limit.client-enabled=true", "--app.rate-limit.rate-per-second=100",
                "--app.rate-limit.burst=100", "--app.rate-limit.port=" + REDIS.getFirstMappedPort(),
                "--app.provider.mode=HTTP", "--app.provider.http.base-url=" + mock,
                "--app.provider.http.max-connections=" + (lane.equals("CAMPAIGN") ? 8 : 2),
                "--app.provider.http.response-timeout-ms=3000", "--app.campaign.prepared.enabled=true",
                "--app.async.relay-enabled=" + publisher, "--app.async.worker-enabled=" + worker);
    }

    private static ServletWebServerApplicationContext startApp(MySQLContainer<?> database, List<String> args) {
        var options = new ArrayList<>(args);
        options.add("--spring.datasource.password=" + database.getPassword());
        return (ServletWebServerApplicationContext) new SpringApplicationBuilder(NotificationLabApplication.class)
                .run(options.toArray(String[]::new));
    }

    private Process startWorker(String name, URI mock) throws IOException {
        return child(name, NotificationLabApplication.class, MYSQL, arguments("CAMPAIGN", MYSQL, mock, false, true), null);
    }

    private URI startHttpProcess(String name, Class<?> entry, MySQLContainer<?> database, List<String> args) throws Exception {
        Path port = directory.resolve(name + ".port");
        Process process = child(name, entry, database, args, port);
        await().atMost(READY_TIMEOUT).until(() -> process.isAlive() && Files.isRegularFile(port) && Files.size(port) > 0);
        return origin(Integer.parseInt(Files.readString(port)));
    }

    private Process child(String name, Class<?> entry, MySQLContainer<?> database, List<String> args, Path port)
            throws IOException {
        String classpath = System.getProperty("notificationLab.testClasspath");
        assertThat(classpath).isNotBlank();
        var command = new ArrayList<>(List.of(Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-Xmx384m", "-XX:ActiveProcessorCount=3", "-Xlog:gc,safepoint:file=" + directory.resolve(name + "-gc.log"),
                "-cp", classpath, entry.getName()));
        command.addAll(args);
        var builder = new ProcessBuilder(command).redirectErrorStream(true)
                .redirectOutput(directory.resolve(name + ".log").toFile());
        if (database != null) builder.environment().put("SPRING_DATASOURCE_PASSWORD", database.getPassword());
        if (port != null) builder.environment().put("NOTIFICATION_LAB_WORKER_PORT", port.toString());
        Process process = builder.start();
        children.add(process);
        return process;
    }

    private static void awaitWorker(Admin admin, Process process) {
        await().ignoreException(ExecutionException.class).atMost(READY_TIMEOUT).until(() -> process.isAlive()
                && admin.describeConsumerGroups(List.of(PreparedCampaignDelivery.GROUP)).all().get(5, TimeUnit.SECONDS)
                .get(PreparedCampaignDelivery.GROUP).members().stream()
                .mapToInt(member -> member.assignment().topicPartitions().size()).sum() == PreparedCampaignDelivery.PARTITIONS);
    }

    private static long committed(Admin admin, TopicPartition partition) throws Exception {
        return admin.listConsumerGroupOffsets(PreparedCampaignDelivery.GROUP).partitionsToOffsetAndMetadata()
                .get(5, TimeUnit.SECONDS).get(partition).offset();
    }

    private static void stop(Process worker, boolean force) throws Exception {
        if (force) worker.destroyForcibly();
        else worker.destroy();
        if (!worker.waitFor(10, TimeUnit.SECONDS)) {
            worker.destroyForcibly();
            assertThat(worker.waitFor(10, TimeUnit.SECONDS)).isTrue();
        }
    }

    private static URI origin(int port) {
        return URI.create("http://127.0.0.1:" + port);
    }

    private static double seconds(Instant begin, Instant end) {
        return Duration.between(begin, end).toNanos() / 1e9;
    }

    private static double percentile95(List<Double> samples) {
        var sorted = samples.stream().sorted().toList();
        return sorted.get((int) Math.ceil(sorted.size() * 0.95) - 1);
    }

    record Preparation(UUID id, double apiSeconds) { }
    record Probe(Instant started, double elapsedMs, boolean accepted) { }
    record Receipt(int batch, byte[] digest, byte[] payload) { }
    record Counts(int uniqueMockAcceptances, int uniqueProviderReceipts, int matchedBatchReceipts,
                  int totalCommittedKafkaRecords, int replayedBatches, int lost, int duplicateAcceptances) { }
    record NormalRun(String triggeredAtUtc, double lastAcceptanceSeconds, double realtimeP95Ms, int realtimeSamples,
                     long realtimeErrors, Counts reconciliation) { }
    record RecoveryRun(int unfinishedAtKill, long affectedOffsetAtKill, long affectedOffsetAfterRecovery,
                       int killedProcessExitCode, double restartThroughVerificationSeconds, String replayedReceiptSha256,
                       Counts reconciliation) { }

    public static class MockProcess {
        public static void main(String[] args) throws IOException {
            var mock = MockServerApplication.start(args);
            Files.writeString(Path.of(System.getenv("NOTIFICATION_LAB_WORKER_PORT")),
                    Integer.toString(mock.getWebServer().getPort()));
        }
    }
}
