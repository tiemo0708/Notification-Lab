package dev.jinhyeon.notificationlab.worker;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.github.dockerjava.api.model.PortBinding;
import com.github.dockerjava.api.model.Ports;
import dev.jinhyeon.notificationlab.NotificationLabApplication;
import com.sun.net.httpserver.HttpServer;
import dev.jinhyeon.notificationlab.campaign.CampaignChunk;
import dev.jinhyeon.notificationlab.campaign.CampaignService;
import dev.jinhyeon.notificationlab.campaign.batch.CampaignBatchService;
import dev.jinhyeon.notificationlab.config.TrafficRouting;
import dev.jinhyeon.notificationlab.config.WorkerProperties;
import dev.jinhyeon.notificationlab.outbox.PipelineMetrics;
import dev.jinhyeon.notificationlab.outbox.OutboxRelay;
import dev.jinhyeon.notificationlab.ratelimit.RedisRateLimiter;
import org.springframework.core.io.ClassPathResource;
import org.flywaydb.core.Flyway;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;
import io.micrometer.core.instrument.MeterRegistry;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.sql.DriverManager;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.record.TimestampType;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.utils.Utils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInfo;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.springframework.batch.core.BatchStatus;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.web.servlet.context.ServletWebServerApplicationContext;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.ConcurrentMessageListenerContainer;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.MySQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.utility.DockerImageName;
import redis.clients.jedis.Jedis;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@Testcontainers
class TrafficIsolationIntegrationTest {
    private static final String PARTITION_LATENCY_PROBE = "campaign-partition-latency";
    private static final int REALTIME_PROBES = 200;
    private static final int WARMUP_PROBES = 15;
    private static final int CHECKPOINT_MILLIS = 3000;

    @Container
    static final MySQLContainer<?> MYSQL = new MySQLContainer<>("mysql:8.4.8")
            .withDatabaseName("notification_lab").withUsername("notification_test")
            .withPassword(UUID.randomUUID().toString()).withCommand("--default-time-zone=+00:00")
            .withUrlParam("connectionTimeZone", "UTC").withUrlParam("forceConnectionTimeZoneToSession", "true")
            .withCreateContainerCmdModifier(cmd -> cmd.getHostConfig().withPortBindings(
                    Arrays.stream(cmd.getExposedPorts()).map(port ->
                            new PortBinding(Ports.Binding.bindIpAndPort("127.0.0.1", 0), port)).toList()));
    @Container
    static final KafkaContainer KAFKA = new KafkaContainer(DockerImageName.parse("apache/kafka:4.0.2"))
            .withEnv("KAFKA_HEAP_OPTS", "-Xms256m -Xmx512m")
            .withCreateContainerCmdModifier(cmd -> cmd.getHostConfig().withPortBindings(
                    Arrays.stream(cmd.getExposedPorts()).map(port ->
                            new PortBinding(Ports.Binding.bindIpAndPort("127.0.0.1", 0), port)).toList()));
    @Container
    static final GenericContainer<?> REDIS = new GenericContainer<>("redis:7.4.11-alpine").withExposedPorts(6379)
            .withCreateContainerCmdModifier(cmd -> cmd.getHostConfig().withPortBindings(
                    Arrays.stream(cmd.getExposedPorts()).map(port ->
                            new PortBinding(Ports.Binding.bindIpAndPort("127.0.0.1", 0), port)).toList()));

    private ServletWebServerApplicationContext realtime;
    private ServletWebServerApplicationContext campaign;
    private Admin kafka;
    private HttpServer server;
    private ExecutorService serverExecutor;
    private final AtomicInteger realtimeCalls = new AtomicInteger();
    private final AtomicInteger campaignCalls = new AtomicInteger();
    private final AtomicInteger campaignStatus = new AtomicInteger(202);
    private volatile CountDownLatch campaignGate = new CountDownLatch(0);
    private final ObjectMapper mapper = new ObjectMapper();
    private final CountDownLatch firstCampaignCall = new CountDownLatch(1);
    private final java.util.Set<String> mockNotificationIds = ConcurrentHashMap.newKeySet();
    private volatile CountDownLatch firstResponseGate = new CountDownLatch(0);
    private volatile long firstResponseMillis;
    private boolean latencyProbe;
    private String url;
    private String topic;
    private String quotaKey;

    @BeforeEach
    void isolateDatabaseAndMessaging(TestInfo test) throws Exception {
        latencyProbe = test.getTags().contains(PARTITION_LATENCY_PROBE);
        String suffix = UUID.randomUUID().toString().replace("-", "");
        String database = "traffic_" + suffix;
        try (var connection = DriverManager.getConnection(MYSQL.getJdbcUrl(), "root", MYSQL.getPassword());
             var statement = connection.createStatement()) { statement.execute("CREATE DATABASE " + database); }
        url = MYSQL.getJdbcUrl().replace("/notification_lab", "/" + database);
        topic = "traffic-" + suffix; quotaKey = "test:traffic:" + suffix;
        kafka = Admin.create(Map.of("bootstrap.servers", KAFKA.getBootstrapServers()));
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 8);
        serverExecutor = Executors.newFixedThreadPool(latencyProbe ? 8 : 3);
        server.setExecutor(serverExecutor);
        server.createContext("/pushes", exchange -> {
            try (exchange) {
                var request = mapper.readTree(exchange.getRequestBody());
                String title = request.path("title").asText();
                boolean bulk = "CAMPAIGN".equals(title);
                if (bulk) campaignCalls.incrementAndGet(); else realtimeCalls.incrementAndGet();
                try {
                    if (bulk && !campaignGate.await(4, TimeUnit.SECONDS)) throw new java.io.IOException("Test gate timeout");
                    if (latencyProbe && bulk && "synthetic-v1-1".equals(request.path("recipientId").asText())) {
                        long started = System.nanoTime();
                        firstCampaignCall.countDown();
                        if (!firstResponseGate.await(4500, TimeUnit.MILLISECONDS)) throw new java.io.IOException("Probe gate timeout");
                        firstResponseMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started);
                    }
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt(); throw new java.io.IOException("Test interrupted");
                }
                if (latencyProbe) {
                    mockNotificationIds.add(request.path("notificationId").asText());
                    exchange.getResponseHeaders().set("Connection", "close");
                }
                byte[] response = ("{\"providerMessageId\":\"http-mock-" + UUID.randomUUID() + "\"}").getBytes(StandardCharsets.UTF_8);
                exchange.getResponseHeaders().set("Content-Type", "application/json");
                exchange.sendResponseHeaders(bulk ? campaignStatus.get() : 202, response.length);
                exchange.getResponseBody().write(response);
            }
        });
        server.start();
        try (Jedis redis = redis()) {
            redis.eval(new ClassPathResource("redis/initialize-split-quota.lua").getContentAsString(StandardCharsets.UTF_8),
                    List.of(quotaKey), latencyProbe ? List.of("1000", "1000", "400", "400") : List.of("10", "10", "2", "2"));
        }
    }

    @Tag(PARTITION_LATENCY_PROBE)
    @ParameterizedTest(name = "trial {0}, delayed={1}")
    @CsvSource({"1,false", "2,true", "3,true", "4,false"})
    void groupedCampaignPartitionLatency(int trial, boolean delayed) throws Exception {
        firstResponseGate = new CountDownLatch(delayed ? 1 : 0);
        realtime = application("REALTIME", "--app.worker.consumers=3", "--app.worker.max-active=3");
        campaign = applicationWithRole("--spring.profiles.active=campaign-flexible", "--app.campaign.batch.enabled=true");
        assertThat(container(realtime).getContainers()).hasSize(3);
        assertThat(container(campaign).getContainers()).hasSize(2);
        String campaignTopic = campaign.getBean(TrafficRouting.class).topic();
        var blocked = new TopicPartition(campaignTopic, 0);
        var independent = new TopicPartition(campaignTopic, 2);
        await().atMost(Duration.ofSeconds(20)).untilAsserted(() -> {
            assertThat(assigned(realtime)).isEqualTo(6);
            assertThat(assigned(campaign)).isEqualTo(6);
            var assignments = container(campaign).getContainers().stream().map(child -> child.getAssignedPartitions())
                    .filter(partitions -> partitions != null).toList();
            assertThat(assignments).anyMatch(partitions -> partitions.contains(blocked) && !partitions.contains(independent));
            assertThat(assignments).anyMatch(partitions -> partitions.contains(independent) && !partitions.contains(blocked));
        });

        var durability = jdbc().queryForMap("""
                SELECT CAST(@@GLOBAL.log_bin AS UNSIGNED) AS logBin, @@GLOBAL.sync_binlog AS syncBinlog,
                    @@GLOBAL.innodb_flush_log_at_trx_commit AS innodbFlushLogAtTrxCommit
                """);
        assertThat(durability.values()).allMatch(value -> ((Number) value).longValue() == 1);
        var report = new LinkedHashMap<String, Object>();
        report.put("trial", trial);
        report.put("delayed", delayed);
        report.put("mysqlDurability", durability);
        report.put("settings", Map.of("campaignWorkers", 2, "realtimeWorkers", 3, "campaignChunkSize", 100,
                "realtimeSamples", REALTIME_PROBES, "warmupSamples", WARMUP_PROBES, "realtimePacingMillis", 10,
                "redisConnectionsPerLane", 3, "providerConnectionsPerLane", 3));
        UUID campaignId = preparePartitionedCampaign();
        try (var http = HttpClient.newHttpClient(); var executor = Executors.newSingleThreadExecutor()) {
            sendRealtimeProbes(http, WARMUP_PROBES, "WARMUP", 0);
            await().atMost(Duration.ofSeconds(15)).until(() -> offsets(realtime) == WARMUP_PROBES);
            assertThat(campaign.getBean(CampaignBatchService.class).execute(campaignId).getStatus()).isEqualTo(BatchStatus.COMPLETED);
            assertThat(firstCampaignCall.await(10, TimeUnit.SECONDS)).isTrue();

            long probesStart = System.nanoTime();
            var probes = executor.submit(() -> {
                var samples = sendRealtimeProbes(http, REALTIME_PROBES, "PROBE", 10);
                return new RealtimeProbeSamples(samples, (System.nanoTime() - probesStart) / 1_000_000.0);
            });
            try {
                Thread.sleep(CHECKPOINT_MILLIS);
                var checkpoint = campaignProgress(blocked, independent);
                report.put("checkpoint", checkpoint);
                report.put("realtimeCompletedAtCheckpoint", jdbc().queryForObject("""
                        SELECT COUNT(*) FROM notification WHERE traffic_class='REALTIME' AND title='PROBE'
                            AND status='PROVIDER_ACCEPTED'
                        """, Integer.class));
                if (delayed) {
                    assertThat(checkpoint).containsEntry("blockedEnd", 2L).containsEntry("blockedOffset", 0L)
                            .containsEntry("independentOffset", 1L)
                            .containsEntry("followerAttempts", 0L).containsEntry("activeCampaignWorkers", 1);
                }
            } finally { firstResponseGate.countDown(); }
            var probeSamples = probes.get(20, TimeUnit.SECONDS);
            report.put("realtimeIntakeMs", probeSamples.intakeMs());
            report.put("realtimeIntakeP99Ms", percentile99(probeSamples.intakeMs()));
            report.put("realtimeSubmissionSpanMs", probeSamples.spanMs());
        }
        int realtimeTotal = WARMUP_PROBES + REALTIME_PROBES;
        try {
            await().atMost(Duration.ofSeconds(30)).until(() -> offsets(campaign) == 3 && offsets(realtime) == realtimeTotal);
        } catch (org.awaitility.core.ConditionTimeoutException timeout) {
            System.out.println("PARTITION_PROBE_INCOMPLETE checkpoint=" + report.get("checkpoint") + " campaignOffset=" + offsets(campaign)
                    + " realtimeOffset=" + offsets(realtime) + " campaignCalls=" + campaignCalls.get() + " realtimeCalls=" + realtimeCalls.get()
                    + " databaseStates=" + jdbc().queryForList("SELECT traffic_class,status,COUNT(*) AS count FROM notification GROUP BY traffic_class,status")
                    + " campaignQuota=" + campaign.getBean(RedisRateLimiter.class).diagnostics()
                    + " realtimeQuota=" + realtime.getBean(RedisRateLimiter.class).diagnostics());
            throw timeout;
        }
        var finalCampaign = campaignProgress(blocked, independent);
        assertThat(finalCampaign).containsEntry("blockedEnd", 2L).containsEntry("blockedOffset", 2L)
                .containsEntry("independentOffset", 1L).containsEntry("followerAttempts", 100L);
        report.put("finalCampaign", finalCampaign);
        report.put("finalRealtimeOffsetSum", offsets(realtime));
        assertThat(campaignCalls.get()).isEqualTo(300);
        assertThat(realtimeCalls.get()).isEqualTo(realtimeTotal);
        assertThat(mockNotificationIds).hasSize(300 + realtimeTotal);
        assertThat(jdbc().queryForObject("SELECT COUNT(*) FROM delivery_attempt WHERE attempt_no=1 AND outcome='PROVIDER_ACCEPTED'", Integer.class))
                .isEqualTo(300 + realtimeTotal);
        assertThat(jdbc().queryForObject("SELECT COUNT(*) FROM delivery_attempt", Integer.class)).isEqualTo(300 + realtimeTotal);
        assertThat(jdbc().queryForObject("SELECT COUNT(*) FROM notification WHERE status='PROVIDER_ACCEPTED'", Integer.class))
                .isEqualTo(300 + realtimeTotal);

        var realtimeLatencies = jdbc().queryForList("""
                SELECT TIMESTAMPDIFF(MICROSECOND, created_at, completed_at) / 1000.0
                FROM notification WHERE traffic_class='REALTIME' AND title='PROBE' ORDER BY completed_at
                """, Double.class);
        assertThat(realtimeLatencies).hasSize(REALTIME_PROBES);
        report.put("realtimeDeliveryMs", realtimeLatencies);
        report.put("realtimeDeliveryP99Ms", percentile99(realtimeLatencies));
        report.put("campaignChunks", campaignChunkWaits(campaignId, blocked, independent));
        report.put("firstMockResponseHoldMs", firstResponseMillis);
        report.put("accepted", Map.of("campaign", 300, "realtime", realtimeTotal, "duplicateMockCalls", 0));
        Path root = Files.createDirectories(Path.of("build/reports/campaign-partition-latency"));
        Path result = Files.createTempDirectory(root, "trial-" + trial + "-").resolve("result.json");
        mapper.writerWithDefaultPrettyPrinter().writeValue(result.toFile(), report);
        System.out.println("CAMPAIGN_PARTITION_LATENCY " + result);
    }

    private UUID preparePartitionedCampaign() {
        // Keep the real Relay and producer. Choose a synthetic campaign key layout before it has any work.
        UUID id = IntStream.rangeClosed(1, 512).mapToObj(seed -> new UUID(0, seed))
                .filter(candidate -> chunkPartition(candidate, 1) == 0 && chunkPartition(candidate, 101) == 0
                        && chunkPartition(candidate, 201) == 2).findFirst().orElseThrow();
        jdbc().update("""
                INSERT INTO campaign (campaign_id, idempotency_key, name, title, body, audience, target_count, status, created_at)
                VALUES (?, ?, 'partition latency probe', 'CAMPAIGN', 'synthetic', 'SYNTHETIC_V1', 300, 'DRAFT', UTC_TIMESTAMP(6))
                """, id.toString(), UUID.randomUUID().toString().getBytes(StandardCharsets.UTF_8));
        campaign.getBean(CampaignService.class).start(id);
        return id;
    }

    private int chunkPartition(UUID id, long firstOrdinal) {
        var key = new CampaignChunk(id, firstOrdinal, 100).eventId().toString().getBytes(StandardCharsets.UTF_8);
        return Utils.toPositive(Utils.murmur2(key)) % 3;
    }

    private Map<String, Object> campaignProgress(TopicPartition blocked, TopicPartition independent) throws Exception {
        String group = campaign.getBean(TrafficRouting.class).group();
        var offsets = kafka.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata().get(2, TimeUnit.SECONDS);
        long blockedEnd = kafka.listOffsets(Map.of(blocked, OffsetSpec.latest())).all().get(2, TimeUnit.SECONDS)
                .get(blocked).offset();
        long followerAttempts = jdbc().queryForObject("""
                SELECT COUNT(*) FROM delivery_attempt d JOIN campaign_target t ON t.task_id=d.task_id
                WHERE t.target_ordinal BETWEEN 101 AND 200
                """, Long.class);
        return Map.of("blockedEnd", blockedEnd, "blockedOffset", offsets.containsKey(blocked) ? offsets.get(blocked).offset() : 0L,
                "independentOffset", offsets.containsKey(independent) ? offsets.get(independent).offset() : 0L,
                "followerAttempts", followerAttempts, "activeCampaignWorkers", campaign.getBean(WorkerAdmission.class).active());
    }

    private Map<Long, Map<String, Object>> campaignChunkWaits(UUID id, TopicPartition blocked, TopicPartition independent) throws Exception {
        var result = new LinkedHashMap<Long, Map<String, Object>>();
        try (var reader = new KafkaConsumer<>(Map.of("bootstrap.servers", KAFKA.getBootstrapServers(),
                "enable.auto.commit", false), new StringDeserializer(), new StringDeserializer())) {
            var partitions = List.of(blocked, independent);
            reader.assign(partitions);
            reader.seekToBeginning(partitions);
            long end = System.nanoTime() + Duration.ofSeconds(5).toNanos();
            while (result.size() < 3 && System.nanoTime() < end) {
                for (var record : reader.poll(Duration.ofMillis(300))) {
                    assertThat(record.timestampType()).isEqualTo(TimestampType.CREATE_TIME);
                    long ordinal = mapper.readTree(record.value()).path("firstOrdinal").asLong();
                    var firstAttempt = jdbc().queryForObject("""
                            SELECT d.started_at FROM campaign_target t JOIN delivery_attempt d ON d.task_id=t.task_id
                            WHERE t.campaign_id=? AND t.target_ordinal=? AND d.attempt_no=1
                            """, LocalDateTime.class, id.toString(), ordinal);
                    double waitMs = Duration.between(Instant.ofEpochMilli(record.timestamp()), firstAttempt.toInstant(ZoneOffset.UTC))
                            .toNanos() / 1_000_000.0;
                    assertThat(waitMs).isNotNegative();
                    result.put(ordinal, Map.of("partition", record.partition(), "offset", record.offset(), "firstAttemptWaitMs", waitMs));
                }
            }
        }
        assertThat(result).containsOnlyKeys(1L, 101L, 201L);
        assertThat(result.get(1L)).containsEntry("partition", 0).containsEntry("offset", 0L);
        assertThat(result.get(101L)).containsEntry("partition", 0).containsEntry("offset", 1L);
        assertThat(result.get(201L)).containsEntry("partition", 2).containsEntry("offset", 0L);
        return result;
    }

    private List<Double> sendRealtimeProbes(HttpClient http, int count, String title, int pauseMillis) throws Exception {
        var latencies = new ArrayList<Double>(count);
        for (int i = 0; i < count; i++) {
            long start = System.nanoTime();
            assertThat(post(http, realtime, "/notifications", payload(title), null).statusCode()).isEqualTo(202);
            latencies.add((System.nanoTime() - start) / 1_000_000.0);
            Thread.sleep(pauseMillis);
        }
        return latencies;
    }

    private record RealtimeProbeSamples(List<Double> intakeMs, double spanMs) { }

    private double percentile99(List<Double> samples) {
        var ordered = samples.stream().sorted().toList();
        return ordered.get((int) Math.ceil(ordered.size() * .99) - 1);
    }

    @Test
    void flexibleCampaignUsesTwoWorkersAlongsideThreeRealtimeWorkers() throws Exception {
        realtime = application("REALTIME", "--app.worker.consumers=3", "--app.worker.max-active=3");
        campaign = applicationWithRole("--spring.profiles.active=campaign-flexible");
        await().atMost(Duration.ofSeconds(20)).until(() -> assigned(realtime) == 6 && assigned(campaign) == 6);

        assertThat(container(realtime).getContainers()).hasSize(3);
        assertThat(container(campaign).getContainers()).hasSize(2);
        assertThat(realtime.getBean(WorkerProperties.class).maxActive()).isEqualTo(3);
        assertThat(campaign.getBean(WorkerProperties.class).maxActive()).isEqualTo(2);
        assertThat(campaign.getBeansOfType(CampaignCompletionBatch.Factory.class)).hasSize(1);
        assertThat(realtime.getBeansOfType(CampaignCompletionBatch.Factory.class)).isEmpty();
        assertThat(realtime.getBean(TrafficRouting.class).group()).isEqualTo(topic);
        assertThat(campaign.getBean(TrafficRouting.class).group()).isEqualTo(topic + ".campaign");

        var bulk = create(campaign, "CAMPAIGN", null);
        var urgent = create(realtime, "REALTIME", null);
        await().atMost(Duration.ofSeconds(15)).until(() -> offsets(campaign) == 1 && offsets(realtime) == 1);
        assertThat(status(bulk)).isEqualTo("PROVIDER_ACCEPTED");
        assertThat(status(urgent)).isEqualTo("PROVIDER_ACCEPTED");
        assertThat(campaignCalls.get()).isEqualTo(1);
        assertThat(realtimeCalls.get()).isEqualTo(1);
        assertThat(campaign.getBean(MeterRegistry.class).get("notification.worker.campaign.completion.commits").counters())
                .hasSize(5).allMatch(counter -> counter.count() == 0);
    }

    @Test
    void campaignOccupiesItsOnlyHttpAndWorkerSlotWhileRealtimeCompletes() throws Exception {
        startBoth();
        campaignGate = new CountDownLatch(1);
        var bulk = create(campaign, "CAMPAIGN", null);
        await().atMost(Duration.ofSeconds(10)).until(() -> campaignCalls.get() == 1);
        var next = create(campaign, "CAMPAIGN", null);
        var urgent = create(realtime, "REALTIME", null);
        try {
            await().atMost(Duration.ofSeconds(3)).until(() -> status(urgent).equals("PROVIDER_ACCEPTED") && offsets(realtime) == 1);
            assertThat(campaign.getBean(WorkerAdmission.class).active()).isEqualTo(1);
            assertThat(realtime.getBean(WorkerAdmission.class).active()).isZero();
            assertThat(status(bulk)).isEqualTo("PROCESSING");
            assertThat(attempts(next)).isZero();
            assertThat(offsets(campaign)).isZero();
            assertThat(realtimeCalls.get()).isEqualTo(1);
            assertThat(campaignCalls.get()).isEqualTo(1);
        } finally { campaignGate.countDown(); }
        await().atMost(Duration.ofSeconds(10)).until(() -> offsets(campaign) == 2);
        assertThat(status(bulk)).isEqualTo("PROVIDER_ACCEPTED");
        assertThat(status(next)).isEqualTo("PROVIDER_ACCEPTED");
        assertThat(attempts(bulk)).isEqualTo(1); assertThat(attempts(next)).isEqualTo(1);
        assertThat(allowed(campaign)).isEqualTo(2);
        assertThat(allowed(realtime)).isEqualTo(1);
        System.out.println("TRAFFIC_RESOURCES campaignActive=1 campaignOffsetsWhileBlocked=0 realtimeCompleted=1 finalCampaignOffsets=2");
    }

    @Test
    void campaignQuotaPauseAndContextRestartDoNotPauseRealtimeOrSpendItsReservation() throws Exception {
        startBoth();
        try (Jedis redis = redis()) {
            var t = redis.time(); long now = Long.parseLong(t.get(0)) * 1000 + Long.parseLong(t.get(1)) / 1000;
            redis.hset(quotaKey, Map.of("realtime_credit", "8000", "campaign_credit", "0", "last_ms", Long.toString(now + 15000)));
        }
        var bulk = create(campaign, "CAMPAIGN", null);
        await().atMost(Duration.ofSeconds(10)).until(() -> container(campaign).isContainerPaused());
        var urgent = create(realtime, "REALTIME", null);
        await().atMost(Duration.ofSeconds(5)).until(() -> offsets(realtime) == 1);
        assertThat(status(urgent)).isEqualTo("PROVIDER_ACCEPTED");
        assertThat(attempts(bulk)).isZero();
        assertThat(jdbc().queryForObject("SELECT worker_token FROM notification WHERE notification_id = ?", String.class, bulk.id())).isNull();
        assertThat(offsets(campaign)).isZero();
        assertThat(campaignCalls.get()).isZero();
        assertThat(campaign.getBean(WorkerAdmission.class).active()).isZero();
        assertThat(realtime.getBean(WorkerPauseErrorHandler.class).pendingCount()).isZero();
        campaign.getBean(OutboxRelay.class).stopClaiming();
        var unpublished = create(campaign, "CAMPAIGN", null);
        await().during(Duration.ofMillis(300)).atMost(Duration.ofSeconds(2)).untilAsserted(() ->
                assertThat(jdbc().queryForObject("SELECT status FROM outbox_event WHERE notification_id = ?", String.class, unpublished.id()))
                        .isEqualTo("PENDING"));
        // Metrics are role-scoped even though both applications use the same database.
        realtime.getBean(PipelineMetrics.class).refresh(); campaign.getBean(PipelineMetrics.class).refresh();
        assertThat(realtime.getBean(MeterRegistry.class).get("outbox.unpublished").gauge().value()).isZero();
        assertThat(campaign.getBean(MeterRegistry.class).get("outbox.unpublished").gauge().value()).isEqualTo(1);
        assertThat(realtime.getBean(MeterRegistry.class).get("notification.consumer.lag").gauge().value()).isZero();
        assertThat(campaign.getBean(MeterRegistry.class).get("notification.consumer.lag").gauge().value()).isEqualTo(1);
        var old = campaign.getBean(WorkerPauseErrorHandler.class);
        campaign.close(); campaign = null;
        assertThat(old.pendingCount()).isZero();
        var another = create(realtime, "REALTIME", null);
        await().atMost(Duration.ofSeconds(5)).until(() -> offsets(realtime) == 2);
        assertThat(status(another)).isEqualTo("PROVIDER_ACCEPTED");
        assertThat(jdbc().queryForObject("SELECT status FROM outbox_event WHERE notification_id = ?", String.class, unpublished.id()))
                .isEqualTo("PENDING");
        try (Jedis redis = redis()) {
            assertThat(redis.hget(quotaKey, "realtime_credit")).isEqualTo("6000");
            assertThat(redis.hget(quotaKey, "campaign_credit")).isEqualTo("0");
            redis.hset(quotaKey, "last_ms", "0"); // Test-only release of frozen refill, never a production recovery procedure.
        }
        campaign = application("CAMPAIGN");
        await().atMost(Duration.ofSeconds(20)).until(() -> offsets(campaign) == 2);
        assertThat(status(bulk)).isEqualTo("PROVIDER_ACCEPTED");
        assertThat(attempts(bulk)).isEqualTo(1);
        assertThat(status(unpublished)).isEqualTo("PROVIDER_ACCEPTED");
        assertThat(attempts(unpublished)).isEqualTo(1);
        assertThat(campaignCalls.get()).isEqualTo(2);
        System.out.println("TRAFFIC_PAUSE campaignAttemptsBeforeRestart=0 realtimeCompleted=2 campaignRecovered=2 scopedUnpublished=1");
    }

    @Test
    void retriesDlqRedriveAndIdempotencyPreserveCampaignRole() throws Exception {
        startBoth(); campaignStatus.set(500);
        String key = "cross-role-" + UUID.randomUUID();
        var bulk = create(campaign, "CAMPAIGN", key);
        await().atMost(Duration.ofSeconds(15)).until(() -> jdbc().queryForObject(
                "SELECT COUNT(*) FROM outbox_event WHERE notification_id = ? AND event_type = 'NOTIFICATION_DEAD_LETTER' AND status = 'PUBLISHED'",
                Integer.class, bulk.id()) == 1);
        assertThat(attempts(bulk)).isEqualTo(2);
        assertThat(offsets(campaign)).isEqualTo(2);
        assertThat(campaignCalls.get()).isEqualTo(2);
        assertThat(allowed(campaign)).isEqualTo(2);
        assertThat(allowed(realtime)).isZero();
        assertThat(jdbc().queryForList("SELECT DISTINCT traffic_class FROM outbox_event WHERE notification_id = ?", String.class, bulk.id()))
                .containsExactly("CAMPAIGN");
        assertThat(post(campaign, "/notifications", payload("CAMPAIGN"), key).statusCode()).isEqualTo(200);
        assertThat(post(realtime, "/notifications", payload("CAMPAIGN"), key).statusCode()).isEqualTo(409);
        String dlq = jdbc().queryForObject("SELECT event_id FROM outbox_event WHERE notification_id = ? AND event_type = 'NOTIFICATION_DEAD_LETTER'", String.class, bulk.id());
        String redrive = "{\"reason\":\"PROVIDER_RECOVERED\",\"acknowledgePossibleDuplicate\":true}";
        assertThat(post(realtime, "/dead-letters/" + dlq + "/redrive", redrive, null).statusCode()).isEqualTo(409);
        campaignStatus.set(202);
        assertThat(post(campaign, "/dead-letters/" + dlq + "/redrive", redrive, null).statusCode()).isEqualTo(202);
        String target = jdbc().queryForObject("SELECT target_notification_id FROM dead_letter_redrive WHERE source_event_id = ?", String.class, dlq);
        await().atMost(Duration.ofSeconds(10)).until(() -> offsets(campaign) == 3);
        assertThat(jdbc().queryForObject("SELECT traffic_class FROM notification WHERE notification_id = ?", String.class, target)).isEqualTo("CAMPAIGN");
        assertThat(jdbc().queryForObject("SELECT status FROM notification WHERE notification_id = ?", String.class, target)).isEqualTo("PROVIDER_ACCEPTED");
        assertThat(campaignCalls.get()).isEqualTo(3);
        assertThat(realtimeCalls.get()).isZero();
        assertThat(allowed(campaign)).isEqualTo(3);
        System.out.println("TRAFFIC_RETRY campaignAttempts=2 redrive=1 realtimeQuota=0 crossRoleIdempotency=409 crossRoleRedrive=409");
    }

    @Test
    void wrongTopicCannotPromoteCampaignWorkOrAdvanceRealtimeOffset() throws Exception {
        startBoth(); container(campaign).stop();
        var bulk = create(campaign, "CAMPAIGN", null);
        @SuppressWarnings("unchecked") var template = (KafkaTemplate<String, String>) realtime.getBean(KafkaTemplate.class);
        template.send(topic, 0, bulk.id(), bulk.payload()).get(5, TimeUnit.SECONDS);
        await().atMost(Duration.ofSeconds(15)).until(() -> !container(realtime).isRunning());
        assertThat(attempts(bulk)).isZero();
        assertThat(status(bulk)).isEqualTo("QUEUED");
        assertThat(realtimeCalls.get() + campaignCalls.get()).isZero();
        assertThat(allowed(realtime)).isZero();
        assertThat(offsets(realtime)).isZero();
        assertThatThrownBy(() -> jdbc().update("UPDATE outbox_event SET traffic_class = 'REALTIME' WHERE notification_id = ?", bulk.id()))
                .isInstanceOf(org.springframework.dao.DataIntegrityViolationException.class);
    }

    @Test
    void migrationKeepsExistingVersionSixRowsInRealtime() {
        var flyway = Flyway.configure().dataSource(url, "root", MYSQL.getPassword()).target("6").load();
        flyway.migrate();
        var db = new JdbcTemplate(new DriverManagerDataSource(url, "root", MYSQL.getPassword()));
        String id = UUID.randomUUID().toString();
        db.update("INSERT INTO notification(notification_id,recipient_id,title,body,status,created_at) VALUES(?,'synthetic','legacy','test','QUEUED',UTC_TIMESTAMP(6))", id);
        db.update("INSERT INTO outbox_event(event_id,notification_id,event_type,payload,created_at,available_at) VALUES(?,?,'NOTIFICATION_REQUESTED','{}',UTC_TIMESTAMP(6),UTC_TIMESTAMP(6))", UUID.randomUUID().toString(), id);
        Flyway.configure().dataSource(url, "root", MYSQL.getPassword()).load().migrate();
        assertThat(db.queryForObject("SELECT traffic_class FROM notification WHERE notification_id = ?", String.class, id)).isEqualTo("REALTIME");
        assertThat(db.queryForObject("SELECT traffic_class FROM outbox_event WHERE notification_id = ?", String.class, id)).isEqualTo("REALTIME");
    }

    private void startBoth() {
        realtime = application("REALTIME"); campaign = application("CAMPAIGN");
        await().atMost(Duration.ofSeconds(20)).until(() -> assigned(realtime) == 6 && assigned(campaign) == 6);
    }

    private ServletWebServerApplicationContext application(String lane, String... options) {
        var arguments = new ArrayList<>(List.of("--app.traffic.split-enabled=true", "--app.traffic.lane=" + lane,
                "--app.rate-limit.client-enabled=true"));
        arguments.addAll(List.of(options));
        return applicationWithRole(arguments.toArray(String[]::new));
    }

    private ServletWebServerApplicationContext applicationWithRole(String... options) {
        var arguments = new ArrayList<>(List.of(
                "--server.port=0", "--app.provider.mode=HTTP",
                "--app.provider.http.base-url=http://127.0.0.1:" + server.getAddress().getPort(),
                "--app.provider.http.max-connections=" + (latencyProbe ? 3 : 1),
                "--app.provider.http.response-timeout-ms=5000", "--app.provider.http.deadline-ms=10000",
                "--spring.datasource.url=" + url, "--spring.datasource.username=root", "--spring.datasource.password=" + MYSQL.getPassword(),
                "--spring.kafka.bootstrap-servers=" + KAFKA.getBootstrapServers(), "--app.async.topic=" + topic, "--app.async.group=" + topic,
                "--app.rate-limit.pause-enabled=true",
                "--app.rate-limit.port=" + REDIS.getMappedPort(6379), "--app.rate-limit.key=" + quotaKey,
                "--app.rate-limit.rate-per-second=" + (latencyProbe ? 1000 : 10),
                "--app.rate-limit.burst=" + (latencyProbe ? 1000 : 10), "--app.rate-limit.timeout-ms=250",
                "--app.delivery.max-attempts=2", "--app.delivery.retry-base-delay-ms=100", "--app.delivery.retry-max-delay-ms=100",
                "--logging.level.root=WARN", "--spring.main.banner-mode=off"));
        if (latencyProbe) arguments.addAll(List.of("--app.traffic.campaign-rate=400", "--app.traffic.campaign-burst=400",
                "--app.rate-limit.max-connections=3"));
        arguments.addAll(List.of(options));
        return (ServletWebServerApplicationContext) new SpringApplicationBuilder(NotificationLabApplication.class)
                .run(arguments.toArray(String[]::new));
    }

    @AfterEach
    void close() {
        campaignGate.countDown();
        firstResponseGate.countDown();
        if (campaign != null) campaign.close();
        if (realtime != null) realtime.close();
        if (server != null) server.stop(0);
        if (serverExecutor != null) serverExecutor.shutdownNow();
        if (kafka != null) kafka.close(Duration.ofSeconds(2));
    }

    private record Event(String id, String payload) { }
    private Event create(ServletWebServerApplicationContext app, String lane, String key) throws Exception {
        var response = post(app, "/notifications", payload(lane), key);
        assertThat(response.statusCode()).isEqualTo(202);
        String id = new ObjectMapper().readTree(response.body()).path("notificationId").asText();
        return new Event(id, jdbc().queryForObject("SELECT payload FROM outbox_event WHERE notification_id = ? AND event_type = 'NOTIFICATION_REQUESTED'", String.class, id));
    }
    private String payload(String lane) { return "{\"recipientId\":\"synthetic\",\"title\":\"" + lane + "\",\"body\":\"test\"}"; }
    private HttpResponse<String> post(ServletWebServerApplicationContext app, String path, String body, String key) throws Exception {
        try (var http = HttpClient.newHttpClient()) {
            return post(http, app, path, body, key);
        }
    }
    private HttpResponse<String> post(HttpClient http, ServletWebServerApplicationContext app, String path, String body,
                                      String key) throws Exception {
        var request = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + app.getWebServer().getPort() + path))
                .timeout(Duration.ofSeconds(5)).header("Content-Type", "application/json");
        if (key != null) request.header("Idempotency-Key", key);
        return http.send(request.POST(HttpRequest.BodyPublishers.ofString(body)).build(), HttpResponse.BodyHandlers.ofString());
    }
    private Jedis redis() { return new Jedis("127.0.0.1", REDIS.getMappedPort(6379), 3000); }
    private long offsets(ServletWebServerApplicationContext app) throws Exception {
        var routes = app.getBean(TrafficRouting.class);
        return kafka.listConsumerGroupOffsets(routes.group()).partitionsToOffsetAndMetadata().get(5, TimeUnit.SECONDS)
                .entrySet().stream().filter(e -> e.getKey().topic().equals(routes.topic()) || e.getKey().topic().equals(routes.retryTopic()))
                .mapToLong(e -> e.getValue().offset()).sum();
    }
    private int assigned(ServletWebServerApplicationContext app) {
        var parts = container(app).getAssignedPartitions(); return parts == null ? 0 : parts.size();
    }
    private ConcurrentMessageListenerContainer<?, ?> container(ServletWebServerApplicationContext app) {
        return (ConcurrentMessageListenerContainer<?, ?>) app.getBean(KafkaListenerEndpointRegistry.class).getListenerContainer("notification-worker");
    }
    private double allowed(ServletWebServerApplicationContext app) { return app.getBean(MeterRegistry.class).get("notification.rate.limit.decisions").tag("outcome", "allowed").counter().count(); }
    private JdbcTemplate jdbc() { return realtime.getBean(JdbcTemplate.class); }
    private String status(Event e) { return jdbc().queryForObject("SELECT status FROM notification WHERE notification_id = ?", String.class, e.id()); }
    private int attempts(Event e) { return jdbc().queryForObject("SELECT attempt_count FROM delivery_task WHERE notification_id = ?", Integer.class, e.id()); }
}
