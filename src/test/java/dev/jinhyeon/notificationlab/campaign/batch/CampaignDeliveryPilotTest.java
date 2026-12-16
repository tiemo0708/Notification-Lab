package dev.jinhyeon.notificationlab.campaign.batch;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.github.dockerjava.api.command.CreateContainerCmd;
import com.github.dockerjava.api.model.PortBinding;
import com.github.dockerjava.api.model.Ports;
import dev.jinhyeon.notificationlab.NotificationLabApplication;
import dev.jinhyeon.notificationlab.campaign.CampaignChunk;
import dev.jinhyeon.notificationlab.campaign.CampaignRequest;
import dev.jinhyeon.notificationlab.campaign.CampaignService;
import dev.jinhyeon.notificationlab.config.TrafficRouting;
import dev.jinhyeon.notificationmock.MockPushEndpoint;
import dev.jinhyeon.notificationmock.MockServerApplication;
import dev.jinhyeon.notificationlabtest.OffsetCommitPolicy;
import io.micrometer.core.instrument.MeterRegistry;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TimeZone;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.utils.AppInfoParser;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.batch.core.BatchStatus;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.web.servlet.FilterRegistrationBean;
import org.springframework.boot.web.servlet.context.ServletWebServerApplicationContext;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.core.io.ClassPathResource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.ConcurrentMessageListenerContainer;
import org.springframework.web.filter.OncePerRequestFilter;
import org.springframework.web.util.ContentCachingRequestWrapper;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.MySQLContainer;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.utility.DockerImageName;
import redis.clients.jedis.Jedis;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/** Shared bounded harness for the pilot and the explicit 100k/1m delivery experiments. */
@Tag("campaign-delivery-pilot")
class CampaignDeliveryPilotTest {
    private static final String PARTITION_TOPIC = "partition-pilot.requested";
    private static final String PARTITION_RETRY = "partition-pilot.retry";
    private static final String PARTITION_DLQ = "partition-pilot.dlq";
    private static final int REALTIME_RATE = 800;
    private static final int TOTAL_BURST = 100;
    private static final int CAMPAIGN_BURST = 20;
    private boolean partitionComparison;
    private boolean groupedPartitionComparison;
    private boolean compressionComparison;
    private boolean windowComparison;
    private int campaignWindow = 1;
    private String campaignCompression = "none";
    private int campaignPartitions = 3;
    private int campaignRate = 200;
    private static final int BASELINE_PROBES = 50;
    private static final int QUERY_PAGE = 1000;
    private final ObjectMapper mapper = new ObjectMapper();
    private final List<Probe> probes = new ArrayList<>();
    private final Map<String, Object> report = new LinkedHashMap<>();
    private final String quotaKey = "test:delivery-pilot:" + UUID.randomUUID();
    private String mockUrl;
    private int maxProbes;
    private int relayInstances;
    private int campaignConsumers = 3;
    private boolean groupedOutbox;
    private boolean groupingDbObservation;
    private boolean commitOnlyTrace;
    private boolean campaignWorkerDbTiming;
    private final Integer completionBatchSize = Integer.getInteger("campaign.delivery.completionBatchSize");
    private ApiRequestTiming apiRequestTiming;
    private ApiDbObservation apiDbObservation;
    private ApiFailurePilotSupport failureSupport;
    private final Map<String, DeliveryTiming> timings = new LinkedHashMap<>();

    @Test
    void reconcilesHttpDeliveryAndComparesRealtimeLatencyDuringCampaignDrain() throws Exception {
        boolean load = Boolean.getBoolean("campaign.delivery.load");
        boolean scaling = Boolean.getBoolean("campaign.delivery.scaling");
        boolean fineTiming = Boolean.getBoolean("campaign.delivery.fineTiming");
        campaignWorkerDbTiming = Boolean.getBoolean("campaign.delivery.campaignWorkerDbTiming");
        boolean offsetComparison = Boolean.getBoolean("campaign.delivery.offsetComparison");
        boolean groupingComparison = System.getProperty("campaign.delivery.groupedOutbox") != null;
        groupedOutbox = Boolean.getBoolean("campaign.delivery.groupedOutbox");
        boolean apiTiming = Boolean.getBoolean("campaign.delivery.apiTiming");
        boolean observeChunkWait = Boolean.getBoolean("campaign.delivery.observeChunkWait");
        groupedPartitionComparison = System.getProperty("campaign.delivery.groupedCampaignPartitions") != null;
        int syntheticCampaignSeed = Integer.getInteger("campaign.delivery.groupedCampaignSeed", 1);
        boolean groupedRateComparison = System.getProperty("campaign.delivery.groupedCampaignRate") != null;
        campaignRate = Integer.getInteger("campaign.delivery.groupedCampaignRate", 200);
        if (groupedRateComparison && (!groupedPartitionComparison || (campaignRate != 160 && campaignRate != 200))) {
            throw new IllegalArgumentException("Grouped rate comparison requires prepared topics and rate 160 or 200");
        }
        commitOnlyTrace = Boolean.getBoolean("campaign.delivery.commitOnlyTrace");
        boolean dbObservation = Boolean.getBoolean("campaign.delivery.dbObservation");
        groupingDbObservation = groupingComparison && dbObservation;
        boolean connectionPilot = Boolean.getBoolean("campaign.delivery.connectionPilot");
        boolean failureWindow = Boolean.getBoolean("campaign.delivery.failureWindow");
        boolean consumerComparison = Boolean.getBoolean("campaign.delivery.consumerComparison");
        partitionComparison = Boolean.getBoolean("campaign.delivery.partitionComparison");
        compressionComparison = Boolean.getBoolean("campaign.delivery.compressionComparison");
        windowComparison = Boolean.getBoolean("campaign.delivery.windowComparison");
        campaignWindow = Integer.parseInt(System.getProperty("campaign.delivery.campaignWindow", "1"));
        if (!windowComparison && campaignWindow != 1) throw new IllegalArgumentException("Window override requires the window comparison task");
        campaignCompression = System.getProperty("campaign.delivery.campaignCompression", "none");
        if (!compressionComparison && !campaignCompression.equals("none")) throw new IllegalArgumentException("Compression override requires the compression comparison task");
        campaignPartitions = groupedPartitionComparison ? Integer.getInteger("campaign.delivery.groupedCampaignPartitions")
                : Integer.getInteger("campaign.delivery.campaignPartitions", 3);
        if (groupedPartitionComparison && (!observeChunkWait || (campaignPartitions != 3 && campaignPartitions != 4))) {
            throw new IllegalArgumentException("Grouped partition comparison requires chunk wait observation and 3 or 4 partitions");
        }
        if (!usesPreparedPartitions() && campaignPartitions != 3) throw new IllegalArgumentException("Partition override requires the partition comparison task");
        if (connectionPilot && (!apiTiming || dbObservation || load)) throw new IllegalArgumentException("Connection pilot requires only bounded API timing");
        if (dbObservation && !apiTiming) throw new IllegalArgumentException("DB observation requires API timing");
        int targets = Integer.getInteger("campaign.delivery.targets", 10_000);
        if (apiTiming && !((!load && offsetComparison) || (groupingComparison && (targets <= 100_000 || commitOnlyTrace)))) {
            throw new IllegalArgumentException("API timing requires a bounded offset or Outbox grouping comparison");
        }
        if (commitOnlyTrace && !(apiTiming && groupedOutbox && consumerComparison && !dbObservation)) {
            throw new IllegalArgumentException("Commit timing requires the grouped campaign consumer comparison");
        }
        var offsetMode = offsetComparison ? OffsetCommitPolicy.mode(System.getProperty("campaign.delivery.offsetMode", "RECORD")) : OffsetCommitPolicy.Mode.RECORD;
        if (offsetComparison && !fineTiming) throw new IllegalArgumentException("Offset comparison requires fine timing");
        if (fineTiming && !scaling) throw new IllegalArgumentException("Fine timing requires the bounded scaling pilot");
        if (scaling && load && !offsetComparison) throw new IllegalArgumentException("Relay scaling load requires the explicit offset comparison");
        relayInstances = scaling ? CampaignRelayGroup.validate(Integer.parseInt(System.getProperty("campaign.delivery.relayInstances", "1"))) : 0;
        int campaignRecords = groupedOutbox ? Math.ceilDiv(targets, CampaignChunk.SIZE) : targets;
        ApiFailureObservationPlan observation = failureWindow ? new ApiFailureObservationPlan(
                ApiFailureObservationPlan.Profile.valueOf(System.getProperty("campaign.delivery.failureProfile", "PILOT")),
                ApiFailurePilotSupport.Mode.valueOf(System.getProperty("campaign.delivery.failureMode", "NONE"))) : null;
        if (observation != null) observation.validate(load, targets, fineTiming, offsetComparison, scaling,
                apiTiming || dbObservation || connectionPilot);
        campaignConsumers = Integer.getInteger("campaign.delivery.campaignConsumers", 3);
        if (completionBatchSize != null && !groupedOutbox) {
            throw new IllegalArgumentException("Completion batching applies only to grouped campaign records");
        }
        if (!consumerComparison && campaignConsumers != 3) throw new IllegalArgumentException("Campaign consumer override requires the consumer comparison task");
        boolean groupedConsumerComparison = consumerComparison && groupedOutbox && apiTiming;
        String mysqlHostComparison = System.getProperty("campaign.delivery.mysqlHostComparison");
        if (mysqlHostComparison != null && !(groupedConsumerComparison && groupedPartitionComparison && commitOnlyTrace
                && !load && campaignConsumers == 2 && List.of("local", "tunnel").contains(mysqlHostComparison))) {
            throw new IllegalArgumentException("MySQL host comparison requires a grouped two-consumer pilot with commit tracing");
        }
        boolean tunneledMysql = "tunnel".equals(mysqlHostComparison);
        Integer binlogGroupCommitDelayMicros = Integer.getInteger("campaign.delivery.binlogGroupCommitDelayMicros");
        if (binlogGroupCommitDelayMicros != null && !(groupedConsumerComparison && groupedPartitionComparison && commitOnlyTrace
                && !load && campaignConsumers == 2 && (binlogGroupCommitDelayMicros == 0 || binlogGroupCommitDelayMicros == 200))) {
            throw new IllegalArgumentException("Binlog group commit comparison requires a grouped two-consumer pilot with commit tracing");
        }
        if (campaignWorkerDbTiming && !(groupedConsumerComparison && commitOnlyTrace && targets <= 100_000)) {
            throw new IllegalArgumentException("Campaign worker DB timing requires a bounded grouped delivery run with commit tracing");
        }
        if (observeChunkWait && !(groupedConsumerComparison && commitOnlyTrace && campaignConsumers == 2 && targets <= 100_000)) {
            throw new IllegalArgumentException("Chunk wait observation requires bounded grouped delivery with two campaign consumers");
        }
        boolean incompatibleConsumerMode = scaling || fineTiming || offsetComparison || connectionPilot
                || failureWindow || partitionComparison || compressionComparison || windowComparison;
        var bounds = groupedConsumerComparison ? CampaignDeliveryBounds.forGroupedConsumerRun(load, targets,
                campaignConsumers, commitOnlyTrace, incompatibleConsumerMode)
                : consumerComparison ? CampaignDeliveryBounds.forConsumerRun(load, targets, campaignConsumers,
                        incompatibleConsumerMode || groupingComparison || apiTiming || dbObservation)
                : partitionComparison ? CampaignDeliveryBounds.forPartitionRun(load, targets, campaignPartitions,
                        consumerComparison || scaling || fineTiming || offsetComparison || apiTiming || dbObservation || connectionPilot || failureWindow || compressionComparison || windowComparison)
                : windowComparison ? CampaignDeliveryBounds.forWindowRun(load, targets, campaignWindow,
                        Integer.getInteger("campaign.delivery.publishBatchSize", 1),
                        consumerComparison || partitionComparison || compressionComparison || scaling || fineTiming || offsetComparison || apiTiming || dbObservation || connectionPilot || failureWindow)
                : compressionComparison ? CampaignDeliveryBounds.forCompressionRun(load, targets, campaignCompression,
                        consumerComparison || partitionComparison || scaling || fineTiming || offsetComparison || apiTiming || dbObservation || connectionPilot || failureWindow)
                : offsetComparison ? CampaignDeliveryBounds.forOffsetRun(load, targets) : CampaignDeliveryBounds.forRun(load, targets);
        Path comparisonOutput = groupedPartitionComparison ? Files.createTempDirectory(
                Files.createDirectories(Path.of("build/reports/grouped-campaign-partitions")), "partitions-" + campaignPartitions + "-")
                : groupingComparison ? Files.createTempDirectory(
                Files.createDirectories(Path.of("build/reports/campaign-outbox-comparison")), groupedOutbox ? "grouped-" : "individual-")
                : consumerComparison ? Files.createTempDirectory(
                Files.createDirectories(Path.of("build/reports/consumer-scaling")), "consumers-" + campaignConsumers + "-")
                : partitionComparison ? Files.createTempDirectory(Files.createDirectories(Path.of("build/reports/partition-scaling")),
                        "partitions-" + campaignPartitions + "-")
                : windowComparison ? Files.createTempDirectory(Files.createDirectories(Path.of("build/reports/relay-window-delivery")),
                        "window-" + campaignWindow + "-")
                : compressionComparison ? Files.createTempDirectory(Files.createDirectories(Path.of("build/reports/compression-delivery")),
                        "codec-" + campaignCompression + "-") : null;
        if (offsetComparison && relayInstances != 2) throw new IllegalArgumentException("Offset comparison requires exactly two campaign relays");
        maxProbes = bounds.maxRealtimeProbes();
        int drainLimitSeconds = bounds.drainLimitSeconds();
        var originalZone = TimeZone.getDefault();
        TimeZone.setDefault(TimeZone.getTimeZone("UTC"));
        report.put("startedAtUtc", Instant.now().toString());
        report.put("scope", "preloaded campaign HTTP delivery " + (load ? targets + " target load" : "pilot") + "; same JVM independent app contexts");
        report.put("targets", targets);
        if (groupingComparison) {
            report.put("groupedOutbox", groupedOutbox);
            report.put("campaignRequestRecords", campaignRecords);
        }
        if (consumerComparison) report.put("consumerComparison", Map.of("campaignConsumers", campaignConsumers,
                "realtimeConsumers", 3, "campaignWorkerMaxActive", campaignConsumers, "realtimeWorkerMaxActive", 3,
                groupedPartitionComparison ? "campaignRequestPartitions" : "partitionsPerTopic", campaignPartitions));
        if (groupedPartitionComparison) report.put("groupedPartitionComparison", Map.of("campaignRequestPartitions", campaignPartitions,
                "retryPartitions", 3, "deadLetterPartitions", 3, "realtimePartitionsPerTopic", 3,
                "fixedSyntheticCampaignKey", true, "syntheticCampaignSeed", syntheticCampaignSeed));
        if (partitionComparison) report.put("partitionComparison", Map.of("campaignRequestAndRetryPartitions", campaignPartitions,
                "realtimePartitionsPerTopic", 3, "deadLetterPartitionsPerLane", 3, "recoveryCapacityPerLane", 12,
                "campaignConsumers", 3, "realtimeConsumers", 3, "campaignWorkerMaxActive", 3, "realtimeWorkerMaxActive", 3));
        if (compressionComparison) {
            report.put("compressionComparison", Map.of("campaignCodec", campaignCompression, "realtimeCodec", "none",
                    "lingerMillis", 0, "batchSizeBytes", 16384, "partitionsPerTopic", 3, "recoveryCapacityPerLane", 12,
                    "consumersPerLane", 3, "workerMaxActivePerLane", 3));
        }
        if (windowComparison) report.put("windowComparison", Map.of("campaignWindow", campaignWindow, "realtimeWindow", 1,
                "publishBatchSize", 1, "lingerMillis", 0, "batchSizeBytes", 16384, "codec", "none",
                "partitionsPerTopic", 3, "recoveryCapacityPerLane", 12, "consumersPerLane", 3, "workerMaxActivePerLane", 3));
        if (compressionComparison || windowComparison) report.put("kafkaClientVersion", AppInfoParser.getVersion());
        if (observation != null) {
            report.put("failureWindowMode", observation.mode().name());
            report.put("failureObservationProfile", observation.profile().name());
        }
        report.put("bounds", Map.of("maxRealtimeProbes", maxProbes, "drainLimitSeconds", drainLimitSeconds,
                "queryPageRows", QUERY_PAGE, "campaignAuditBytes", bounds.campaignAuditBytes(),
                "latencyArrayBytes", bounds.latencyArrayBytes(), "maxResourceSamples", bounds.maxResourceSamples()));
        report.put("verificationVersion", "paged-latency-and-target-mapping-v2");
        report.put("diagnosticsVersion", "live-pools-and-cgroup-counters-v1");
        report.put("redisConnectionsPerLane", 3);
        var settings = new LinkedHashMap<String, Object>(Map.of("totalRate", totalRate(), "totalBurst", TOTAL_BURST, "campaignRate", campaignRate,
                "campaignBurst", CAMPAIGN_BURST, "workersPerLane", 3, "httpConnectionsPerLane", 3,
                "probeDelayMillis", 200, "baselineProbes", BASELINE_PROBES, "mockDelayMillis", 1));
        if (consumerComparison) {
            settings.remove("workersPerLane");
            settings.put("campaignWorkerMaxActive", campaignConsumers); settings.put("realtimeWorkerMaxActive", 3);
        }
        if (usesPreparedPartitions() || compressionComparison || windowComparison) settings.put("recoveryCapacityPerLane", 12);
        report.put("settings", settings);
        report.put("publishBatchSize", Integer.getInteger("campaign.delivery.publishBatchSize", 1));
        report.put("campaignRelayInstances", relayInstances == 0 ? 1 : relayInstances);
        report.put("relayScheduling", scaling ? "test-only-fixed-delay-group-v1" : "application-scheduled-bean");
        report.put("fineTimingEnabled", fineTiming);
        report.put("transientQuotaRecoveryEnabled", Boolean.getBoolean("campaign.delivery.transientQuotaRecovery"));
        if (apiTiming) report.put("apiTimingEnabled", true);
        if (connectionPilot) report.put("connectionCallsEnabled", Boolean.getBoolean("campaign.delivery.connectionCalls"));
        if (dbObservation) report.put("dbObservationEnabled", Boolean.parseBoolean(System.getProperty("campaign.delivery.dbObserveEnabled", "true")));
        report.put("offsetComparison", offsetComparison);
        report.put("campaignOffsetMode", offsetMode.name());
        if (offsetComparison) report.put("offsetSettings", Map.of("ackCount", OffsetCommitPolicy.ACK_COUNT,
                "ackTimeMillis", OffsetCommitPolicy.ACK_TIME_MS, "pollTimeoutMillis", 500, "maxPollRecords", 1,
                "syncCommits", true, "realtimeMode", "RECORD"));
        report.put("java", System.getProperty("java.vendor") + " " + System.getProperty("java.version"));
        report.put("os", System.getProperty("os.name") + " " + System.getProperty("os.version") + " " + System.getProperty("os.arch"));
        report.put("jvmMaxHeapBytes", Runtime.getRuntime().maxMemory());
        report.put("availableProcessors", Runtime.getRuntime().availableProcessors());
        if (mysqlHostComparison != null) report.put("mysqlHostPlacement", mysqlHostComparison);
        report.put("infra", Map.of("mysql", "8.4.8", "mysqlCpu", 2, "mysqlMemoryMiB", 2048,
                "mysqlBufferPoolMiB", 512, "kafka", "4.0.2", "kafkaCpu", 1, "kafkaMemoryMiB", 1024,
                "redis", "7.4.11", "redisMemoryMiB", 256));
        var mysqlArguments = new ArrayList<>(List.of("--default-time-zone=+00:00", "--innodb-buffer-pool-size=536870912"));
        if (groupingDbObservation) mysqlArguments.add("--performance-schema-consumer-events-waits-current=ON");
        if (binlogGroupCommitDelayMicros != null) {
            mysqlArguments.add("--binlog-group-commit-sync-delay=" + binlogGroupCommitDelayMicros);
        }
        Throwable primaryFailure = null;
        try (var mysql = tunneledMysql ? null : new MySQLContainer<>("mysql:8.4.8")
                     .withDatabaseName("notification_lab").withUsername("notification_test").withPassword(UUID.randomUUID().toString())
                     .withCommand(mysqlArguments.toArray(String[]::new))
                     .withUrlParam("connectionTimeZone", "UTC").withUrlParam("forceConnectionTimeZoneToSession", "true")
                     .withUrlParam("connectTimeout", "3000").withUrlParam("socketTimeout", "60000")
                     .withCreateContainerCmdModifier(cmd -> limit(cmd, 2048, 2));
             var kafka = new KafkaContainer(DockerImageName.parse("apache/kafka:4.0.2"))
                     .withEnv("KAFKA_HEAP_OPTS", "-Xms256m -Xmx512m")
                     .withCreateContainerCmdModifier(cmd -> limit(cmd, 1024, 1));
             var redis = new GenericContainer<>("redis:7.4.11-alpine").withExposedPorts(6379)
                     .withCommand("redis-server", "--maxmemory", "128mb", "--maxmemory-policy", "noeviction")
                     .withCreateContainerCmdModifier(cmd -> limit(cmd, 256, 1));
             var http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(2)).build()) {
            if (observation != null) failureSupport = ApiFailurePilotSupport.create(maxProbes, observation.mode());
            MysqlEndpoint database;
            if (mysql == null) {
                database = MysqlEndpoint.forLoopback();
                database.requireEmptySchema();
            } else {
                mysql.start();
                database = new MysqlEndpoint(mysql.getJdbcUrl(), mysql.getUsername(), mysql.getPassword(), mysql.getPassword());
            }
            // Both placements omit per-container sampling to keep the mixed-probe loop comparable.
            var sampledMysql = mysqlHostComparison == null ? mysql : null;
            kafka.start(); redis.start();
            if (usesPreparedPartitions()) preparePartitionTopics(kafka);
            UUID campaignId;
            try (var batch = application(database, kafka, redis, "CAMPAIGN", false)) {
                var db = batch.getBean(JdbcTemplate.class);
                if (groupedConsumerComparison) {
                    var durability = db.queryForMap("""
                            SELECT CAST(@@GLOBAL.log_bin AS UNSIGNED) AS logBin,
                                   @@GLOBAL.sync_binlog AS syncBinlog,
                                   @@GLOBAL.innodb_flush_log_at_trx_commit AS innodbFlushLogAtTrxCommit,
                                   @@GLOBAL.innodb_flush_method AS innodbFlushMethod
                            """);
                    for (String variable : List.of("logBin", "syncBinlog", "innodbFlushLogAtTrxCommit")) {
                        assertThat(((Number) durability.get(variable)).longValue()).as(variable).isEqualTo(1);
                    }
                    assertThat(durability.get("innodbFlushMethod")).isEqualTo("O_DIRECT");
                    report.put("mysqlDurability", durability);
                }
                if (binlogGroupCommitDelayMicros != null) {
                    var groupCommit = db.queryForMap("""
                            SELECT @@GLOBAL.binlog_group_commit_sync_delay AS delayMicros,
                                   @@GLOBAL.binlog_group_commit_sync_no_delay_count AS noDelayCount
                            """);
                    assertThat(((Number) groupCommit.get("delayMicros")).intValue()).isEqualTo(binlogGroupCommitDelayMicros);
                    assertThat(((Number) groupCommit.get("noDelayCount")).longValue()).isZero();
                    report.put("mysqlBinlogGroupCommit", groupCommit);
                }
                var service = batch.getBean(CampaignService.class);
                UUID createdCampaign = service.create(new CampaignRequest("delivery pilot", "CAMPAIGN", "synthetic body", targets), UUID.randomUUID().toString())
                        .campaign().campaignId();
                campaignId = groupedPartitionComparison ? new UUID(0, syntheticCampaignSeed) : createdCampaign;
                if (groupedPartitionComparison) {
                    // Reuse the same synthetic record keys across fresh brokers before creating any dependent rows.
                    assertThat(db.update("UPDATE campaign SET campaign_id=? WHERE campaign_id=? AND status='DRAFT'",
                            campaignId.toString(), createdCampaign.toString())).isEqualTo(1);
                }
                service.start(campaignId);
                long begin = System.nanoTime();
                var execution = batch.getBean(CampaignBatchService.class).execute(campaignId);
                assertThat(execution.getStatus()).isEqualTo(BatchStatus.COMPLETED);
                report.put("preloadSeconds", seconds(begin));
                assertThat(db.queryForObject("SELECT COUNT(*) FROM delivery_attempt", Long.class)).isZero();
                if (groupingComparison) {
                    assertThat(db.queryForObject("SELECT COUNT(*) FROM outbox_event WHERE status='PENDING'", Long.class))
                            .isEqualTo(campaignRecords);
                }
            }
            try (var connection = new Jedis("127.0.0.1", redis.getMappedPort(6379))) {
                var policy = List.of(Integer.toString(totalRate()), Integer.toString(TOTAL_BURST),
                        Integer.toString(campaignRate), Integer.toString(CAMPAIGN_BURST));
                assertThat(connection.eval(new ClassPathResource("redis/initialize-split-quota.lua")
                        .getContentAsString(StandardCharsets.UTF_8), List.of(quotaKey), policy))
                        .isEqualTo("QUOTA_INITIALIZED_EMPTY");
                if (groupedRateComparison) {
                    assertThat(connection.hmget(quotaKey, "rate", "burst", "campaign_rate", "campaign_burst"))
                            .containsExactlyElementsOf(policy);
                    report.put("quotaPolicy", Map.of("campaignRate", campaignRate, "campaignBurst", CAMPAIGN_BURST,
                            "realtimeRate", REALTIME_RATE, "realtimeBurst", TOTAL_BURST - CAMPAIGN_BURST));
                }
            }
            var audit = new Audit(campaignId, targets, maxProbes);
            var mockApplication = new SpringApplication(MockServerApplication.class, AuditConfiguration.class);
            mockApplication.setDefaultProperties(Map.of("spring.config.name", "mock-server"));
            mockApplication.addInitializers(context -> context.getBeanFactory().registerSingleton("pilotAudit", audit));
            try (var mock = (ServletWebServerApplicationContext) mockApplication.run("--server.port=0",
                         "--mock.http.mode=SUCCESS", "--mock.http.response-delay-ms=1", "--mock.http.max-in-flight=8",
                         "--mock.http.requests-per-window=10000", "--mock.http.window-ms=1000",
                         "--logging.level.root=WARN", "--spring.main.banner-mode=off")) {
                mockUrl = "http://127.0.0.1:" + mock.getWebServer().getPort();
                try (var realtime = application(database, kafka, redis, "REALTIME", true);
                     var admin = Admin.create(Map.of("bootstrap.servers", kafka.getBootstrapServers()))) {
                    try {
                        ready(realtime);
                        if (consumerComparison || partitionComparison || compressionComparison || windowComparison) report.put("realtimeConsumerConfiguration", consumerConfiguration(realtime, 3));
                        if (usesPreparedPartitions() || compressionComparison || windowComparison) report.put("realtimePartitionConfiguration", partitionConfiguration(admin, realtime, 3));
                        if (compressionComparison || windowComparison) {
                            report.put("realtimeProducerConfiguration", producerConfiguration(realtime, "none"));
                            report.put("realtimeTopicCompression", topicCompression(admin, realtime));
                        }
                        if (windowComparison) report.put("realtimeRelayConfiguration", relayConfiguration(realtime, 1));
                        var jdbc = realtime.getBean(JdbcTemplate.class);
                        long baselineStart = System.nanoTime();
                        for (int i = 0; i < BASELINE_PROBES; i++) {
                            probe(http, realtime, "BASELINE");
                            Thread.sleep(200); // Sequential offered load: no unbounded/catch-up submission queue.
                        }
                        await().atMost(Duration.ofSeconds(30)).until(() -> accepted(jdbc, "REALTIME") == BASELINE_PROBES);
                        awaitOffsets(admin, realtime, BASELINE_PROBES);
                        report.put("baselineSeconds", seconds(baselineStart));
                        report.put("baselineLatencyMs", latency(jdbc, "title='BASELINE' AND traffic_class='REALTIME'", BASELINE_PROBES));
                        var binlogIoStart = binlogGroupCommitDelayMicros == null ? null : binlogFileIo(database);
                        long drainStart = System.nanoTime(); // Includes campaign app startup; excludes preload and baseline.
                        if (apiRequestTiming != null) apiRequestTiming.markDrainStart(drainStart);
                        var samples = new ArrayList<Map<String, Object>>();
                        report.put("samples", samples);
                        try (var campaign = application(database, kafka, redis, "CAMPAIGN", true);
                             var relays = scaling ? CampaignRelayGroup.start(campaign, relayInstances) : null) {
                            try {
                                ready(campaign);
                                if (consumerComparison || partitionComparison || compressionComparison || windowComparison) report.put("campaignConsumerConfiguration", consumerConfiguration(campaign,
                                        campaignConsumers, campaignListenerPartitionCount()));
                                if (usesPreparedPartitions() || compressionComparison || windowComparison) report.put("campaignPartitionConfiguration", partitionConfiguration(admin, campaign, campaignPartitions));
                                if (compressionComparison || windowComparison) {
                                    report.put("campaignProducerConfiguration", producerConfiguration(campaign, campaignCompression));
                                    report.put("campaignTopicCompression", topicCompression(admin, campaign));
                                }
                                if (windowComparison) report.put("campaignRelayConfiguration", relayConfiguration(campaign, campaignWindow));
                                var chunkWait = observeChunkWait ? new CampaignChunkWaitObservation(campaign, campaignPartitions) : null;
                                long nextSample = 0;
                                double campaignCompleted;
                                while ((campaignCompleted = completed(campaign)) < targets) {
                                    if (seconds(drainStart) > drainLimitSeconds) {
                                        var exceeded = new IllegalStateException("Delivery drain exceeded " + drainLimitSeconds + " seconds");
                                        captureFailure(exceeded, ApiFailureWindow.Stop.RUN_LIMIT, realtime); throw exceeded;
                                    }
                                    checkRunning(campaign, "campaign");
                                    checkRunning(realtime, "realtime");
                                    if (relays != null) relays.checkHealthy();
                                    if (groupingDbObservation) apiDbObservation.campaignProgress(campaignCompleted, targets);
                                    probe(http, realtime, "MIXED");
                                    if (System.nanoTime() >= nextSample) {
                                        if (samples.size() >= bounds.maxResourceSamples()) throw new IllegalStateException("Resource sample bound exceeded");
                                        if (chunkWait != null) chunkWait.sample(campaignCompleted);
                                        samples.add(sample(sampledMysql, campaign, realtime, drainStart));
                                        nextSample = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
                                        System.out.printf("DELIVERY_PILOT targets=%d completed=%.0f realtimeProbes=%d elapsedSeconds=%.3f%n",
                                                targets, completed(campaign), probes.size() - BASELINE_PROBES, seconds(drainStart));
                                    }
                                    Thread.sleep(200);
                                }
                                double drainSeconds = seconds(drainStart);
                                report.put("campaignDrainSeconds", drainSeconds);
                                report.put("campaignPerSecond", targets / drainSeconds);
                                if (samples.size() >= bounds.maxResourceSamples()) throw new IllegalStateException("Resource sample bound exceeded");
                                samples.add(sample(sampledMysql, campaign, realtime, drainStart));
                                var mixedRequests = probes.subList(BASELINE_PROBES, probes.size());
                                int mixed = mixedRequests.size();
                                assertThat(mixed).as("overlapping realtime observations").isGreaterThanOrEqualTo(10);
                                report.put("mixedProbes", mixed);
                                if (groupingComparison) {
                                    report.put("mixedApiTimeline", Map.of(
                                            "startedSecondsSinceDrainStart", mixedRequests.stream().mapToDouble(
                                                    probe -> (probe.startedNanos() - drainStart) / 1_000_000_000.0).toArray(),
                                            "latencyMillis", mixedRequests.stream().mapToDouble(Probe::apiMillis).toArray()));
                                }
                                long realtimeCatchupStart = System.nanoTime();
                                if (mysqlHostComparison != null) {
                                    report.put("realtimePendingAtCampaignCompletion", probes.size() - accepted(jdbc, "REALTIME"));
                                }
                                // An SSH tunnel can leave realtime work draining after the measured campaign window.
                                await().atMost(Duration.ofSeconds(tunneledMysql ? 150 : 30))
                                        .until(() -> accepted(jdbc, "REALTIME") == probes.size());
                                if (mysqlHostComparison != null) {
                                    report.put("postCampaignRealtimeDrainSeconds", seconds(realtimeCatchupStart));
                                }
                                long offsetWaitStart = System.nanoTime();
                                awaitOffsets(admin, campaign, campaignRecords);
                                if (offsetComparison) {
                                    report.put("campaignOffsetWaitSeconds", seconds(offsetWaitStart));
                                    // Includes the final resource sample/realtime completion wait after campaign completion.
                                    report.put("campaignCompletionToOffsetsSeconds", seconds(drainStart) - drainSeconds);
                                }
                                awaitOffsets(admin, realtime, probes.size());
                                if (binlogIoStart != null) {
                                    var binlogIoEnd = binlogFileIo(database);
                                    long miscOperations = binlogIoEnd.miscOperations() - binlogIoStart.miscOperations();
                                    long miscPicoseconds = binlogIoEnd.miscPicoseconds() - binlogIoStart.miscPicoseconds();
                                    assertThat(miscOperations).isPositive();
                                    assertThat(miscPicoseconds).isPositive();
                                    report.put("binlogFileMiscIoDuringDrain", Map.of("operations", miscOperations,
                                            "totalWaitMillis", miscPicoseconds / 1_000_000_000.0));
                                }
                                if (windowComparison) {
                                    // Worker completion/offsets can precede the Relay's final ACK-to-DB drain.
                                    // Audit only after both lanes finish that boundary; this wait is outside drain throughput.
                                    report.put("relayCompletion", Map.of("campaign", relayCompletion(campaign, targets),
                                            "realtime", relayCompletion(realtime, probes.size())));
                                    report.put("campaignCompletionToRelayAuditSeconds", seconds(drainStart) - drainSeconds);
                                }
                                if (relays != null) {
                                    relays.checkHealthy();
                                    relays.close(); // Complete partial ACK flushes before the final audit and app teardown.
                                    report.put("campaignRelayGroup", relays.snapshot());
                                    assertThat(relays.snapshot()).containsEntry("maxConcurrentRuns", relayInstances)
                                            .containsEntry("activeRuns", 0).containsEntry("queuedPeriodicTasks", 0).containsEntry("terminated", true);
                                }
                                long verificationStart = System.nanoTime();
                                Map<String, Double> mixedDelivery = groupedPartitionComparison ? new LinkedHashMap<>() : null;
                                report.put("mixedLatencyMs", latency(jdbc, "title='MIXED' AND traffic_class='REALTIME'", mixed, mixedDelivery));
                                report.put("campaignCreatedToCompletedMs", latency(jdbc, "traffic_class='CAMPAIGN'", targets));
                                verifyTargetMappings(jdbc, campaignId, targets);
                                reconcile(jdbc, targets, campaignRecords, audit, mock.getBean(MockPushEndpoint.class));
                                if (completionBatchSize != null) {
                                    var completions = CampaignCompletionExperiment.snapshot(campaign.getBean(MeterRegistry.class), completionBatchSize);
                                    assertThat(completions).containsEntry("rows", (long) targets);
                                    report.put("campaignCompletions", completions);
                                }
                                if (chunkWait != null) report.put("campaignChunkWait", chunkWait.summarize(jdbc, campaignId,
                                        kafka.getBootstrapServers(), campaignRecords, targets));
                                if (mixedDelivery != null) {
                                    report.put("mixedDeliveryMillisInRequestOrder", mixedRequests.stream().mapToDouble(
                                            probe -> Objects.requireNonNull(mixedDelivery.get(probe.id()))).toArray());
                                }
                                report.put("verificationSeconds", seconds(verificationStart));
                                report.put("campaignOffsets", offsets(admin, campaign));
                                report.put("realtimeOffsets", offsets(admin, realtime));
                                report.put("mockStats", mock.getBean(MockPushEndpoint.class).stats());
                                report.put("campaignAllowed", counter(campaign, "notification.rate.limit.decisions", "outcome", "allowed"));
                                report.put("realtimeAllowed", counter(realtime, "notification.rate.limit.decisions", "outcome", "allowed"));
                                if (groupedRateComparison) {
                                    report.put("campaignRateLimited", counter(campaign, "notification.rate.limit.decisions", "outcome", "limited"));
                                    report.put("realtimeRateLimited", counter(realtime, "notification.rate.limit.decisions", "outcome", "limited"));
                                }
                                report.put("stageTimingVersion", windowComparison ? "window-aware-relay-ack-observation-v2" : "caller-side-transaction-and-ack-v1");
                                if (windowComparison) report.put("relayAckTimingSemantics", Map.of("realtime", "serial-send-to-ack",
                                        "campaign", campaignWindow == 1 ? "serial-send-to-ack" : "submission-to-drain-including-other-claims-and-ack-waits"));
                                report.put("campaignStageTimings", stageTimings(campaign));
                                report.put("realtimeStageTimings", stageTimings(realtime));
                                report.put("campaignEventLookupBatchEnabled", campaign.getEnvironment().getProperty(
                                        "app.worker.campaign-event-lookup-batch-enabled", Boolean.class, false));
                                report.put("quotaDiagnostics", Map.of("campaign", CampaignDeliveryDiagnostics.application(campaign).get("redisQuota"),
                                        "realtime", CampaignDeliveryDiagnostics.application(realtime).get("redisQuota")));
                                assertThat(counter(campaign, "notification.rate.limit.decisions", "outcome", "allowed"))
                                        .as("campaign permit count").isEqualTo(targets);
                                assertThat(counter(realtime, "notification.rate.limit.decisions", "outcome", "allowed")).isEqualTo(probes.size());
                                if (compressionComparison || windowComparison) report.put("producerLifetimeMetrics", Map.of("campaign", producerMetrics(campaign, targets),
                                        "realtime", producerMetrics(realtime, probes.size())));
                                report.put("result", "PASS");
                            } catch (Exception | AssertionError failure) {
                                captureFailure(failure, ApiFailureWindow.Stop.INFRA_FAILURE, realtime);
                                try {
                                    report.put("failureSnapshot", Map.of("observedAtUtc", Instant.now().toString(),
                                            "elapsedSeconds", seconds(drainStart), "campaign", CampaignDeliveryDiagnostics.application(campaign),
                                            "realtime", CampaignDeliveryDiagnostics.application(realtime),
                                            "httpAudit", audit.summary(), "mockStats", mock.getBean(MockPushEndpoint.class).stats(),
                                            "acceptedProbeResponses", probes.size()));
                                } catch (RuntimeException diagnosticFailure) {
                                    report.put("failureSnapshotErrorType", diagnosticFailure.getClass().getSimpleName());
                                }
                                throw failure;
                            }
                        }
                    } catch (Exception | AssertionError failure) {
                        captureFailure(failure, ApiFailureWindow.Stop.INFRA_FAILURE, realtime); throw failure;
                    } finally { if (failureSupport != null) failureSupport.release(); }
                }
            }
            if (fineTiming) {
                var snapshots = new LinkedHashMap<String, Object>();
                timings.forEach((lane, timing) -> {
                    var snapshot = timing.snapshot();
                    assertThat(snapshot).containsEntry("pools", 1).containsEntry("poolsClosed", true)
                            .containsEntry("activeCalls", 0).containsEntry("wrappedConsumers", 3);
                    verifyTiming(timing, lane.equals("CAMPAIGN") ? targets : probes.size(),
                            lane.equals("CAMPAIGN") ? offsetMode : OffsetCommitPolicy.Mode.RECORD);
                    snapshots.put(lane, snapshot);
                });
                assertThat(snapshots).hasSize(2);
                report.put("fineTimings", snapshots);
            }
            if (campaignWorkerDbTiming) {
                var snapshot = timings.get("CAMPAIGN").snapshot();
                assertThat(snapshot).containsEntry("pools", 1).containsEntry("poolsClosed", true)
                        .containsEntry("activeCalls", 0).containsEntry("wrappedConsumers", campaignConsumers);
                verifyWorkerTiming(snapshot, targets, true);
                report.put("campaignWorkerDbTiming", snapshot);
            }
        } catch (Exception | AssertionError failure) {
            primaryFailure = failure;
            var campaignTiming = timings.get("CAMPAIGN");
            if (campaignWorkerDbTiming && campaignTiming != null) {
                recordFailedCampaignDbTiming(report, campaignTiming, failure);
            }
            captureFailure(failure, ApiFailureWindow.Stop.INFRA_FAILURE, null);
            report.put("result", "FAIL"); report.put("failureType", failure.getClass().getSimpleName());
            throw failure;
        } finally {
            PilotFinalization.run(primaryFailure, report, () -> {
                TimeZone.setDefault(originalZone);
                if (apiDbObservation != null) {
                    apiDbObservation.close();
                    report.put("apiDbObservation", apiDbObservation.snapshot());
                }
                report.put("finishedAtUtc", Instant.now().toString());
                if (apiRequestTiming != null) report.put("apiRequestTiming", apiRequestTiming.snapshot());
                if (failureSupport != null) {
                    failureSupport.release(); report.put("apiFailureWindow", failureSupport.window.snapshot());
                    report.put("failureWindowControl", failureSupport.control());
                }
                Path directory = comparisonOutput != null ? comparisonOutput : failureSupport != null ? failureSupport.directory() : Path.of(connectionPilot ? "build/reports/api-connection-pilot" : dbObservation ? "build/reports/api-db-observation-pilot" : apiTiming ? "build/reports/api-admission-pilot" : offsetComparison ? (load ? "build/reports/offset-commit-load" : "build/reports/offset-commit-pilot") : fineTiming ? "build/reports/delivery-timing-pilot" : scaling ? "build/reports/relay-scaling-pilot" :
                        load ? "build/reports/campaign-delivery-load" : "build/reports/campaign-delivery-pilot");
                Files.createDirectories(directory);
                String name = comparisonOutput != null ? "result" : failureSupport != null ? "result" : connectionPilot ? (Boolean.getBoolean("campaign.delivery.connectionCalls") ? "ON" : "OFF") + "-targets-" + targets : dbObservation ? (Boolean.parseBoolean(System.getProperty("campaign.delivery.dbObserveEnabled", "true")) ? "ON" : "OFF") + "-min-" + Long.getLong("campaign.delivery.dbMinCallMillis", 0) + "-targets-" + targets
                        : offsetComparison ? offsetMode.name() + "-targets-" + targets : scaling ? "relays-" + relayInstances + "-targets-" + targets : (load ? "load-" : "pilot-") + targets;
                mapper.writerWithDefaultPrettyPrinter().writeValue(directory.resolve(name + ".json").toFile(), report);
            });
        }
    }

    static void recordFailedCampaignDbTiming(Map<String, Object> report, DeliveryTiming timing, Throwable primary) {
        try {
            report.put("campaignWorkerDbTiming", timing.snapshot());
        } catch (RuntimeException diagnosticFailure) {
            primary.addSuppressed(diagnosticFailure);
            report.put("campaignWorkerDbTimingError", diagnosticFailure.getClass().getSimpleName());
        }
    }

    private static BinlogFileIo binlogFileIo(MysqlEndpoint database) throws SQLException {
        try (var connection = database.openRootConnection();
             var statement = connection.createStatement();
             var result = statement.executeQuery("""
                     SELECT COUNT_MISC, SUM_TIMER_MISC
                     FROM performance_schema.file_summary_by_event_name
                     WHERE EVENT_NAME = 'wait/io/file/sql/binlog'
                     """)) {
            assertThat(result.next()).as("binlog file I/O row").isTrue();
            return new BinlogFileIo(result.getLong(1), result.getLong(2));
        }
    }

    private record BinlogFileIo(long miscOperations, long miscPicoseconds) { }

    private record MysqlEndpoint(String jdbcUrl, String username, String password, String rootPassword) {
        private static MysqlEndpoint forLoopback() {
            int port = Integer.parseInt(requiredEnvironment("NOTIFICATION_PILOT_MYSQL_PORT"));
            if (port < 1024 || port > 65535) throw new IllegalArgumentException("Expected a loopback MySQL tunnel port");
            String url = "jdbc:mysql://127.0.0.1:" + port + "/notification_lab"
                    + "?connectTimeout=3000&socketTimeout=60000&connectionTimeZone=UTC&forceConnectionTimeZoneToSession=true";
            return new MysqlEndpoint(url, "notification_test", requiredEnvironment("NOTIFICATION_PILOT_MYSQL_PASSWORD"),
                    requiredEnvironment("NOTIFICATION_PILOT_MYSQL_ROOT_PASSWORD"));
        }

        private static String requiredEnvironment(String name) {
            String value = System.getenv(name);
            if (value == null || value.isBlank()) throw new IllegalArgumentException("Missing " + name);
            return value;
        }

        private void requireEmptySchema() throws SQLException {
            try (var connection = DriverManager.getConnection(jdbcUrl, username, password);
                 var statement = connection.createStatement();
                 var result = statement.executeQuery("""
                         SELECT VERSION(), COUNT(*) FROM information_schema.tables WHERE table_schema = DATABASE()
                         """)) {
                assertThat(result.next()).isTrue();
                assertThat(result.getString(1)).startsWith("8.4.8");
                assertThat(result.getLong(2)).as("tunneled test schema must start empty").isZero();
            }
        }

        private Connection openRootConnection() throws SQLException {
            return DriverManager.getConnection(jdbcUrl, "root", rootPassword);
        }
    }

    @SuppressWarnings("unchecked")
    private void verifyTiming(DeliveryTiming timing, long expectedJobs, OffsetCommitPolicy.Mode mode) {
        var snapshot = timing.snapshot();
        verifyWorkerTiming(snapshot, expectedJobs, mode == OffsetCommitPolicy.Mode.COUNT_TIME);
        var phases = (Map<String, Map<String, Map<String, Object>>>) snapshot.get("phases");
        assertThat(phases.get("OUTBOX_PUBLISHED").get("EXECUTE").get("count")).isEqualTo(expectedJobs);
        long commits = ((Number) phases.get("CONSUMER").get("COMMIT_SYNC").get("count")).longValue();
        if (mode == OffsetCommitPolicy.Mode.RECORD) assertThat(commits).isGreaterThanOrEqualTo(expectedJobs);
        else assertThat(commits).as("COUNT_TIME actually reduces synchronous calls").isPositive().isLessThan(expectedJobs);
        assertThat(phases.get("CONSUMER").get("COMMIT_ASYNC_SUBMIT").get("count")).isEqualTo(0L);
    }

    @SuppressWarnings("unchecked")
    private void verifyWorkerTiming(Map<String, Object> snapshot, long expectedJobs, boolean allowInitialRepeat) {
        var phases = (Map<String, Map<String, Map<String, Object>>>) snapshot.get("phases");
        for (String phase : List.of("WORKER_INITIAL", "WORKER_ADMITTED", "WORKER_COMPLETE")) {
            long calls = ((Number) phases.get(phase).get("STORE_CALL").get("count")).longValue();
            // A quota pause can retry its read-only initial check without another provider attempt.
            if (allowInitialRepeat && phase.equals("WORKER_INITIAL")) assertThat(calls).isGreaterThanOrEqualTo(expectedJobs);
            else assertThat(calls).as(phase + "/STORE_CALL").isEqualTo(expectedJobs);
            for (String part : List.of("ACQUIRE", "COMMIT")) assertThat(phases.get(phase).get(part).get("count")).as(phase + "/" + part).isEqualTo(calls);
            assertThat(phases.get(phase).get("ROLLBACK").get("count")).isEqualTo(0L);
        }
    }

    private Map<String, Object> stageTimings(ConfigurableApplicationContext app) {
        var result = new LinkedHashMap<String, Object>();
        var registry = app.getBean(MeterRegistry.class);
        for (String stage : List.of("relay.claim", "relay.ack", "relay.mark.published", "relay.run",
                "worker.handler", "worker.claim.initial", "worker.claim.admitted", "worker.provider", "worker.complete")) {
            var timer = registry.find("notification.pipeline.stage").tag("stage", stage).timer();
            assertThat(timer).as(stage).isNotNull();
            assertThat(timer.count()).as(stage + " observations").isPositive();
            double total = timer.totalTime(TimeUnit.MILLISECONDS);
            assertThat(Double.isFinite(total) && total >= 0).as(stage + " total").isTrue();
            result.put(stage, Map.of("count", timer.count(), "totalMillis", total, "meanMillis", total / timer.count()));
        }
        return result;
    }

    private ConfigurableApplicationContext application(MysqlEndpoint database, KafkaContainer kafka,
                                                       GenericContainer<?> redis, String lane, boolean live) {
        var builder = new SpringApplicationBuilder(NotificationLabApplication.class)
                .web(live ? WebApplicationType.SERVLET : WebApplicationType.NONE);
        ApiRequestTiming api = live && lane.equals("REALTIME") && Boolean.getBoolean("campaign.delivery.apiTiming")
                ? commitOnlyTrace ? ApiRequestTiming.forCommitTrace(maxProbes)
                        : new ApiRequestTiming(maxProbes, Boolean.getBoolean("campaign.delivery.connectionCalls"))
                : null;
        if (api != null) {
            apiRequestTiming = api;
            builder.sources(ApiRequestTiming.Wiring.class)
                    .initializers(context -> context.getBeanFactory().registerSingleton("apiRequestTiming", api));
        }
        var failure = live && lane.equals("REALTIME") ? failureSupport : null;
        if (failure != null) {
            builder.sources(ApiFailurePilotSupport.Wiring.class)
                    .initializers(context -> context.getBeanFactory().registerSingleton("apiFailureSupport", failure));
        }
        boolean observeCampaignWorkerDb = campaignWorkerDbTiming && lane.equals("CAMPAIGN");
        if (live && (Boolean.getBoolean("campaign.delivery.fineTiming") || observeCampaignWorkerDb || failure != null || api != null)) {
            DeliveryTiming.ApiObserver observer = failure != null ? failure.window : api == null ? null : api.observer();
            if (api != null && Boolean.getBoolean("campaign.delivery.dbObservation")) {
                try {
                    apiDbObservation = ApiDbObservation.connect(database.openRootConnection(),
                            api.observer(), api::currentWindow, Boolean.parseBoolean(System.getProperty("campaign.delivery.dbObserveEnabled", "true")),
                            Long.getLong("campaign.delivery.dbMinCallMillis", 0), maxProbes, groupingDbObservation);
                    observer = apiDbObservation;
                } catch (Exception setupFailure) { throw new IllegalStateException("DB observation setup failed", setupFailure); }
            }
            var timing = observeCampaignWorkerDb ? DeliveryTiming.forCampaignClaims()
                    : failure == null ? new DeliveryTiming(observer) : new DeliveryTiming(observer, failure::dataSource);
            timings.put(lane, timing);
            builder.sources(DeliveryTiming.Wiring.class)
                    .initializers(context -> context.getBeanFactory().registerSingleton("deliveryTiming", timing));
        }
        if (live && Boolean.getBoolean("campaign.delivery.offsetComparison")) {
            builder.sources(OffsetCommitPolicy.Wiring.class);
        }
        var arguments = new ArrayList<>(List.of(
                        "--server.port=0", "--app.provider.mode=HTTP", "--app.provider.http.base-url=" + (mockUrl == null ? "http://127.0.0.1:18081" : mockUrl),
                        "--app.provider.http.max-connections=3", "--app.worker.consumers=" + (lane.equals("CAMPAIGN") ? campaignConsumers : 3), "--app.worker.max-active=" + (lane.equals("CAMPAIGN") ? campaignConsumers : 3),
                        "--app.worker.queue-capacity=0", "--app.campaign.batch.enabled=" + !live,
                        "--app.campaign.batch.grouped-outbox=" + groupedOutbox,
                        "--app.async.relay.publish-batch-size=" + (lane.equals("CAMPAIGN") ? Integer.getInteger("campaign.delivery.publishBatchSize", 1) : 1),
                        "--app.campaign.batch.chunk-size=100", "--app.async.relay-enabled=" + (live && !(lane.equals("CAMPAIGN") && relayInstances > 0)), "--app.async.worker-enabled=" + live,
                        "--app.traffic.split-enabled=true", "--app.traffic.lane=" + lane,
                        "--app.traffic.campaign-rate=" + campaignRate, "--app.traffic.campaign-burst=" + CAMPAIGN_BURST,
                        "--app.rate-limit.transient-recovery-enabled=" + Boolean.getBoolean("campaign.delivery.transientQuotaRecovery"),
                        "--app.rate-limit.client-enabled=true", "--app.rate-limit.pause-enabled=true", "--app.rate-limit.max-connections=3",
                        "--app.rate-limit.rate-per-second=" + totalRate(), "--app.rate-limit.burst=" + TOTAL_BURST,
                        "--app.rate-limit.port=" + redis.getMappedPort(6379), "--app.rate-limit.key=" + quotaKey,
                        "--spring.datasource.url=" + database.jdbcUrl(), "--spring.datasource.username=" + database.username(),
                        "--spring.datasource.password=" + database.password(), "--spring.datasource.hikari.maximum-pool-size=4",
                        "--spring.kafka.bootstrap-servers=" + kafka.getBootstrapServers(),
                        "--logging.level.root=WARN", "--spring.main.banner-mode=off",
                        "--notification.test.offset.mode=" + (lane.equals("CAMPAIGN") && Boolean.getBoolean("campaign.delivery.offsetComparison")
                                ? System.getProperty("campaign.delivery.offsetMode", "RECORD") : "RECORD")));
        if (usesPreparedPartitions()) arguments.addAll(List.of("--app.rate-limit.transient-recovery-max-records=12",
                "--app.async.topic=" + PARTITION_TOPIC, "--app.async.retry-topic=" + PARTITION_RETRY,
                "--app.async.dead-letter-topic=" + PARTITION_DLQ, "--app.async.group=partition-pilot-worker"));
        if (compressionComparison || windowComparison) arguments.addAll(List.of("--app.rate-limit.transient-recovery-max-records=12",
                "--spring.kafka.producer.compression-type=" + (lane.equals("CAMPAIGN") ? campaignCompression : "none"),
                "--spring.kafka.producer.properties.linger.ms=0", "--spring.kafka.producer.batch-size=16384"));
        if (windowComparison) arguments.add("--app.async.relay.submission-window-size=" + (lane.equals("CAMPAIGN") ? campaignWindow : 1));
        if (live && lane.equals("CAMPAIGN") && completionBatchSize != null) {
            builder.profiles("campaign-flexible");
            arguments.add("--app.worker.campaign-completion-batch-enabled=" + (completionBatchSize == 5));
        }
        return builder.run(arguments.toArray(String[]::new));
    }

    private void probe(HttpClient http, ConfigurableApplicationContext app, String phase) throws Exception {
        int ordinal = probes.size() + 1;
        if (ordinal > maxProbes) {
            var exceeded = new IllegalStateException("Probe bound exceeded");
            captureFailure(exceeded, ApiFailureWindow.Stop.PROBE_LIMIT, app); throw exceeded;
        }
        String body = mapper.writeValueAsString(Map.of("recipientId", "pilot-realtime-" + ordinal, "title", phase, "body", "synthetic body"));
        long start = System.nanoTime();
        var request = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + ((ServletWebServerApplicationContext) app).getWebServer().getPort() + "/notifications"))
                .timeout(Duration.ofSeconds(5)).header("Content-Type", "application/json").POST(HttpRequest.BodyPublishers.ofString(body)).build();
        var capture = apiRequestTiming == null ? null : apiRequestTiming.open(ApiRequestTiming.Window.valueOf(phase));
        try {
            if (failureSupport != null) failureSupport.open(phase);
            var response = CampaignDeliveryDiagnostics.sendProbe(http, request, report, phase, ordinal, probes.size());
            double clientMillis = seconds(start) * 1000;
            if (failureSupport != null) failureSupport.window.complete(response.statusCode(), clientMillis);
            assertThat(response.statusCode()).isEqualTo(202);
            if (capture != null) apiRequestTiming.complete(capture, clientMillis, response.statusCode());
            probes.add(new Probe(mapper.readTree(response.body()).path("notificationId").asText(), clientMillis, start));
        } catch (Exception | AssertionError failure) {
            captureFailure(failure, ApiFailurePilotSupport.classify(failure), app); throw failure;
        } finally {
            if (capture != null) apiRequestTiming.abort(capture);
            if (failureSupport != null) failureSupport.release();
        }
    }

    private void captureFailure(Throwable failure, ApiFailureWindow.Stop reason, ConfigurableApplicationContext realtime) {
        if (failureSupport != null && failureSupport.capture(failure, reason, report)) {
            report.put("failureCaptureContext", realtime == null ? Map.of("available", false)
                    : Map.of("available", true, "realtimeActive", realtime.isActive()));
        }
    }

    Map<String, Object> failureReport() { return Map.copyOf(report); }
    Path failureDirectory() {
        if (failureSupport == null) throw new IllegalStateException("Failure window not enabled");
        return failureSupport.directory();
    }

    private void reconcile(JdbcTemplate jdbc, int targets, int campaignRecords, Audit audit, MockPushEndpoint mock) {
        int total = targets + probes.size();
        for (String table : List.of("notification", "delivery_task", "delivery_attempt")) {
            assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM " + table, Long.class)).as(table).isEqualTo(total);
        }
        long publications = campaignRecords + probes.size();
        assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM outbox_event", Long.class)).isEqualTo(publications);
        assertThat(accepted(jdbc, "CAMPAIGN")).isEqualTo(targets);
        assertThat(accepted(jdbc, "REALTIME")).isEqualTo(probes.size());
        assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM campaign_target", Long.class)).isEqualTo(targets);
        assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM delivery_task WHERE attempt_count=1", Long.class)).isEqualTo(total);
        assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM delivery_attempt WHERE attempt_no=1 AND outcome='PROVIDER_ACCEPTED'", Long.class)).isEqualTo(total);
        assertThat(jdbc.queryForObject("""
                SELECT COUNT(*) FROM outbox_event WHERE status='PUBLISHED' AND traffic_class='CAMPAIGN' AND event_type=?
                """, Long.class, groupedOutbox ? CampaignChunk.EVENT_TYPE : "NOTIFICATION_REQUESTED")).isEqualTo(campaignRecords);
        assertThat(jdbc.queryForObject("""
                SELECT COUNT(*) FROM outbox_event WHERE status='PUBLISHED' AND traffic_class='REALTIME' AND event_type='NOTIFICATION_REQUESTED'
                """, Long.class)).isEqualTo(probes.size());
        await().atMost(Duration.ofSeconds(5)).until(() -> audit.count() == total);
        assertThat(audit.invalid).isZero(); assertThat(audit.duplicates).isZero();
        assertThat(audit.campaignSeen.cardinality()).isEqualTo(targets);
        assertThat(audit.realtimeSeen.cardinality()).isEqualTo(probes.size());
        for (int i = 0; i < probes.size(); i++) assertThat(audit.realtimeIds[i + 1]).isEqualTo(probes.get(i).id());
        assertThat(mock.stats().requests()).isEqualTo(total);
        assertThat(mock.stats().accepted()).isEqualTo(total);
        assertThat(mock.stats().active()).isZero();
        assertThat(mock.stats().rateLimited() + mock.stats().serverErrors() + mock.stats().busy() + mock.stats().permanentFailures()).isZero();
        report.put("httpAudit", audit.summary());
        report.put("baselineApiLatencyMs", percentiles(probes.subList(0, BASELINE_PROBES).stream().map(Probe::apiMillis).toList()));
        report.put("mixedApiLatencyMs", percentiles(probes.subList(BASELINE_PROBES, probes.size()).stream().map(Probe::apiMillis).toList()));
        if (apiRequestTiming != null) {
            assertThat(apiRequestTiming.snapshot()).containsEntry("completed", probes.size()).containsEntry("pending", false);
            if (apiDbObservation != null) {
                var observation = apiDbObservation.snapshot();
                assertThat(observation).containsEntry("errors", 0).containsEntry("openRequests", 0);
                assertThat((List<?>) observation.get("rows")).hasSize(probes.size());
            }
        }
    }

    private Map<String, Object> sample(MySQLContainer<?> mysql, ConfigurableApplicationContext campaign,
                                       ConfigurableApplicationContext realtime, long start) throws Exception {
        var result = new LinkedHashMap<String, Object>();
        result.put("seconds", seconds(start)); result.put("campaignCompleted", completed(campaign));
        result.put("heapUsedBytes", ManagementFactory.getMemoryMXBean().getHeapMemoryUsage().getUsed());
        result.put("processCpuNanos", ((com.sun.management.OperatingSystemMXBean) ManagementFactory.getOperatingSystemMXBean()).getProcessCpuTime());
        result.put("gcMillis", ManagementFactory.getGarbageCollectorMXBeans().stream().mapToLong(gc -> gc.getCollectionTime()).sum());
        result.put("threads", ManagementFactory.getThreadMXBean().getThreadCount());
        for (var entry : Map.of("campaign", campaign, "realtime", realtime).entrySet()) {
            var registry = entry.getValue().getBean(MeterRegistry.class);
            var gauges = new LinkedHashMap<String, Double>();
            for (String name : List.of("notification.consumer.lag", "outbox.unpublished", "outbox.oldest.age.seconds",
                    "outbox.sample.age.seconds", "notification.consumer.sample.age.seconds", "notification.worker.active", "notification.worker.waiting")) {
                var gauge = registry.find(name).gauge();
                gauges.put(name, gauge == null ? null : gauge.value());
            }
            result.put(entry.getKey(), gauges);
            result.put(entry.getKey() + "State", CampaignDeliveryDiagnostics.application(entry.getValue()));
        }
        if (mysql == null) return result;
        var memory = mysql.execInContainer("cat", "/sys/fs/cgroup/memory.current", "/sys/fs/cgroup/memory.events", "/sys/fs/cgroup/cpu.stat");
        assertThat(memory.getExitCode()).isZero();
        String[] parts = memory.getStdout().strip().split("\\R", 2);
        result.put("mysqlCgroupMemoryBytes", Long.parseLong(parts[0]));
        result.put("mysqlCgroupCounters", CampaignDeliveryDiagnostics.cgroupCounters(parts[1]));
        return result;
    }

    private Map<String, Object> latency(JdbcTemplate jdbc, String condition, int expected) {
        return latency(jdbc, condition, expected, null);
    }

    private Map<String, Object> latency(JdbcTemplate jdbc, String condition, int expected, Map<String, Double> byNotification) {
        // Fixed-size primitive storage and at most 1,000 JDBC rows; no full result object graph.
        double[] values = new double[expected];
        int count = 0;
        String after = "";
        while (true) {
            var rows = jdbc.queryForList("""
                    SELECT notification_id, TIMESTAMPDIFF(MICROSECOND,created_at,completed_at)/1000.0 AS latency_ms
                    FROM notification FORCE INDEX (PRIMARY) WHERE
                    """ + condition + " AND notification_id>? ORDER BY notification_id LIMIT " + QUERY_PAGE, after);
            if (rows.isEmpty()) break;
            for (var row : rows) {
                assertThat(count).as("latency row bound").isLessThan(expected);
                assertThat(row.get("latency_ms")).isNotNull();
                double value = ((Number) row.get("latency_ms")).doubleValue();
                assertThat(Double.isFinite(value) && value >= 0).isTrue();
                values[count++] = value;
                after = (String) row.get("notification_id");
                if (byNotification != null) byNotification.put(after, value);
            }
        }
        assertThat(count).isEqualTo(expected).isPositive();
        Arrays.sort(values);
        return Map.of("count", count, "p50", values[(int) Math.ceil(count * .50) - 1],
                "p95", values[(int) Math.ceil(count * .95) - 1], "p99", values[(int) Math.ceil(count * .99) - 1], "max", values[count - 1]);
    }

    private void verifyTargetMappings(JdbcTemplate jdbc, UUID campaignId, int targets) {
        // Materialized keyset page, then bounded PK lookups, as in the DB handoff verifier.
        String query = """
                SELECT /*+ NO_BNL(n, t, o, a) */ c.target_ordinal, c.notification_id, c.task_id, c.event_id,
                       n.recipient_id, n.status, n.traffic_class, t.notification_id AS task_notification,
                       t.target_id, t.attempt_count, o.notification_id AS event_notification,
                       o.payload->>'$.taskId' AS payload_task, o.status AS event_status, o.event_type,
                       o.payload->>'$.firstOrdinal' AS first_ordinal, o.payload->>'$.targetCount' AS chunk_size,
                       a.outcome, a.completed_at
                FROM (SELECT target_ordinal, notification_id, task_id, event_id FROM campaign_target
                      WHERE campaign_id=? AND target_ordinal>? ORDER BY target_ordinal LIMIT 1000) c
                STRAIGHT_JOIN notification n FORCE INDEX (PRIMARY) ON n.notification_id=c.notification_id
                STRAIGHT_JOIN delivery_task t FORCE INDEX (PRIMARY) ON t.task_id=c.task_id
                STRAIGHT_JOIN outbox_event o FORCE INDEX (PRIMARY) ON o.event_id=c.event_id
                STRAIGHT_JOIN delivery_attempt a FORCE INDEX (PRIMARY) ON a.task_id=c.task_id AND a.attempt_no=1
                ORDER BY c.target_ordinal
                """;
        var plan = jdbc.queryForList("EXPLAIN " + query, campaignId.toString(), 0);
        for (String table : List.of("n", "t", "o", "a")) {
            var lookup = plan.stream().filter(row -> table.equals(row.get("table"))).findFirst().orElseThrow();
            assertThat(lookup.get("type")).as(table + " lookup").isEqualTo("eq_ref");
            assertThat(lookup.get("key")).isEqualTo("PRIMARY");
        }
        for (int after = 0; after < targets;) {
            var rows = jdbc.queryForList(query, campaignId.toString(), after);
            assertThat(rows).hasSize(Math.min(QUERY_PAGE, targets - after));
            for (var row : rows) {
                int ordinal = ((Number) row.get("target_ordinal")).intValue();
                assertThat(ordinal).isEqualTo(++after);
                var ids = CampaignTargetIds.of(campaignId, ordinal);
                assertThat(row.get("notification_id")).isEqualTo(ids.notificationId().toString());
                assertThat(row.get("task_id")).isEqualTo(ids.taskId().toString());
                assertThat(row.get("recipient_id")).isEqualTo("synthetic-v1-" + ordinal);
                assertThat((byte[]) row.get("target_id")).isEqualTo(("synthetic-v1-" + ordinal).getBytes(StandardCharsets.UTF_8));
                assertThat(row.get("task_notification")).isEqualTo(row.get("notification_id"));
                if (groupedOutbox) {
                    int first = ((ordinal - 1) / CampaignChunk.SIZE) * CampaignChunk.SIZE + 1;
                    var chunk = new CampaignChunk(campaignId, first, Math.min(CampaignChunk.SIZE, targets - first + 1));
                    assertThat(row.get("event_id")).isEqualTo(chunk.eventId().toString());
                    assertThat(row.get("event_type")).isEqualTo(CampaignChunk.EVENT_TYPE);
                    assertThat(row.get("event_notification")).isNull();
                    assertThat(row.get("first_ordinal")).isEqualTo(Integer.toString(first));
                    assertThat(row.get("chunk_size")).isEqualTo(Integer.toString(chunk.targetCount()));
                } else {
                    assertThat(row.get("event_id")).isEqualTo(ids.eventId().toString());
                    assertThat(row.get("event_notification")).isEqualTo(row.get("notification_id"));
                    assertThat(row.get("payload_task")).isEqualTo(row.get("task_id"));
                }
                assertThat(row.get("traffic_class")).isEqualTo("CAMPAIGN");
                assertThat(row.get("status")).isEqualTo("PROVIDER_ACCEPTED");
                assertThat(row.get("event_status")).isEqualTo("PUBLISHED");
                assertThat(((Number) row.get("attempt_count")).intValue()).isEqualTo(1);
                assertThat(row.get("outcome")).isEqualTo("PROVIDER_ACCEPTED");
                assertThat(row.get("completed_at")).isNotNull();
            }
        }
        report.put("verifiedTargetMappings", targets);
        report.put("mappingJoinPlan", "eq_ref/PRIMARY for n,t,o,a");
    }

    private Map<String, Object> percentiles(List<Double> values) {
        assertThat(values).isNotEmpty();
        var sorted = values.stream().sorted().toList();
        assertThat(sorted.getFirst()).isGreaterThanOrEqualTo(0);
        return Map.of("count", sorted.size(), "p50", sorted.get((int) Math.ceil(sorted.size() * .50) - 1),
                "p95", sorted.get((int) Math.ceil(sorted.size() * .95) - 1), "p99", sorted.get((int) Math.ceil(sorted.size() * .99) - 1), "max", sorted.getLast());
    }

    private long accepted(JdbcTemplate jdbc, String lane) {
        return jdbc.queryForObject("SELECT COUNT(*) FROM notification WHERE traffic_class=? AND status='PROVIDER_ACCEPTED'", Long.class, lane);
    }

    private double completed(ConfigurableApplicationContext app) { return counter(app, "notification.completed", "status", "PROVIDER_ACCEPTED"); }
    private double counter(ConfigurableApplicationContext app, String name, String key, String value) {
        var counter = app.getBean(MeterRegistry.class).find(name).tag(key, value).counter();
        return counter == null ? 0 : counter.count();
    }
    private void checkRunning(ConfigurableApplicationContext app, String lane) {
        if (!running(app)) {
            var diagnostics = new LinkedHashMap<String, Double>();
            diagnostics.put("quotaUnavailable", counter(app, "notification.rate.limit.decisions", "outcome", "unavailable"));
            diagnostics.put("quotaRejectedUnavailable", counter(app, "notification.worker.quota.rejected", "reason", "unavailable"));
            diagnostics.put("admissionFull", counter(app, "notification.worker.admission.rejected", "reason", "full"));
            report.put(lane + "StopDiagnostics", diagnostics);
            throw new IllegalStateException("Worker stopped: " + lane);
        }
    }
    private boolean running(ConfigurableApplicationContext app) {
        return app.getBean(KafkaListenerEndpointRegistry.class).getListenerContainer("notification-worker").isRunning();
    }
    private Map<String, String> producerConfiguration(ConfigurableApplicationContext app, String codec) {
        KafkaTemplate<?, ?> template = app.getBean(KafkaTemplate.class);
        return DeliveryProducerObservation.configuration(template.getProducerFactory().getConfigurationProperties(), codec);
    }

    private Map<String, Integer> relayConfiguration(ConfigurableApplicationContext app, int expected) {
        assertThat(app.getEnvironment().getProperty("app.rate-limit.transient-recovery-enabled", Boolean.class, false)).isTrue();
        assertThat(app.getEnvironment().getProperty("app.async.relay-enabled", Boolean.class, false)).isTrue();
        return DeliveryRelayObservation.configuration(app.getBean(dev.jinhyeon.notificationlab.config.RelayProperties.class), expected);
    }

    private Map<String, Double> relayCompletion(ConfigurableApplicationContext app, int expected) {
        var registry = app.getBean(MeterRegistry.class);
        await().atMost(Duration.ofSeconds(5)).until(() -> {
            var published = registry.find("outbox.published").counter();
            return published != null && published.count() == expected
                    && registry.get("notification.pipeline.stage").tag("stage", "relay.ack").timer().count() == expected;
        });
        return DeliveryRelayObservation.completion(registry, expected);
    }

    private Map<String, Double> producerMetrics(ConfigurableApplicationContext app, int minimumRecords) {
        KafkaTemplate<?, ?> template = app.getBean(KafkaTemplate.class);
        var values = DeliveryProducerObservation.metrics(template.metrics());
        assertThat(values.get("record-send-total")).isGreaterThanOrEqualTo(minimumRecords);
        assertThat(values.get("record-error-total")).isZero();
        return values;
    }

    private Map<String, String> topicCompression(Admin admin, ConfigurableApplicationContext app) throws Exception {
        var routing = app.getBean(TrafficRouting.class);
        var names = Map.of("requested", routing.topic(), "retry", routing.retryTopic(), "deadLetter", routing.deadLetterTopic());
        var resources = names.values().stream().map(name -> new ConfigResource(ConfigResource.Type.TOPIC, name)).toList();
        var configs = admin.describeConfigs(resources).all().get(5, TimeUnit.SECONDS);
        var selected = new LinkedHashMap<String, String>();
        names.forEach((role, name) -> {
            String policy = configs.get(new ConfigResource(ConfigResource.Type.TOPIC, name)).get("compression.type").value();
            assertThat(policy).isEqualTo("producer"); selected.put(role, policy);
        });
        return selected;
    }

    private Map<String, Object> consumerConfiguration(ConfigurableApplicationContext app, int expected) {
        return consumerConfiguration(app, expected, 6);
    }

    private Map<String, Object> consumerConfiguration(ConfigurableApplicationContext app, int expected, int expectedPartitions) {
        var listener = (org.springframework.kafka.listener.ConcurrentMessageListenerContainer<?, ?>) app.getBean(KafkaListenerEndpointRegistry.class)
                .getListenerContainer("notification-worker");
        assertThat(listener.getConcurrency()).isEqualTo(expected);
        int maxActive = app.getBean(dev.jinhyeon.notificationlab.config.WorkerProperties.class).maxActive();
        assertThat(maxActive).isEqualTo(expected);
        assertThat(listener.getContainers()).hasSize(expected);
        assertThat(listener.getAssignedPartitions()).hasSize(expectedPartitions);
        assertThat(listener.getContainerProperties().getAckMode().name()).isEqualTo("RECORD");
        assertThat(listener.getContainerProperties().isSyncCommits()).isTrue();
        return Map.of("configuredConsumers", listener.getConcurrency(), "childContainers", listener.getContainers().size(),
                "assignedPartitions", listener.getAssignedPartitions().size(), "workerMaxActive", maxActive, "ackMode", "RECORD", "syncCommits", true);
    }

    private void ready(ConfigurableApplicationContext app) {
        if (Boolean.getBoolean("campaign.delivery.fineTiming")) {
            var properties = app.getBean(KafkaListenerEndpointRegistry.class).getListenerContainer("notification-worker").getContainerProperties();
            assertThat(properties.isSyncCommits()).isTrue();
            var selected = OffsetCommitPolicy.mode(app.getEnvironment().getProperty("notification.test.offset.mode", "RECORD"));
            assertThat(properties.getAckMode().name()).isEqualTo(selected.name());
            assertThat(properties.getPollTimeout()).isEqualTo(500);
            if (Boolean.getBoolean("campaign.delivery.offsetComparison")) {
                OffsetCommitPolicy.requireApplied(app);
                assertThat(properties.getAckCount()).isEqualTo(OffsetCommitPolicy.ACK_COUNT);
                assertThat(properties.getAckTime()).isEqualTo(OffsetCommitPolicy.ACK_TIME_MS);
            }
        }
        await().atMost(Duration.ofSeconds(20)).until(() -> {
            var partitions = app.getBean(KafkaListenerEndpointRegistry.class).getListenerContainer("notification-worker").getAssignedPartitions();
            int expected = "CAMPAIGN".equals(app.getEnvironment().getProperty("app.traffic.lane")) ? campaignListenerPartitionCount() : 6;
            return partitions != null && partitions.size() == expected;
        });
    }

    private boolean usesPreparedPartitions() { return partitionComparison || groupedPartitionComparison; }

    private int totalRate() { return REALTIME_RATE + campaignRate; }

    private int campaignListenerPartitionCount() { return campaignPartitions + (groupedPartitionComparison ? 3 : campaignPartitions); }

    private void preparePartitionTopics(KafkaContainer kafka) throws Exception {
        try (var admin = Admin.create(Map.of("bootstrap.servers", kafka.getBootstrapServers(),
                "default.api.timeout.ms", 10000, "request.timeout.ms", 5000))) {
            var topics = new ArrayList<NewTopic>();
            for (String lane : List.of("REALTIME", "CAMPAIGN")) {
                String suffix = lane.equals("CAMPAIGN") ? ".campaign" : "";
                int count = lane.equals("CAMPAIGN") ? campaignPartitions : 3;
                topics.add(new NewTopic(PARTITION_TOPIC + suffix, count, (short) 1));
                topics.add(new NewTopic(PARTITION_RETRY + suffix, groupedPartitionComparison ? 3 : count, (short) 1));
                topics.add(new NewTopic(PARTITION_DLQ + suffix, 3, (short) 1));
            }
            admin.createTopics(topics).all().get(10, TimeUnit.SECONDS);
            var descriptions = admin.describeTopics(topics.stream().map(NewTopic::name).toList()).allTopicNames().get(10, TimeUnit.SECONDS);
            var requested = new LinkedHashMap<TopicPartition, OffsetSpec>();
            for (var topic : topics) {
                var actual = descriptions.get(topic.name());
                assertThat(actual.partitions()).hasSize(topic.numPartitions());
                actual.partitions().forEach(partition -> requested.put(new TopicPartition(topic.name(), partition.partition()), OffsetSpec.latest()));
            }
            var ends = admin.listOffsets(requested).all().get(10, TimeUnit.SECONDS);
            ends.values().forEach(end -> assertThat(end.offset()).isZero());
            report.put("partitionTopicPreparation", Map.of("beforeAnyApplicationContext", true,
                    "topics", topics.size(), "totalTopicPartitions", requested.size(), "allInitialEndOffsetsZero", true));
        }
    }

    private Map<String, Object> partitionConfiguration(Admin admin, ConfigurableApplicationContext app, int expected) throws Exception {
        var routing = app.getBean(TrafficRouting.class);
        var topics = admin.describeTopics(List.of(routing.topic(), routing.retryTopic(), routing.deadLetterTopic())).allTopicNames().get(5, TimeUnit.SECONDS);
        assertThat(topics.get(routing.topic()).partitions()).hasSize(expected);
        int expectedRetry = groupedPartitionComparison ? 3 : expected;
        assertThat(topics.get(routing.retryTopic()).partitions()).hasSize(expectedRetry);
        assertThat(topics.get(routing.deadLetterTopic()).partitions()).hasSize(3);
        var listener = (ConcurrentMessageListenerContainer<?, ?>) app.getBean(KafkaListenerEndpointRegistry.class)
                .getListenerContainer("notification-worker");
        int consumers = listener.getConcurrency();
        var requestCounts = expectedAssignmentCounts(expected, consumers);
        var retryCounts = expectedAssignmentCounts(expectedRetry, consumers);
        await().atMost(Duration.ofSeconds(20)).untilAsserted(() -> {
            assertThat(assignedCounts(listener, routing.topic())).isEqualTo(requestCounts);
            assertThat(assignedCounts(listener, routing.retryTopic())).isEqualTo(retryCounts);
        });
        var perChild = listener.getContainers().stream().map(child -> child.getAssignedPartitions().size()).sorted().toList();
        int capacity = app.getBean(dev.jinhyeon.notificationlab.worker.WorkerPauseErrorHandler.class).transientRecordLimit();
        assertThat(capacity).isEqualTo(12);
        return Map.of("requestedPartitions", topics.get(routing.topic()).partitions().size(),
                "retryPartitions", expectedRetry, "deadLetterPartitions", 3, "requestedPerConsumer", requestCounts,
                "retryPerConsumer", retryCounts, "assignedPerConsumer", perChild, "recoveryCapacity", capacity);
    }

    private List<Integer> assignedCounts(ConcurrentMessageListenerContainer<?, ?> listener, String topic) {
        return listener.getContainers().stream().map(child -> child.getAssignedPartitions()).filter(Objects::nonNull)
                .map(partitions -> (int) partitions.stream().filter(partition -> partition.topic().equals(topic)).count())
                .sorted().toList();
    }

    private List<Integer> expectedAssignmentCounts(int partitions, int consumers) {
        return IntStream.range(0, consumers).map(index -> partitions / consumers + (index < partitions % consumers ? 1 : 0))
                .sorted().boxed().toList();
    }

    private List<Map<String, Object>> offsets(Admin admin, ConfigurableApplicationContext app) throws Exception {
        var routing = app.getBean(TrafficRouting.class);
        var topics = admin.describeTopics(List.of(routing.topic(), routing.retryTopic(), routing.deadLetterTopic())).allTopicNames().get(5, TimeUnit.SECONDS);
        var requested = new LinkedHashMap<TopicPartition, OffsetSpec>();
        topics.forEach((name, topic) -> topic.partitions().forEach(p -> requested.put(new TopicPartition(name, p.partition()), OffsetSpec.latest())));
        var ends = admin.listOffsets(requested).all().get(5, TimeUnit.SECONDS);
        var committed = admin.listConsumerGroupOffsets(routing.group()).partitionsToOffsetAndMetadata().get(5, TimeUnit.SECONDS);
        var rows = new ArrayList<Map<String, Object>>();
        for (var entry : ends.entrySet()) {
            var partition = entry.getKey();
            long offset = committed.containsKey(partition) ? committed.get(partition).offset() : 0;
            rows.add(Map.of("topic", partition.topic(), "partition", partition.partition(), "end", entry.getValue().offset(), "committed", offset));
        }
        return rows;
    }
    private void awaitOffsets(Admin admin, ConfigurableApplicationContext app, long count) {
        await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
            var rows = offsets(admin, app);
            assertThat(rows.stream().mapToLong(row -> ((Number) row.get("end")).longValue()).sum()).isEqualTo(count);
            rows.forEach(row -> assertThat(row.get("committed")).isEqualTo(row.get("end")));
        });
    }
    private static double seconds(long start) { return (System.nanoTime() - start) / 1_000_000_000.0; }
    private static void limit(CreateContainerCmd cmd, long mib, int cpus) {
        cmd.getHostConfig().withMemory(mib * 1024 * 1024).withNanoCPUs(cpus * 1_000_000_000L)
                .withPortBindings(Arrays.stream(cmd.getExposedPorts()).map(port -> new PortBinding(Ports.Binding.bindIpAndPort("127.0.0.1", 0), port)).toList());
    }
    private record Probe(String id, double apiMillis, long startedNanos) { }

    static class Audit {
        private final ObjectMapper mapper = new ObjectMapper();
        private final UUID campaignId;
        private final int targets;
        private final int maxProbes;
        private final BitSet campaignSeen;
        private final BitSet realtimeSeen;
        private final String[] realtimeIds;
        private int invalid;
        private int duplicates;
        Audit(UUID campaignId, int targets, int maxProbes) {
            this.campaignId = campaignId; this.targets = targets; this.maxProbes = maxProbes;
            campaignSeen = new BitSet(targets + 1);
            realtimeSeen = new BitSet(maxProbes + 1);
            realtimeIds = new String[maxProbes + 1];
        }
        synchronized int count() { return campaignSeen.cardinality() + realtimeSeen.cardinality() + duplicates + invalid; }
        synchronized Map<String, Integer> summary() {
            return Map.of("uniqueCampaign", campaignSeen.cardinality(), "uniqueRealtime", realtimeSeen.cardinality(),
                    "duplicates", duplicates, "invalid", invalid);
        }
        synchronized void observe(byte[] body, int status) {
            try {
                var value = mapper.readTree(body);
                String recipient = value.path("recipientId").asText();
                boolean campaign = recipient.startsWith("synthetic-v1-");
                String prefix = campaign ? "synthetic-v1-" : "pilot-realtime-";
                if (!recipient.startsWith(prefix) || status != 202) { invalid++; return; }
                int ordinal = Integer.parseInt(recipient.substring(prefix.length()));
                if (ordinal < 1 || ordinal > (campaign ? targets : maxProbes)) { invalid++; return; }
                String id = value.path("notificationId").asText();
                if (campaign && !id.equals(CampaignTargetIds.of(campaignId, ordinal).notificationId().toString())) { invalid++; return; }
                var seen = campaign ? campaignSeen : realtimeSeen;
                if (seen.get(ordinal)) duplicates++;
                else { seen.set(ordinal); if (!campaign) realtimeIds[ordinal] = id; }
            } catch (Exception failure) { invalid++; }
        }
    }

    @TestConfiguration(proxyBeanMethods = false)
    static class AuditConfiguration {
        @Bean
        FilterRegistrationBean<OncePerRequestFilter> pilotHttpAudit(Audit audit) {
            var registration = new FilterRegistrationBean<OncePerRequestFilter>();
            registration.setFilter(new OncePerRequestFilter() {
                @Override
                protected void doFilterInternal(HttpServletRequest request, HttpServletResponse response, FilterChain chain)
                        throws ServletException, IOException {
                    var cached = new ContentCachingRequestWrapper(request, 8192);
                    try { chain.doFilter(cached, response); }
                    finally { audit.observe(cached.getContentAsByteArray(), response.getStatus()); }
                }
            });
            registration.addUrlPatterns("/pushes");
            return registration;
        }
    }
}
