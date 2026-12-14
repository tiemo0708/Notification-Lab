package dev.jinhyeon.notificationlab.monitoring;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.github.dockerjava.api.model.PortBinding;
import com.github.dockerjava.api.model.Ports;
import dev.jinhyeon.notificationlab.NotificationLabApplication;
import dev.jinhyeon.notificationlab.config.TrafficProperties;
import dev.jinhyeon.notificationlab.outbox.PipelineMetrics;
import dev.jinhyeon.notificationmock.MockPushEndpoint;
import dev.jinhyeon.notificationmock.MockServerApplication;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.web.servlet.context.ServletWebServerApplicationContext;
import org.springframework.core.io.ClassPathResource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.ConcurrentMessageListenerContainer;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.MySQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.utility.DockerImageName;
import redis.clients.jedis.Jedis;

import static dev.jinhyeon.notificationlab.monitoring.MonitoringStack.get;
import static dev.jinhyeon.notificationlab.monitoring.MonitoringStack.localContainer;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@Testcontainers
class MonitoringIntegrationTest {
    private static final String ATTEMPTS = "notification_provider_attempts_total{job=\"notification-lab\"}";
    private static final String ACCEPTED_BUCKET = "notification_processing_seconds_bucket"
            + "{job=\"notification-lab\",status=\"PROVIDER_ACCEPTED\",le=\"+Inf\"}";
    private static final String PROCESSING_P95 = "histogram_quantile(0.95, sum by(lane,status,le) "
            + "(rate(notification_processing_seconds_bucket{job=\"notification-lab\"}[30s])))";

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
    static final GenericContainer<?> REDIS = localContainer("redis:7.4.11-alpine", 6379, 128);

    private final ObjectMapper mapper = new ObjectMapper();
    private final String topic = "monitoring-" + UUID.randomUUID();
    private final String quotaKey = "test:monitoring:" + UUID.randomUUID();
    private ServletWebServerApplicationContext realtime;
    private ServletWebServerApplicationContext campaign;
    private ServletWebServerApplicationContext mock;
    private String prometheusUrl;

    @Test
    @Timeout(240)
    void provisionsDashboardAndObservesPausedLagRecoveryAndTargetLossWithoutZeroFallback() throws Exception {
        var output = Files.createTempDirectory(Files.createDirectories(Path.of("build/reports/monitoring")), "observation-");
        var evidence = new LinkedHashMap<String, Object>();
        var phases = new ArrayList<Map<String, Object>>();
        evidence.put("startedAtUtc", Instant.now().toString());
        evidence.put("phases", phases);
        evidence.put("scope", "eight synthetic HTTP Mock acceptances; not a performance or physical-device experiment");
        Throwable primaryFailure = null;
        try (var http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(3)).build();
             var monitoring = new MonitoringStack()) {
            mock = MockServerApplication.start(
                    "--server.port=0", "--mock.http.response-delay-ms=1", "--logging.level.root=WARN", "--spring.main.banner-mode=off");
            try (var redis = new Jedis("127.0.0.1", REDIS.getMappedPort(6379), 3000)) {
                redis.eval(new ClassPathResource("redis/initialize-split-quota.lua").getContentAsString(StandardCharsets.UTF_8),
                        List.of(quotaKey), List.of("10", "10", "2", "2"));
            }
            realtime = application("REALTIME");
            campaign = application("CAMPAIGN");
            await().atMost(Duration.ofSeconds(20)).until(() -> assigned(realtime) == 6 && assigned(campaign) == 6);
            assertThat(realtime.getBean(TrafficProperties.class).lane()).isEqualTo(TrafficProperties.Lane.REALTIME);
            assertThat(campaign.getBean(TrafficProperties.class).lane()).isEqualTo(TrafficProperties.Lane.CAMPAIGN);
            monitoring.start(output, Map.of("REALTIME", port(realtime), "CAMPAIGN", port(campaign)));
            prometheusUrl = monitoring.prometheusUrl();
            String grafanaUrl = monitoring.grafanaUrl();
            int ruleCases = monitoring.checkRules();
            evidence.put("promtoolRuleCases", ruleCases);
            var expected = mapper.readTree(Files.readString(Path.of("monitoring/grafana/dashboards/notification-lab.json")));
            int panelCount = expected.required("panels").size();
            assertThat(panelCount).isEqualTo(28);
            assertThat(expected.path("panels").findValues("expr")).hasSize(33);
            await().atMost(Duration.ofSeconds(20)).untilAsserted(() -> {
                var actual = get(http, grafanaUrl + "/api/dashboards/uid/notification-lab-s8").path("dashboard");
                assertThat(actual.path("title")).isEqualTo(expected.path("title"));
                assertThat(actual.path("panels").size()).isEqualTo(panelCount);
                for (int i = 0; i < panelCount; i++) {
                    for (String field : List.of("id", "title", "targets", "description", "gridPos", "options")) {
                        assertThat(actual.path("panels").get(i).path(field)).as("panel %s %s", i, field)
                                .isEqualTo(expected.path("panels").get(i).path(field));
                    }
                }
            });
            assertThat(get(http, grafanaUrl + "/api/datasources/uid/nl-prometheus").path("url").asText()).isEqualTo("http://prometheus:9090");
            evidence.put("dashboardPanels", panelCount);
            // Attempts are counted before HTTP. The timer is registered only after the result commit.
            // Both lanes need a scraped histogram baseline before the next three completions.
            create(http, realtime); create(http, campaign);
            await().alias("one attempt and one processed observation per lane").atMost(Duration.ofSeconds(20)).untilAsserted(() -> {
                assertThat(values(http, "up{job=\"notification-lab\"}")).containsExactlyInAnyOrder(1.0, 1.0);
                assertThat(byLane(http, ATTEMPTS)).isEqualTo(Map.of("REALTIME", 1.0, "CAMPAIGN", 1.0));
                assertBucketCounts(http, evidence, "baselineBuckets", 1.0);
            });
            container(campaign).pause();
            await().atMost(Duration.ofSeconds(10)).until(() -> container(campaign).isContainerPaused());
            for (int i = 0; i < 3; i++) { create(http, campaign); create(http, realtime); }
            await().atMost(Duration.ofSeconds(20)).untilAsserted(() -> {
                assertThat(jdbc().queryForObject("SELECT COUNT(*) FROM outbox_event WHERE status='PUBLISHED'", Integer.class)).isEqualTo(8);
                assertThat(jdbc().queryForObject("SELECT COUNT(*) FROM notification WHERE status='PROVIDER_ACCEPTED' AND traffic_class='REALTIME'", Integer.class)).isEqualTo(4);
                realtime.getBean(PipelineMetrics.class).refresh(); campaign.getBean(PipelineMetrics.class).refresh();
                assertThat(values(http, "max by(lane) (notification_consumer_lag{job=\"notification-lab\",lane=\"REALTIME\"})")).containsExactly(0.0);
                assertThat(values(http, "max by(lane) (notification_consumer_lag{job=\"notification-lab\",lane=\"CAMPAIGN\"})")).containsExactly(3.0);
                assertThat(values(http, "notification_worker_running{job=\"notification-lab\",lane=\"CAMPAIGN\"}")).containsExactly(1.0);
            });
            phases.add(snapshot(http, "campaignPausedRealtimeCompleted"));
            container(campaign).resume();
            await().atMost(Duration.ofSeconds(25)).untilAsserted(() -> {
                assertThat(jdbc().queryForObject("SELECT COUNT(*) FROM notification WHERE status='PROVIDER_ACCEPTED'", Integer.class)).isEqualTo(8);
                assertThat(jdbc().queryForObject("SELECT COUNT(*) FROM delivery_attempt WHERE outcome='PROVIDER_ACCEPTED'", Integer.class)).isEqualTo(8);
                realtime.getBean(PipelineMetrics.class).refresh(); campaign.getBean(PipelineMetrics.class).refresh();
                assertThat(values(http, "notification_consumer_lag{job=\"notification-lab\"}")).containsExactlyInAnyOrder(0.0, 0.0);
                assertThat(values(http, "notification_completed_total{job=\"notification-lab\",status=\"PROVIDER_ACCEPTED\"}")).containsExactlyInAnyOrder(4.0, 4.0);
                assertBucketCounts(http, evidence, "recoveredBuckets", 4.0);
            });
            assertThat(mock.getBean(MockPushEndpoint.class).stats().accepted()).isEqualTo(8);
            // Check the 30-second window before unrelated dashboard queries can age out the baseline.
            var attemptRate = byLane(http, "sum by(lane) (rate(" + ATTEMPTS + "[30s]))");
            var processingP95 = byLane(http, PROCESSING_P95);
            evidence.put("attemptsPerSecond", attemptRate);
            evidence.put("processingP95Seconds", processingP95);
            assertPositiveBothLanes("provider attempts per second", attemptRate);
            assertPositiveBothLanes("processing p95 seconds", processingP95);
            for (var panel : expected.path("panels")) {
                for (var target : panel.path("targets")) {
                    String expression = target.path("expr").asText().replace("$__rate_interval", "30s").replace("$lane", ".*");
                    query(http, expression); // Optional/lazy series may be empty, but every PromQL must execute successfully.
                }
            }
            var proxied = get(http, grafanaUrl + "/api/datasources/proxy/uid/nl-prometheus/api/v1/query?query="
                    + URLEncoder.encode("up{job=\"notification-lab\"}", StandardCharsets.UTF_8));
            assertThat(proxied.path("status").asText()).isEqualTo("success");
            assertThat(proxied.path("data").path("result").size()).isEqualTo(2);
            phases.add(snapshot(http, "bothRecoveredEightAcceptances"));
            campaign.close(); campaign = null;
            await().atMost(Duration.ofSeconds(20)).untilAsserted(() -> {
                assertThat(values(http, "up{job=\"notification-lab\",lane=\"CAMPAIGN\"}")).containsExactly(0.0);
                assertThat(values(http, "up{job=\"notification-lab\",lane=\"REALTIME\"}")).containsExactly(1.0);
                assertThat(values(http, "notification_consumer_lag{job=\"notification-lab\",lane=\"CAMPAIGN\"}")).isEmpty();
            });
            phases.add(snapshot(http, "campaignTargetLostWithoutZeroLagFallback"));
            evidence.put("httpAccepted", 8); evidence.put("logicalTasks", 8);
            evidence.put("dashboardQueriesExecuted", expected.path("panels").findValues("expr").size());
            evidence.put("result", "PASS");
            System.out.printf("MONITORING panels=%d rules=%d httpAccepted=8 pausedCampaignLag=3 recoveredLag=0"
                    + " lostTargetUp=0 lostTargetLag=absent%n", panelCount, ruleCases);
        } catch (Exception | AssertionError failure) {
            primaryFailure = failure; evidence.put("result", "FAIL");
            evidence.put("failureType", failure.getClass().getSimpleName());
            throw failure;
        } finally {
            try {
                RuntimeException cleanup = null;
                for (var context : Arrays.asList(campaign, realtime, mock)) {
                    if (context == null) continue;
                    try { context.close(); }
                    catch (RuntimeException failure) {
                        if (cleanup == null) cleanup = failure; else cleanup.addSuppressed(failure);
                    }
                }
                if (cleanup != null) throw cleanup;
            } catch (RuntimeException failure) {
                if (primaryFailure != null) primaryFailure.addSuppressed(failure);
                else { primaryFailure = failure; evidence.put("result", "FAIL"); throw failure; }
            } finally {
                evidence.put("finishedAtUtc", Instant.now().toString());
                try { mapper.writerWithDefaultPrettyPrinter().writeValue(output.resolve("result.json").toFile(), evidence); }
                catch (java.io.IOException failure) {
                    if (primaryFailure != null) primaryFailure.addSuppressed(failure); else throw failure;
                }
            }
        }
    }

    private ServletWebServerApplicationContext application(String lane) {
        return (ServletWebServerApplicationContext) new SpringApplicationBuilder(NotificationLabApplication.class).run(
                "--server.port=0", "--app.provider.mode=HTTP", "--app.traffic.split-enabled=true", "--app.traffic.lane=" + lane,
                "--app.provider.http.base-url=http://127.0.0.1:" + port(mock),
                "--spring.datasource.url=" + MYSQL.getJdbcUrl(), "--spring.datasource.username=" + MYSQL.getUsername(),
                "--spring.datasource.password=" + MYSQL.getPassword(), "--spring.kafka.bootstrap-servers=" + KAFKA.getBootstrapServers(),
                "--app.async.topic=" + topic, "--app.async.group=" + topic,
                "--app.rate-limit.client-enabled=true", "--app.rate-limit.port=" + REDIS.getMappedPort(6379), "--app.rate-limit.key=" + quotaKey,
                "--logging.level.root=WARN", "--spring.main.banner-mode=off");
    }

    private JsonNode query(HttpClient http, String expression) throws Exception {
        var response = get(http, prometheusUrl + "/api/v1/query?query=" + URLEncoder.encode(expression, StandardCharsets.UTF_8));
        assertThat(response.path("status").asText()).as(expression).isEqualTo("success");
        return response.path("data").path("result");
    }

    private List<Double> values(HttpClient http, String expression) throws Exception {
        var result = new ArrayList<Double>();
        for (var series : query(http, expression)) result.add(Double.parseDouble(series.path("value").get(1).asText()));
        return result;
    }

    private Map<String, Double> byLane(HttpClient http, String expression) throws Exception {
        var samples = new LinkedHashMap<String, Double>();
        for (var series : query(http, expression)) {
            String lane = series.required("metric").required("lane").asText();
            assertThat(samples).as(expression).doesNotContainKey(lane);
            samples.put(lane, Double.parseDouble(series.at("/value/1").asText()));
        }
        return samples;
    }

    private void assertBucketCounts(HttpClient http, Map<String, Object> evidence, String phase, double count)
            throws Exception {
        var buckets = byLane(http, ACCEPTED_BUCKET);
        evidence.put(phase, buckets);
        assertThat(buckets).as(phase).isEqualTo(Map.of("REALTIME", count, "CAMPAIGN", count));
    }

    private static void assertPositiveBothLanes(String metric, Map<String, Double> samples) {
        assertThat(samples).as(metric).containsOnlyKeys("REALTIME", "CAMPAIGN")
                .allSatisfy((lane, value) -> assertThat(value).as("%s %s", lane, metric).isFinite().isPositive());
    }

    private Map<String, Object> snapshot(HttpClient http, String phase) throws Exception {
        var snapshot = new LinkedHashMap<String, Object>(); snapshot.put("phase", phase);
        for (String name : List.of("up", "notification_worker_running", "notification_consumer_lag", "outbox_unpublished",
                "outbox_sample_age_seconds", "notification_consumer_sample_age_seconds", "notification_completed_total")) {
            snapshot.put(name, query(http, name + "{job=\"notification-lab\"}"));
        }
        return snapshot;
    }

    private void create(HttpClient http, ServletWebServerApplicationContext app) throws Exception {
        var response = http.send(HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port(app) + "/notifications"))
                .timeout(Duration.ofSeconds(5)).header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString("{\"recipientId\":\"synthetic\",\"title\":\"test\",\"body\":\"synthetic\"}"))
                .build(), HttpResponse.BodyHandlers.ofString());
        assertThat(response.statusCode()).isEqualTo(202);
    }

    private JdbcTemplate jdbc() { return realtime.getBean(JdbcTemplate.class); }
    private int port(ServletWebServerApplicationContext app) { return app.getWebServer().getPort(); }
    private ConcurrentMessageListenerContainer<?, ?> container(ServletWebServerApplicationContext app) {
        return (ConcurrentMessageListenerContainer<?, ?>) app.getBean(KafkaListenerEndpointRegistry.class).getListenerContainer("notification-worker");
    }
    private int assigned(ServletWebServerApplicationContext app) {
        var assigned = container(app).getAssignedPartitions(); return assigned == null ? 0 : assigned.size();
    }
}
