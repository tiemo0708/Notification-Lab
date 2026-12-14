package dev.jinhyeon.notificationlab.provider;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.github.dockerjava.api.model.PortBinding;
import com.github.dockerjava.api.model.Ports;
import com.sun.jdi.Bootstrap;
import com.sun.jdi.IncompatibleThreadStateException;
import com.sun.jdi.VirtualMachine;
import com.sun.jdi.event.BreakpointEvent;
import com.sun.jdi.event.VMStartEvent;
import com.sun.jdi.request.EventRequest;
import com.sun.net.httpserver.HttpServer;
import dev.jinhyeon.notificationlab.NotificationLabApplication;
import dev.jinhyeon.notificationlab.campaign.prepared.FcmAcceptanceReconcileCommand;
import dev.jinhyeon.notificationlab.config.FcmLabProperties;
import dev.jinhyeon.notificationlab.monitoring.MonitoringStack;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Queue;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.MemberDescription;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.web.servlet.context.ServletWebServerApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Primary;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.MySQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;

@Testcontainers
class PreparedFcmCampaignIntegrationTest {
    private static final String PROJECT = "synthetic-fcm-campaign";
    private static final String MESSAGE = "projects/" + PROJECT + "/messages/0:123456%campaign";
    private static final String TOPIC = "notification.campaign.prepared.fcm-lab.v1";
    private static final String GROUP = "notification-campaign-prepared-fcm-lab-v1";
    private static final TopicPartition PARTITION = new TopicPartition(TOPIC, 0);
    private static final Duration TIMEOUT = Duration.ofSeconds(20);
    // A forced kill can leave the old consumer in its group for the default 45-second Kafka session timeout.
    private static final Duration WORKER_TIMEOUT = Duration.ofSeconds(65);
    private static final boolean RETRY_TIMING = Boolean.getBoolean("preparedFcm.retryTiming");
    private static final String MOCK_QUEUE = "-Dtest.fcm.per-notification-markers=true";
    private static final String QUARANTINES = "/campaigns/prepared/fcm/quarantines";
    private static final String REDRIVE = """
            {"reason":"PROVIDER_RECOVERED","acknowledgePossibleDuplicate":true}
            """;
    private static final ObjectMapper JSON = new ObjectMapper();

    // Each test owns its consumer group and topic because failures leave records uncommitted.
    @Container
    private final MySQLContainer<?> mysql = loopback(new MySQLContainer<>("mysql:8.4.8")
            .withDatabaseName("notification_lab").withUsername("notification_test")
            .withPassword(UUID.randomUUID().toString()).withCommand("--default-time-zone=+00:00"));
    @Container
    private final KafkaContainer kafka = loopback(new KafkaContainer("apache/kafka:4.0.2")
            .withEnv("KAFKA_HEAP_OPTS", "-Xms256m -Xmx512m"));
    @Container
    private final GenericContainer<?> redis = loopback(new GenericContainer<>("redis:7.4.11-alpine").withExposedPorts(6379));

    @TempDir Path directory;

    @Test
    void onlyTheBoundSingleCampaignSendsAndCommitsItsReceipt() throws Exception {
        var attempts = new AtomicInteger();
        var payload = new AtomicReference<JsonNode>();
        var fake = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        fake.createContext("/send", exchange -> {
            try (exchange) {
                attempts.incrementAndGet();
                payload.set(JSON.readTree(exchange.getRequestBody()));
                byte[] response = ("{\"name\":\"" + MESSAGE + "\"}").getBytes(StandardCharsets.UTF_8);
                exchange.sendResponseHeaders(200, response.length);
                exchange.getResponseBody().write(response);
            }
        });
        fake.start();
        try (var http = HttpClient.newHttpClient();
             var admin = Admin.create(Map.of("bootstrap.servers", kafka.getBootstrapServers()))) {
            UUID mockCampaign;
            UUID queuedMockCampaign;
            UUID legacyAccepted;
            byte[] legacyReceipt = "synthetic-v14-receipt".getBytes(StandardCharsets.UTF_8);
            try (var mockApp = start("HTTP", fake.getAddress().getPort(), "--spring.flyway.target=14")) {
                mockCampaign = create(http, mockApp, 1, "same-key");
                queuedMockCampaign = create(http, mockApp, 1, "queued-mock");
                assertThat(post(http, mockApp, "/campaigns/" + queuedMockCampaign + "/start", null, null).statusCode())
                        .isEqualTo(202);
                legacyAccepted = create(http, mockApp, 1, "legacy-accepted");
                assertThat(post(http, mockApp, "/campaigns/" + legacyAccepted + "/start", null, null).statusCode())
                        .isEqualTo(202);
                assertThat(mockApp.getBean(JdbcTemplate.class).update("""
                        UPDATE prepared_campaign_batch
                        SET published_at=UTC_TIMESTAMP(6), accepted_at=UTC_TIMESTAMP(6), receipt=?, replayed=FALSE
                        WHERE campaign_id=? AND batch_no=0
                        """, legacyReceipt, legacyAccepted.toString())).isOne();
            }
            try (var app = start("FCM", fake.getAddress().getPort())) {
                var db = app.getBean(JdbcTemplate.class);
                assertThat(get(http, app, QUARANTINES).statusCode()).isEqualTo(404);
                assertThat(post(http, app, QUARANTINES + "/" + mockCampaign + "/redrive", REDRIVE, null)
                        .statusCode()).isEqualTo(404);
                var migrated = savedBatch(db, legacyAccepted);
                assertThat(migrated.get("delivery_status")).isEqualTo("ACCEPTED");
                assertThat(migrated.get("accepted_at")).isNotNull();
                assertThat((byte[]) migrated.get("receipt")).isEqualTo(legacyReceipt);
                assertThat(savedBatch(db, queuedMockCampaign).get("delivery_status")).isEqualTo("PENDING");
                assertThat(post(http, app, "/campaigns", definition(2), "too-many").statusCode()).isEqualTo(400);
                assertThat(post(http, app, "/campaigns", definition(1), "same-key").statusCode()).isEqualTo(409);
                assertThat(post(http, app, "/campaigns/" + mockCampaign + "/start", null, null).statusCode()).isEqualTo(503);
                assertThat(db.queryForObject("SELECT status FROM campaign WHERE campaign_id=?", String.class,
                        mockCampaign.toString())).isEqualTo("DRAFT");
                assertThat(attempts.get()).isZero();

                UUID id = create(http, app, 1, "fcm-one");
                assertThat(post(http, app, "/campaigns/" + id + "/start", null, null).statusCode()).isEqualTo(202);
                await().atMost(TIMEOUT).until(() -> committed(admin) == 1);
                assertThat(attempts.get()).isEqualTo(1);
                assertThat(payload.get().at("/message/data/smokeId").asText()).isEqualTo(id.toString());
                assertThat(directory.resolve("sent")).hasContent(id.toString());
                var stored = savedBatch(db, id);
                assertThat(stored.get("provider_kind")).isEqualTo("FCM");
                assertThat(stored.get("delivery_status")).isEqualTo("ACCEPTED");
                assertThat(stored.get("fcm_acceptance_unknown_at")).isNull();
                assertThat(stored.get("accepted_at")).isNotNull();
                assertThat(JSON.readTree((byte[]) stored.get("receipt"))).isEqualTo(
                        JSON.valueToTree(Map.of("notificationId", id.toString(), "providerMessageId", MESSAGE)));
                assertThat(db.queryForObject("""
                        SELECT COUNT(*) FROM prepared_campaign_batch WHERE campaign_id=? AND published_at IS NULL
                        """, Integer.class, queuedMockCampaign.toString())).isEqualTo(1);

                assertThat(post(http, app, "/campaigns/" + id + "/start", null, null).statusCode()).isEqualTo(200);
                publishReplay(id);
                await().atMost(TIMEOUT).until(() -> committed(admin) == 2);
                assertThat(attempts.get()).isEqualTo(1);

                UUID blocked = create(http, app, 1, "fcm-second");
                assertThat(post(http, app, "/campaigns/" + blocked + "/start", null, null).statusCode()).isEqualTo(202);
                var listeners = app.getBean(KafkaListenerEndpointRegistry.class);
                await().atMost(TIMEOUT).until(() -> !listeners.getListenerContainer(GROUP).isRunning());
                assertThat(committed(admin)).isEqualTo(2);
                assertThat(attempts.get()).isEqualTo(1);
                var blockedBatch = savedBatch(db, blocked);
                assertThat(blockedBatch.get("delivery_status")).isEqualTo("PENDING");
                assertThat(blockedBatch.get("fcm_acceptance_unknown_at")).isNull();
                assertThat(blockedBatch.get("receipt")).isNull();
            }
        } finally {
            fake.stop(0);
        }
    }

    @Test
    void acceptedFcmResponseSurvivesWorkerKillBeforeMysqlReceiptCommit() throws Exception {
        var httpCalls = new AtomicInteger();
        var accepted = new ConcurrentLinkedQueue<ProviderAcceptance>();
        var fake = startFakeFcm(httpCalls, accepted, true);
        int fakePort = fake.getAddress().getPort();
        try (var http = HttpClient.newHttpClient();
             var admin = Admin.create(Map.of("bootstrap.servers", kafka.getBootstrapServers()));
             var api = start("FCM", fakePort, "--app.async.worker-enabled=false")) {
            var db = api.getBean(JdbcTemplate.class);
            var observer = new JdbcTemplate(new DriverManagerDataSource(mysql.getJdbcUrl(), "root", mysql.getPassword()));
            UUID id = publishSingleCampaign(http, api, db);
            Path receiptFile = directory.resolve("sent.receipt.json");
            JsonNode savedAcceptance;
            Process interrupted;
            try (var lock = DriverManager.getConnection(mysql.getJdbcUrl(), mysql.getUsername(), mysql.getPassword())) {
                long blocker;
                try (var statement = lock.createStatement(); var row = statement.executeQuery("SELECT CONNECTION_ID()")) {
                    assertThat(row.next()).isTrue();
                    blocker = row.getLong(1);
                }
                lock.setAutoCommit(false);
                try (var statement = lock.prepareStatement("""
                        SELECT batch_no FROM prepared_campaign_batch WHERE campaign_id=? AND batch_no=0 FOR UPDATE
                        """)) {
                    statement.setString(1, id.toString());
                    try (var row = statement.executeQuery()) { assertThat(row.next()).isTrue(); }
                }
                interrupted = startWorker(fakePort, "before-fcm-receipt-commit.log");
                try {
                    await().alias("the accepted FCM receipt write waits for the MySQL row lock").atMost(WORKER_TIMEOUT)
                            .until(() -> waitingForReceiptWrite(observer, blocker));
                    assertThat(claimedAttempts(db, id)).containsExactly(1);
                    assertThat(accepted).containsExactly(new ProviderAcceptance(id, MESSAGE));
                    assertThat(httpCalls.get()).isEqualTo(1);
                    assertThat(directory.resolve("sent")).hasContent(id.toString());
                    savedAcceptance = JSON.readTree(Files.readAllBytes(receiptFile));
                    assertThat(savedAcceptance.path("projectId").asText()).isEqualTo(PROJECT);
                    assertThat(savedAcceptance.at("/receipt/notificationId").asText()).isEqualTo(id.toString());
                    assertThat(savedAcceptance.at("/receipt/providerMessageId").asText()).isEqualTo(MESSAGE);
                    assertThat(savedBatch(db, id).get("receipt")).isNull();
                    assertUncommitted(admin);
                } finally {
                    interrupted.destroyForcibly();
                    assertThat(interrupted.waitFor(10, TimeUnit.SECONDS)).isTrue();
                    lock.rollback();
                }
            }
            var interruptedBatch = savedBatch(db, id);
            assertThat(interruptedBatch.get("delivery_status")).isEqualTo("PENDING");
            assertThat(interruptedBatch.get("receipt")).isNull();
            assertUncommitted(admin);

            Process recovery = startWorker(fakePort, "recover-fcm-receipt.log");
            try {
                assertThat(recovery.pid()).isNotEqualTo(interrupted.pid());
                await().alias("a new worker commits the known FCM receipt without sending again").atMost(WORKER_TIMEOUT)
                        .until(() -> committed(admin) == 1);
                var recovered = savedBatch(db, id);
                assertThat(recovered.get("delivery_status")).isEqualTo("ACCEPTED");
                assertThat(recovered.get("fcm_acceptance_unknown_at")).isNull();
                var acceptedAt = db.queryForObject("""
                        SELECT accepted_at FROM prepared_campaign_batch WHERE campaign_id=? AND batch_no=0
                        """, (row, index) -> row.getObject(1, LocalDateTime.class), id.toString());
                assertThat(acceptedAt).isNotNull();
                assertThat(acceptedAt.toInstant(ZoneOffset.UTC))
                        .isEqualTo(Instant.parse(savedAcceptance.path("acceptedAt").asText()));
                assertThat(JSON.readTree(Files.readAllBytes(receiptFile))).isEqualTo(savedAcceptance);
                var receipt = JSON.readTree((byte[]) recovered.get("receipt"));
                assertThat(receipt.path("notificationId").asText()).isEqualTo(id.toString());
                assertThat(receipt.path("providerMessageId").asText()).isEqualTo(MESSAGE);
                assertThat(endOffset(admin)).isEqualTo(1);
                assertThat(httpCalls.get()).isEqualTo(1);
                assertThat(accepted).containsExactly(new ProviderAcceptance(id, MESSAGE));
            } finally {
                stopWorker(recovery);
            }
        } finally {
            fake.stop(0);
        }
    }

    @Test
    void acceptedFcmResponseRemainsUnknownWhenWorkerDiesBeforeReceiptRename() throws Exception {
        var httpCalls = new AtomicInteger();
        var accepted = new ConcurrentLinkedQueue<ProviderAcceptance>();
        var fake = startFakeFcm(httpCalls, accepted, true);
        int fakePort = fake.getAddress().getPort();
        try (var http = HttpClient.newHttpClient();
             var admin = Admin.create(Map.of("bootstrap.servers", kafka.getBootstrapServers()));
             var api = start("FCM", fakePort, "--app.async.worker-enabled=false");
             var monitoring = new MonitoringStack()) {
            monitoring.start(directory, Map.of("CAMPAIGN", api.getWebServer().getPort()));
            var db = api.getBean(JdbcTemplate.class);
            await().alias("no uncertain FCM acceptances before the crash").atMost(TIMEOUT)
                    .until(() -> acceptanceMetrics(http, api), AcceptanceMetrics::isEmpty);
            awaitFcmAlert(http, monitoring, "inactive", 0, TIMEOUT);
            Path marker = directory.resolve("sent");
            Path receiptFile = directory.resolve("sent.receipt.json");
            var listener = Bootstrap.virtualMachineManager().listeningConnectors().stream()
                    .filter(connector -> connector.name().equals("com.sun.jdi.SocketListen")).findFirst().orElseThrow();
            var arguments = listener.defaultArguments();
            arguments.get("localAddress").setValue("127.0.0.1");
            arguments.get("timeout").setValue(Long.toString(TIMEOUT.toMillis()));
            String address = listener.startListening(arguments);
            Process interrupted = null;
            UUID id;
            Path temporaryReceipt;
            try {
                interrupted = startWorker(fakePort, "before-fcm-receipt-rename.log",
                        "-agentlib:jdwp=transport=dt_socket,server=n,suspend=y,address=" + address);
                var vm = listener.accept(arguments);
                var startup = vm.eventQueue().remove(TIMEOUT.toMillis());
                assertThat(startup).anyMatch(VMStartEvent.class::isInstance);
                startup.resume();
                var filesType = await().alias("JDK Files class loaded in the Worker").atMost(WORKER_TIMEOUT)
                        .until(() -> vm.classesByName(Files.class.getName()).stream().filter(type -> type.isPrepared())
                                .findFirst().orElse(null), type -> type != null);
                var move = filesType.methodsByName("move").getFirst();
                var breakpoint = vm.eventRequestManager().createBreakpointRequest(move.location());
                breakpoint.setSuspendPolicy(EventRequest.SUSPEND_EVENT_THREAD);
                breakpoint.enable();

                id = publishSingleCampaign(http, api, db);
                awaitReceiptRename(vm);
                try (var files = Files.newDirectoryStream(directory, ".prepared-fcm-receipt-*.tmp")) {
                    var temporaryFiles = new ArrayList<Path>();
                    files.forEach(temporaryFiles::add);
                    assertThat(temporaryFiles).hasSize(1);
                    temporaryReceipt = temporaryFiles.getFirst();
                }
                var temporaryAcceptance = JSON.readTree(Files.readAllBytes(temporaryReceipt));
                assertThat(temporaryAcceptance.at("/receipt/notificationId").asText()).isEqualTo(id.toString());
                assertThat(temporaryAcceptance.at("/receipt/providerMessageId").asText()).isEqualTo(MESSAGE);
                assertThat(marker).hasContent(id.toString());
                assertThat(receiptFile).doesNotExist();
                assertThat(httpCalls.get()).isOne();
                assertThat(accepted).containsExactly(new ProviderAcceptance(id, MESSAGE));
            } finally {
                try {
                    if (interrupted != null) {
                        interrupted.destroyForcibly();
                        assertThat(interrupted.waitFor(10, TimeUnit.SECONDS)).isTrue();
                    }
                } finally {
                    listener.stopListening(arguments);
                }
            }

            var beforeRestart = savedBatch(db, id);
            assertThat(beforeRestart.get("delivery_status")).isEqualTo("PENDING");
            assertThat(beforeRestart.get("receipt")).isNull();
            assertThat(receiptFile).doesNotExist();
            assertThat(temporaryReceipt).exists();
            assertUncommitted(admin);

            runWorkerUntilPaused(fakePort, admin, "first-restart-after-receipt-crash.log");
            var unknown = savedBatch(db, id);
            assertUnknownAcceptance(unknown);
            assertThat(httpCalls.get()).isOne();
            var firstSample = await().alias("one uncertain FCM acceptance after restart").atMost(TIMEOUT)
                    .until(() -> acceptanceMetrics(http, api), sample -> sample.count() == 1 && sample.oldestWaitSeconds() > 0);
            awaitFcmAlert(http, monitoring, "inactive", 1, TIMEOUT);

            String logName = "restart-with-unfinished-fcm-receipt.log";
            Process restarted = startWorker(fakePort, logName);
            try {
                awaitWorkerLog(restarted, logName, "Prepared FCM lab is waiting for a confirmed receipt");
                var waitingMembers = memberIds(admin);
                assertThat(waitingMembers).hasSize(1);
                await().during(Duration.ofSeconds(5)).atMost(TIMEOUT).untilAsserted(() -> {
                    assertThat(restarted.isAlive()).isTrue();
                    assertThat(memberIds(admin)).isEqualTo(waitingMembers);
                    assertThat(savedBatch(db, id)).isEqualTo(unknown);
                    assertThat(marker).hasContent(id.toString());
                    assertThat(temporaryReceipt).exists();
                    assertThat(receiptFile).doesNotExist();
                    assertThat(httpCalls.get()).isOne();
                    assertThat(accepted).containsExactly(new ProviderAcceptance(id, MESSAGE));
                    assertUncommitted(admin);
                });

                awaitFcmAlert(http, monitoring, "firing", 1, Duration.ofSeconds(90));
                assertUncommitted(admin);
                assertThat(httpCalls.get()).isOne();
                assertThat(savedBatch(db, id)).isEqualTo(unknown);
                var before = await().alias("the unresolved FCM wait grows before registration").atMost(TIMEOUT)
                        .until(() -> acceptanceMetrics(http, api),
                                sample -> sample.count() == 1 && sample.oldestWaitSeconds() > firstSample.oldestWaitSeconds());
                ProviderAcceptance evidence = accepted.element();
                runReconciliation(PROJECT, id, evidence.notificationId(), evidence.messageName(), 0, "RECORDED");
                Instant recorded = Instant.now();
                assertReconciledReceipt(savedBatch(db, id), unknown, evidence);
                var after = await().alias("the FCM acceptance backlog clears after registration").atMost(TIMEOUT)
                        .until(() -> acceptanceMetrics(http, api), AcceptanceMetrics::isEmpty);
                await().alias("the waiting consumer commits after the simulated FCM receipt is recorded")
                        .atMost(TIMEOUT).until(() -> committed(admin) == 1);
                awaitFcmAlert(http, monitoring, "inactive", 0, TIMEOUT);
                assertThat(endOffset(admin)).isEqualTo(1);
                assertThat(memberIds(admin)).isEqualTo(waitingMembers);
                assertThat(restarted.isAlive()).isTrue();
                assertThat(temporaryReceipt).exists();
                assertThat(receiptFile).doesNotExist();
                assertThat(httpCalls.get()).isOne();
                assertThat(accepted).containsExactly(evidence);
                System.out.printf("FCM_RECOVERY recorded_at=%s calls=%d accepted=%d end_offset=%d committed_offset=%d%n",
                        recorded, httpCalls.get(), accepted.size(), endOffset(admin), committed(admin));
                System.out.printf(Locale.ROOT, "PREPARED_FCM_ACCEPTANCE_METRICS first_wait_seconds=%.6f"
                                + " before_count=%.0f before_wait_seconds=%.6f after_count=%.0f after_wait_seconds=%.6f%n",
                        firstSample.oldestWaitSeconds(), before.count(), before.oldestWaitSeconds(),
                        after.count(), after.oldestWaitSeconds());
            } finally {
                stopWorker(restarted);
            }
        } finally {
            fake.stop(0);
        }
    }

    private static void awaitFcmAlert(HttpClient http, MonitoringStack monitoring, String state, int count,
                                      Duration timeout) {
        awaitFcmAlerts(http, monitoring, state, count, 0, 0, timeout);
    }

    private static void awaitQuarantine(HttpClient http, MonitoringStack monitoring, int count, int recent,
                                        Duration timeout) {
        awaitFcmAlerts(http, monitoring, "inactive", 0, count, recent, timeout);
    }

    private static void awaitFcmAlerts(HttpClient http, MonitoringStack monitoring, String state, int count,
                                      int retained, int recent, Duration timeout) {
        boolean expectFiring = state.equals("firing");
        String quarantineState = recent > 0 ? "firing" : "inactive";
        await().alias("FCM unknown " + count + " (" + state + "), quarantined " + retained + ", recent " + recent)
                .atMost(timeout).pollInterval(Duration.ofSeconds(1)).untilAsserted(() -> {
                    assertAlert(http, monitoring, "NotificationFcmAcceptanceUnknown", state);
                    assertAlert(http, monitoring, "NotificationFcmQuarantined", quarantineState);
                    var panels = dashboardPanels(http, monitoring);
                    double backlog = dashboardValue(http, monitoring, panels, 23);
                    double seconds = dashboardValue(http, monitoring, panels, 24);
                    double firing = dashboardValue(http, monitoring, panels, 25);
                    double quarantined = dashboardValue(http, monitoring, panels, 26);
                    double lastMinute = dashboardValue(http, monitoring, panels, 27);
                    double quarantineFiring = dashboardValue(http, monitoring, panels, 28);
                    assertThat(quarantined).isEqualTo(retained);
                    assertThat(lastMinute).isEqualTo(recent);
                    assertThat(quarantineFiring).isEqualTo(recent > 0 ? 1.0 : 0.0);
                    assertThat(backlog).isEqualTo(count);
                    assertThat(firing).isEqualTo(expectFiring ? 1.0 : 0.0);
                    if (count == 0) assertThat(seconds).isZero();
                    else if (expectFiring) assertThat(seconds).isGreaterThanOrEqualTo(60);
                    else assertThat(seconds).isGreaterThanOrEqualTo(0).isLessThan(60);
                    Instant observed = Instant.now();
                    System.out.printf(Locale.ROOT, "FCM_ALERT observed_at=%s state=%s count=%.0f oldest_seconds=%.6f"
                            + " grafana_firing=%.0f%n", observed, state, backlog, seconds, firing);
                    System.out.printf(Locale.ROOT, "FCM_QUARANTINE_ALERT observed_at=%s state=%s retained=%.0f"
                                    + " last_minute=%.0f grafana_firing=%.0f%n",
                            observed, quarantineState, quarantined, lastMinute, quarantineFiring);
                });
    }

    private static void assertAlert(HttpClient http, MonitoringStack monitoring, String name, String state) throws Exception {
        var rules = MonitoringStack.get(http, monitoring.prometheusUrl() + "/api/v1/rules?type=alert");
        var alert = rules.at("/data/groups").valueStream().flatMap(group -> group.path("rules").valueStream())
                .filter(rule -> name.equals(rule.path("name").asText())).findFirst().orElseThrow();
        assertThat(alert.path("health").asText()).isEqualTo("ok");
        assertThat(alert.path("state").asText()).as(name).isEqualTo(state);
        assertThat(alert.required("alerts").size()).isEqualTo(state.equals("firing") ? 1 : 0);
    }

    private static JsonNode dashboardPanels(HttpClient http, MonitoringStack monitoring) throws Exception {
        return MonitoringStack.get(http, monitoring.grafanaUrl() + "/api/dashboards/uid/notification-lab-s8")
                .at("/dashboard/panels");
    }

    private static JsonNode dashboardQuery(HttpClient http, MonitoringStack monitoring, JsonNode panels, int panelId,
                                           String queryPath) throws Exception {
        var panel = panels.valueStream().filter(node -> node.path("id").asInt() == panelId).findFirst().orElseThrow();
        String expression = panel.at("/targets/0/expr").asText().replace("$lane", "CAMPAIGN");
        var query = MonitoringStack.get(http, monitoring.grafanaUrl()
                + "/api/datasources/proxy/uid/nl-prometheus/api/v1/" + queryPath + "query="
                + URLEncoder.encode(expression, StandardCharsets.UTF_8));
        var results = query.at("/data/result");
        assertThat(results.size()).as(panel.path("title").asText()).isOne();
        return results.get(0);
    }

    private static double dashboardValue(HttpClient http, MonitoringStack monitoring, JsonNode panels, int panelId)
            throws Exception {
        return Double.parseDouble(dashboardQuery(http, monitoring, panels, panelId, "query?").at("/value/1").asText());
    }

    private static void assertQuarantineTrend(HttpClient http, MonitoringStack monitoring, long start) throws Exception {
        var panels = dashboardPanels(http, monitoring);
        var series = dashboardQuery(http, monitoring, panels, 27, "query_range?start=" + start
                + "&end=" + Instant.now().getEpochSecond() + "&step=1&");
        var changes = new ArrayList<Double>();
        for (var point : series.required("values")) {
            double value = Double.parseDouble(point.get(1).asText());
            if (changes.isEmpty() || changes.getLast() != value) changes.add(value);
        }
        assertThat(changes).containsExactly(0.0, 1.0, 0.0);
        System.out.printf("FCM_QUARANTINE_TREND samples=%d changes=%s%n", series.get("values").size(), changes);
    }

    private static void awaitReceiptRename(VirtualMachine vm) throws InterruptedException, IncompatibleThreadStateException {
        long deadline = System.nanoTime() + WORKER_TIMEOUT.toNanos();
        long remaining = deadline - System.nanoTime();
        while (remaining > 0) {
            var events = vm.eventQueue().remove(TimeUnit.NANOSECONDS.toMillis(remaining) + 1);
            if (events == null) break;
            for (var event : events) {
                if (event instanceof BreakpointEvent breakpoint) {
                    var caller = breakpoint.thread().frame(1).location().method();
                    if (caller.name().equals("save") && caller.declaringType().name().equals(
                            "dev.jinhyeon.notificationlab.campaign.prepared.PreparedFcmReceiptFile")) {
                        return; // Leave the Worker suspended before the atomic move until it is killed.
                    }
                }
            }
            events.resume();
            remaining = deadline - System.nanoTime();
        }
        throw new AssertionError("Worker did not reach the prepared FCM receipt rename");
    }

    @ParameterizedTest
    @ValueSource(ints = {429, 503})
    void rejectedRequestResumesOnSameConsumerAndCommitsOnlyAfterAcceptance(int status) throws Exception {
        try (var fake = new RejectingFcm(status, 1, true);
             var http = HttpClient.newHttpClient();
             var admin = Admin.create(Map.of("bootstrap.servers", kafka.getBootstrapServers()));
             var app = start("FCM", fake.port())) {
            var db = app.getBean(JdbcTemplate.class);
            UUID id = publishSingleCampaign(http, app, db);
            awaitRejection(db, id, 1, status);
            assertThat(claimedAttempts(db, id)).containsExactly(1);
            var original = memberIds(admin);
            assertThat(original).hasSize(1);
            assertUncommitted(admin);
            assertThat(fake.calls).hasSize(1);
            assertThat(fake.accepted).isEmpty();
            assertThat(db.queryForObject("""
                    SELECT fcm_retry_at > UTC_TIMESTAMP(6) FROM prepared_campaign_batch WHERE campaign_id=?
                    """, Boolean.class, id.toString())).isTrue();
            if (!RETRY_TIMING) advanceRetry(db, id);
            await().atMost(Duration.ofSeconds(90)).pollInterval(Duration.ofMillis(500))
                    .until(() -> committed(admin) == 1);
            var stored = savedBatch(db, id);
            assertThat(stored.get("delivery_status")).isEqualTo("ACCEPTED");
            assertThat(stored.get("fcm_acceptance_unknown_at")).isNull();
            assertThat(stored.get("fcm_retry_at")).isNull();
            assertThat(stored.get("fcm_rejections")).isEqualTo(1);
            assertThat(claimedAttempts(db, id)).containsExactly(1, 2);
            var receipt = JSON.readTree((byte[]) stored.get("receipt"));
            assertThat(receipt.path("providerMessageId").asText()).isEqualTo(MESSAGE);
            assertThat(receipt.path("notificationId").asText()).isEqualTo(id.toString());
            assertThat(endOffset(admin)).isOne();
            assertThat(memberIds(admin)).isEqualTo(original);
            assertThat(fake.calls).hasSize(2);
            assertThat(fake.accepted).containsExactly(new ProviderAcceptance(id, MESSAGE));
            if (RETRY_TIMING) assertThat(fake.intervalMillis(1)).isGreaterThanOrEqualTo(60_000);
            System.out.printf("FCM_RETRY status=%d real_wait=%b interval_ms=%d calls=%d accepted=%d end=%d committed=%d%n",
                    status, RETRY_TIMING, fake.intervalMillis(1), fake.calls.size(), fake.accepted.size(),
                    endOffset(admin), committed(admin));
            publishReplay(id);
            await().atMost(TIMEOUT).until(() -> committed(admin) == 2);
            assertThat(fake.calls).hasSize(2);
            assertThat(fake.accepted).containsExactly(new ProviderAcceptance(id, MESSAGE));
        }
    }

    @Test
    void exhaustedMockRetriesQuarantineOnlyTheRejectedRecordAndContinueOnTheSameConsumer() throws Exception {
        try (var fake = new RejectingFcm(503, 3, true);
             var http = HttpClient.newHttpClient();
             var admin = Admin.create(Map.of("bootstrap.servers", kafka.getBootstrapServers()));
             var app = start("LOCAL_FCM", fake.port(), "--app.async.worker-enabled=false");
             var monitoring = new MonitoringStack()) {
            monitoring.start(directory, Map.of("CAMPAIGN", app.getWebServer().getPort()));
            awaitQuarantine(http, monitoring, 0, 0, TIMEOUT);
            long trendStart = Instant.now().getEpochSecond();
            var db = app.getBean(JdbcTemplate.class);
            UUID first = publishSingleCampaign(http, app, db, "unavailable");
            UUID next = publishSingleCampaign(http, app, db, "healthy");
            var worker = startMockWorker(fake.port(), "unavailable.log");
            Map<String, Object> quarantined;
            try {
                awaitRejection(db, first, 1, 503);
                var member = memberIds(admin);
                assertThat(member).hasSize(1);
                assertUncommitted(admin, 2);
                if (!RETRY_TIMING) advanceRetry(db, first);
                awaitRejection(db, first, 2, 503);
                assertUncommitted(admin, 2);
                assertThat(fake.requested).containsExactly(first, first);
                // Hold the second receipt so offset 1 can be observed independently of offset 2.
                try (var lock = DriverManager.getConnection(mysql.getJdbcUrl(), mysql.getUsername(), mysql.getPassword())) {
                    lock.setAutoCommit(false);
                    try (var statement = lock.prepareStatement("""
                            SELECT batch_no FROM prepared_campaign_batch WHERE campaign_id=? AND batch_no=0 FOR UPDATE
                            """)) {
                        statement.setString(1, next.toString());
                        try (var row = statement.executeQuery()) { assertThat(row.next()).isTrue(); }
                    }
                    if (!RETRY_TIMING) advanceRetry(db, first);
                    await().atMost(WORKER_TIMEOUT).until(() -> committed(admin) == 1 && !fake.accepted.isEmpty());
                    quarantined = savedBatch(db, first);
                    assertQuarantined(quarantined, 503);
                    assertThat(savedBatch(db, next).get("delivery_status")).isEqualTo("PENDING");
                    assertThat(fake.accepted).containsExactly(new ProviderAcceptance(next, MESSAGE));
                    lock.rollback();
                }
                await().atMost(TIMEOUT).until(() -> committed(admin) == 2);
                assertThat(memberIds(admin)).isEqualTo(member);
                assertFollowUp(db, fake, first, next);
                assertThat(endOffset(admin)).isEqualTo(2);
                System.out.printf("FCM_QUARANTINE_DB quarantined_at=%s end=%d committed=%d%n",
                        db.queryForObject("SELECT fcm_quarantined_at FROM prepared_campaign_batch WHERE campaign_id=?",
                                LocalDateTime.class, first.toString()).toInstant(ZoneOffset.UTC),
                        endOffset(admin), committed(admin));
                awaitQuarantine(http, monitoring, 1, 1, TIMEOUT);
                var selectable = JSON.readTree(get(http, app, QUARANTINES).body());
                assertThat(selectable.findValuesAsText("campaignId")).containsExactly(first.toString());
                assertThat(selectable.get(0).get("eligible").asBoolean()).isTrue();
                if (RETRY_TIMING) {
                    assertThat(fake.intervalMillis(1)).isGreaterThanOrEqualTo(10_000);
                    assertThat(fake.intervalMillis(2)).isGreaterThanOrEqualTo(20_000);
                }
            } finally {
                stopWorker(worker);
            }
            // Let the rolling minute expire without deleting the retained row or changing its timestamp.
            awaitQuarantine(http, monitoring, 1, 0, Duration.ofSeconds(90));
            publishReplay(first);
            publishReplay(next);
            var restarted = startMockWorker(fake.port(), "quarantine-replay.log");
            try {
                await().atMost(WORKER_TIMEOUT).until(() -> committed(admin) == 4);
                assertThat(endOffset(admin)).isEqualTo(4);
                assertThat(savedBatch(db, first)).isEqualTo(quarantined);
                assertFollowUp(db, fake, first, next);
                awaitQuarantine(http, monitoring, 1, 0, TIMEOUT);
                assertQuarantineTrend(http, monitoring, trendStart);
                System.out.printf("FCM_QUARANTINE real_wait=%b intervals_ms=%d,%d calls=%d accepted=%d "
                                + "same_member=true commits=none,1,2 replay_end=%d replay_committed=%d%n",
                        RETRY_TIMING, fake.intervalMillis(1), fake.intervalMillis(2), fake.calls.size(),
                        fake.accepted.size(), endOffset(admin), committed(admin));
            } finally {
                stopWorker(restarted);
            }
        }
    }

    @Test
    void failedQuarantineKeepsOffsetAndRestartFinishesItWithoutAnotherPost() throws Exception {
        try (var fake = new RejectingFcm(429, 3, true);
             var http = HttpClient.newHttpClient();
             var admin = Admin.create(Map.of("bootstrap.servers", kafka.getBootstrapServers()));
             var app = start("FCM", fake.port(), "--app.async.worker-enabled=false")) {
            var db = app.getBean(JdbcTemplate.class);
            UUID first = publishSingleCampaign(http, app, db, "rate-limited");
            UUID next = publishSingleCampaign(http, app, db, "healthy");
            mysqlRootStatement("""
                    CREATE TRIGGER reject_quarantine BEFORE UPDATE ON prepared_campaign_batch FOR EACH ROW
                    BEGIN
                        IF NEW.fcm_quarantined_at IS NOT NULL THEN
                            SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'Test rejected quarantine write';
                        END IF;
                    END
                    """);
            var worker = startWorker(fake.port(), "quarantine-failure.log", MOCK_QUEUE);
            try {
                for (int attempt = 1; attempt <= 2; attempt++) {
                    awaitRejection(db, first, attempt, 429);
                    assertUncommitted(admin, 2);
                    advanceRetry(db, first);
                }
                awaitWorkerLog(worker, "quarantine-failure.log", "Test rejected quarantine write");
                await().atMost(TIMEOUT).until(() -> memberIds(admin).isEmpty());
                var rejected = savedBatch(db, first);
                assertThat(rejected.get("delivery_status")).isEqualTo("REJECTED");
                assertThat(rejected.get("fcm_rejections")).isEqualTo(3);
                assertThat(rejected.get("fcm_quarantined_at")).isNull();
                assertThat(savedBatch(db, next).get("delivery_status")).isEqualTo("PENDING");
                assertThat(fake.requested).containsExactly(first, first, first);
                assertThat(fake.accepted).isEmpty();
                assertUncommitted(admin, 2);
            } finally {
                stopWorker(worker);
                mysqlRootStatement("DROP TRIGGER reject_quarantine");
            }
            var restarted = startWorker(fake.port(), "quarantine-recovered.log", MOCK_QUEUE);
            try {
                await().atMost(WORKER_TIMEOUT).until(() -> committed(admin) == 2);
                assertQuarantined(savedBatch(db, first), 429);
                assertFollowUp(db, fake, first, next);
                assertThat(endOffset(admin)).isEqualTo(2);
                System.out.printf("FCM_QUARANTINE_RECOVERY before=REJECTED,PENDING committed_before=none "
                                + "after=QUARANTINED,ACCEPTED calls=%d accepted=%d end=%d committed=%d%n",
                        fake.calls.size(), fake.accepted.size(), endOffset(admin), committed(admin));
            } finally {
                stopWorker(restarted);
            }
        }
    }

    private static void assertQuarantined(Map<String, Object> row, int status) {
        assertThat(row.get("delivery_status")).isEqualTo("QUARANTINED");
        assertThat(row.get("fcm_quarantined_at")).isNotNull();
        assertThat(row.get("fcm_rejections")).isEqualTo(3);
        assertThat(row.get("fcm_last_rejection")).isEqualTo(status);
        assertThat(row.get("fcm_retry_at")).isNull();
        assertThat(row.get("fcm_acceptance_unknown_at")).isNull();
        assertThat(row.get("accepted_at")).isNull();
        assertThat(row.get("receipt")).isNull();
    }

    private void assertFollowUp(JdbcTemplate db, RejectingFcm fake, UUID first, UUID next) throws IOException {
        assertThat(claimedAttempts(db, first)).containsExactly(1, 2, 3);
        assertThat(claimedAttempts(db, next)).containsExactly(1);
        assertThat(fake.requested).containsExactly(first, first, first, next);
        assertThat(fake.accepted).containsExactly(new ProviderAcceptance(next, MESSAGE));
        var stored = savedBatch(db, next);
        assertThat(stored.get("delivery_status")).isEqualTo("ACCEPTED");
        assertThat(stored.get("fcm_quarantined_at")).isNull();
        assertThat(JSON.readTree((byte[]) stored.get("receipt"))).isEqualTo(
                JSON.valueToTree(Map.of("notificationId", next.toString(), "providerMessageId", MESSAGE)));
        assertThat(directory.resolve("sent." + first + ".retry-2")).hasContent(first.toString());
        assertThat(directory.resolve("sent." + first + ".receipt.json")).doesNotExist();
        assertThat(directory.resolve("sent." + next + ".receipt.json")).exists();
    }

    @Test
    void lostFinalAttemptIsNotAThirdRejectionAndBlocksTheFollowingRecord() throws Exception {
        try (var fake = new RejectingFcm(503, 2, false);
             var http = HttpClient.newHttpClient();
             var admin = Admin.create(Map.of("bootstrap.servers", kafka.getBootstrapServers()));
             var app = start("LOCAL_FCM", fake.port(), "--app.async.worker-enabled=false")) {
            var db = app.getBean(JdbcTemplate.class);
            UUID first = publishSingleCampaign(http, app, db, "lost-final-response");
            UUID next = publishSingleCampaign(http, app, db, "must-wait");
            var worker = startMockWorker(fake.port(), "final-response.log");
            try {
                for (int attempt = 1; attempt <= 2; attempt++) {
                    awaitRejection(db, first, attempt, 503);
                    advanceRetry(db, first);
                }
                awaitWorkerLog(worker, "final-response.log", "waiting for a confirmed receipt");
                assertUncommitted(admin, 2);
            } finally {
                stopWorker(worker);
            }
            var pending = savedBatch(db, first);
            assertUnknownAcceptance(pending);
            assertThat(pending.get("fcm_rejections")).isEqualTo(2);
            assertThatThrownBy(() -> db.update("""
                    UPDATE prepared_campaign_batch SET fcm_quarantined_at=UTC_TIMESTAMP(6)
                    WHERE campaign_id=? AND batch_no=0
                    """, first.toString())).isInstanceOf(DataAccessException.class)
                    .hasStackTraceContaining("chk_prepared_fcm_quarantine");
            assertThat(post(http, app, QUARANTINES + "/" + first + "/redrive", REDRIVE, null).statusCode()).isEqualTo(409);
            assertThat(JSON.readTree(get(http, app, QUARANTINES).body()).size()).isZero();
            var restarted = startMockWorker(fake.port(), "await-final-receipt.log");
            try {
                awaitWorkerLog(restarted, "await-final-receipt.log", "waiting for a confirmed receipt");
                assertThat(savedBatch(db, first)).isEqualTo(pending);
                assertThat(savedBatch(db, next).get("delivery_status")).isEqualTo("PENDING");
                assertThat(fake.requested).containsExactly(first, first, first);
                assertThat(fake.accepted).containsExactly(new ProviderAcceptance(first, MESSAGE));
                assertUncommitted(admin, 2);
                System.out.printf("FCM_QUARANTINE_UNKNOWN state=%s rejections=%d calls=%d accepted=%d end=%d committed=none%n",
                        pending.get("delivery_status"), pending.get("fcm_rejections"), fake.calls.size(),
                        fake.accepted.size(), endOffset(admin));
            } finally {
                stopWorker(restarted);
            }
        }
    }

    @Test
    void restartKeepsRetryDeadlineAndLostRetryResponseCannotSendAgain() throws Exception {
        try (var fake = new RejectingFcm(429, 1, false);
             var http = HttpClient.newHttpClient();
             var admin = Admin.create(Map.of("bootstrap.servers", kafka.getBootstrapServers()));
             var app = start("FCM", fake.port(), "--app.async.worker-enabled=false")) {
            var db = app.getBean(JdbcTemplate.class);
            UUID id = publishSingleCampaign(http, app, db);
            var first = startWorker(fake.port(), "first-rejection.log");
            try {
                awaitWorkerLog(first, "first-rejection.log", "waiting for a scheduled mock retry");
            } finally {
                stopWorker(first);
            }
            var waiting = savedBatch(db, id);
            assertThat(waiting.get("delivery_status")).isEqualTo("RETRY_WAIT");
            assertThat(waiting.get("fcm_retry_at")).isNotNull();
            var restarted = startWorker(fake.port(), "lost-retry.log");
            try {
                awaitWorkerLog(restarted, "lost-retry.log", "waiting for a scheduled mock retry");
                assertThat(savedBatch(db, id)).isEqualTo(waiting);
                assertThat(fake.calls).hasSize(1);
                assertUncommitted(admin);
                advanceRetry(db, id);
                awaitWorkerLog(restarted, "lost-retry.log", "waiting for a confirmed receipt");
            } finally {
                stopWorker(restarted);
            }
            var unresolved = savedBatch(db, id);
            assertUnknownAcceptance(unresolved);
            assertThat(unresolved.get("fcm_retry_at")).isNull();
            assertThat(directory.resolve("sent.retry-1")).hasContent(id.toString());
            runWorkerUntilPaused(fake.port(), admin, "unresolved-retry.log");
            assertThat(savedBatch(db, id)).isEqualTo(unresolved);
            assertThat(fake.calls).hasSize(2);
            assertThat(fake.accepted).containsExactly(new ProviderAcceptance(id, MESSAGE));
            assertUncommitted(admin);
            System.out.printf("FCM_RETRY_LOST calls=%d accepted=%d state=%s end=%d committed=none%n",
                    fake.calls.size(), fake.accepted.size(), unresolved.get("delivery_status"), endOffset(admin));
        }
    }

    private static void awaitRejection(JdbcTemplate db, UUID id, int count, int status) {
        await().atMost(WORKER_TIMEOUT).untilAsserted(() -> {
            var batch = savedBatch(db, id);
            assertThat(batch.get("delivery_status")).isEqualTo("RETRY_WAIT");
            assertThat(batch.get("fcm_acceptance_unknown_at")).isNull();
            assertThat(batch.get("fcm_rejections")).isEqualTo(count);
            assertThat(batch.get("fcm_last_rejection")).isEqualTo(status);
            assertThat(batch.get("fcm_retry_at")).isNotNull();
        });
    }

    @Test
    void redriveSelectsOneOfTwoQuarantinesAndReplaysItsAuditAfterRestart() throws Exception {
        try (var fake = new RejectingFcm(503, 6, true);
             var http = HttpClient.newHttpClient();
             var admin = Admin.create(Map.of("bootstrap.servers", kafka.getBootstrapServers()));
             var app = start("LOCAL_FCM", fake.port(), "--app.async.worker-enabled=false")) {
            var db = app.getBean(JdbcTemplate.class);
            UUID first = publishSingleCampaign(http, app, db, "leave-quarantined");
            UUID selected = publishSingleCampaign(http, app, db, "selected");
            String path = QUARANTINES + "/" + selected + "/redrive";
            assertThat(post(http, app, path, REDRIVE, null).statusCode()).isEqualTo(409);
            assertThat(get(http, app, QUARANTINES + "/" + selected).statusCode()).isEqualTo(404);
            var worker = startMockWorker(fake.port(), "two-quarantines.log");
            try {
                exhaustRejections(db, first, 503);
                exhaustRejections(db, selected, 503);
                await().atMost(TIMEOUT).until(() -> committed(admin) == 2);
            } finally {
                stopWorker(worker);
            }
            var unchanged = savedBatch(db, first);
            var source = savedBatch(db, selected);
            assertQuarantined(unchanged, 503);
            assertQuarantined(source, 503);
            var response = get(http, app, QUARANTINES);
            assertThat(response.statusCode()).isEqualTo(200);
            assertThat(response.body()).doesNotContain("Synthetic", "title", "token", "receipt", "payload");
            var list = JSON.readTree(response.body());
            assertThat(list.size()).isEqualTo(2);
            assertThat(list.findValuesAsText("campaignId")).containsExactlyInAnyOrder(first.toString(), selected.toString());
            for (var entry : list) {
                assertThat(entry.path("eligible").asBoolean()).isTrue();
                assertThat(entry.path("lastHttpStatus").asInt()).isEqualTo(503);
                assertThat(entry.path("rejections").asInt()).isEqualTo(3);
            }
            var after = get(http, app, QUARANTINES + "?after=" + list.get(0).get("campaignId").asText());
            assertThat(JSON.readTree(after.body()).findValuesAsText("campaignId"))
                    .containsExactly(list.get(1).get("campaignId").asText());
            assertThat(post(http, app, path, REDRIVE.replace("true", "false"), null).statusCode()).isEqualTo(400);
            assertThat(post(http, app, path, "{}", null).statusCode()).isEqualTo(400);

            mysqlRootStatement("""
                    CREATE TRIGGER reject_redrive BEFORE INSERT ON prepared_fcm_redrive FOR EACH ROW
                    SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'Test rejected redrive audit'
                    """);
            try {
                var rejected = post(http, app, path, REDRIVE, null);
                assertThat(rejected.statusCode()).isEqualTo(503);
                assertThat(rejected.body()).doesNotContain("Test rejected redrive audit");
                assertThat(db.queryForObject("SELECT COUNT(*) FROM campaign", Integer.class)).isEqualTo(2);
                assertThat(db.queryForObject("SELECT COUNT(*) FROM prepared_campaign_batch", Integer.class)).isEqualTo(2);
                assertThat(db.queryForObject("SELECT COUNT(*) FROM prepared_fcm_redrive", Integer.class)).isZero();
                assertThat(endOffset(admin)).isEqualTo(2);
            } finally {
                mysqlRootStatement("DROP TRIGGER reject_redrive");
            }

            JsonNode audit = simultaneousRedrive(http, app, path);
            UUID target = UUID.fromString(audit.get("targetCampaignId").asText());
            assertThat(target).isNotIn(first, selected);
            assertThat(audit.get("sourceCampaignId").asText()).isEqualTo(selected.toString());
            assertThat(audit.get("reason").asText()).isEqualTo("PROVIDER_RECOVERED");
            assertThat(audit.get("acknowledgedPossibleDuplicate").asBoolean()).isTrue();
            assertThat(audit.get("requestedAt").asText()).isNotBlank();
            assertThat(post(http, app, path, REDRIVE.replace("PROVIDER_RECOVERED", "MANUAL_REVIEW"), null)
                    .statusCode()).isEqualTo(409);
            assertThat(db.queryForObject("SELECT COUNT(*) FROM prepared_fcm_redrive", Integer.class)).isOne();
            assertThat(db.queryForObject("SELECT COUNT(*) FROM campaign", Integer.class)).isEqualTo(3);
            await().atMost(TIMEOUT).until(() -> endOffset(admin) == 3);
            assertThat(committed(admin)).isEqualTo(2);
            assertThat(fake.requested).containsExactly(first, first, first, selected, selected, selected);

            // Same Kafka group, but a worker without the mock binding must stop before creating any marker.
            runWorkerUntilStopped(fake.port(), admin, "wrong-binding.log", "No released prepared campaign batch");
            assertThat(directory.resolve("sent")).doesNotExist();
            assertThat(fake.calls).hasSize(6);
            assertThat(committed(admin)).isEqualTo(2);
            assertThat(savedBatch(db, target).get("delivery_status")).isEqualTo("PENDING");
            var redriver = startMockWorker(fake.port(), "redrive-accept.log");
            try {
                await().atMost(WORKER_TIMEOUT).until(() -> committed(admin) == 3);
                assertThat(fake.accepted).containsExactly(new ProviderAcceptance(target, MESSAGE));
                assertThat(JSON.readTree((byte[]) savedBatch(db, target).get("receipt"))).isEqualTo(
                        JSON.valueToTree(Map.of("notificationId", target.toString(), "providerMessageId", MESSAGE)));
                assertThat(directory.resolve("sent." + target + ".receipt.json")).exists();
                assertThat(post(http, app, QUARANTINES + "/" + target + "/redrive", REDRIVE, null)
                        .statusCode()).isEqualTo(409);
            } finally {
                stopWorker(redriver);
            }

            publishReplay(selected);
            publishReplay(target);
            var restarted = startMockWorker(fake.port(), "redrive-replay.log");
            try {
                await().atMost(WORKER_TIMEOUT).until(() -> committed(admin) == 5);
                var replay = post(http, app, path, REDRIVE, null);
                assertThat(replay.statusCode()).isEqualTo(200);
                assertThat(JSON.readTree(replay.body())).isEqualTo(audit);
                JsonNode detail = JSON.readTree(get(http, app, QUARANTINES + "/" + selected).body());
                assertThat(detail.get("eligible").asBoolean()).isFalse();
                assertThat(detail.get("redrive")).isEqualTo(audit);
                assertThat(detail.get("targetStatus").asText()).isEqualTo("ACCEPTED");
                assertThat(JSON.readTree(get(http, app, QUARANTINES + "/" + first).body()).get("eligible")
                        .asBoolean()).isTrue();
                assertThat(savedBatch(db, first)).isEqualTo(unchanged);
                assertThat(savedBatch(db, selected)).isEqualTo(source);
                assertThat(fake.calls).hasSize(7);
                assertThat(fake.accepted).containsExactly(new ProviderAcceptance(target, MESSAGE));
                assertThat(endOffset(admin)).isEqualTo(5);
                System.out.printf("FCM_REDRIVE quarantined=%d rollback=true concurrent=202,200 wrong_worker_commit=2 "
                                + "calls=%d accepted=%d end=%d committed=%d%n",
                        list.size(), fake.calls.size(), fake.accepted.size(), endOffset(admin), committed(admin));
            } finally {
                stopWorker(restarted);
            }
        }
    }

    @Test
    void redriveLostResponseWaitsAcrossRestartUntilTheConfirmedReceiptClearsTheAlert() throws Exception {
        // The mock records its fourth request as accepted, then closes the connection without responding.
        try (var fake = new RejectingFcm(503, 3, false);
             var http = HttpClient.newHttpClient();
             var admin = Admin.create(Map.of("bootstrap.servers", kafka.getBootstrapServers()));
             var app = start("LOCAL_FCM", fake.port(), "--app.async.worker-enabled=false");
             var monitoring = new MonitoringStack()) {
            monitoring.start(directory, Map.of("CAMPAIGN", app.getWebServer().getPort()));
            awaitQuarantine(http, monitoring, 0, 0, TIMEOUT);
            var db = app.getBean(JdbcTemplate.class);
            UUID source = publishSingleCampaign(http, app, db, "redrive-lost-response");
            String path = QUARANTINES + "/" + source;
            Map<String, Object> quarantined;
            Map<String, Object> unknown;
            JsonNode audit;
            UUID target;
            var worker = startMockWorker(fake.port(), "redrive-lost.log");
            try {
                if (!RETRY_TIMING) exhaustRejections(db, source, 503);
                await().atMost(WORKER_TIMEOUT).until(() -> committed(admin) == 1);
                quarantined = savedBatch(db, source);
                assertQuarantined(quarantined, 503);
                awaitQuarantine(http, monitoring, 1, 1, TIMEOUT);
                assertThat(endOffset(admin)).isOne();
                assertThat(fake.requested).containsExactly(source, source, source);
                assertThat(fake.accepted).isEmpty();
                System.out.printf("FCM_REDRIVE_LOST phase=quarantine real_wait=%b intervals_ms=%d,%d "
                                + "calls=%d accepted=%d end=%d committed=%d%n",
                        RETRY_TIMING, fake.intervalMillis(1), fake.intervalMillis(2), fake.calls.size(),
                        fake.accepted.size(), endOffset(admin), committed(admin));

                var response = post(http, app, path + "/redrive", REDRIVE, null);
                assertThat(response.statusCode()).isEqualTo(202);
                audit = JSON.readTree(response.body());
                target = UUID.fromString(audit.required("targetCampaignId").asText());
                assertThat(target).isNotEqualTo(source);
                awaitWorkerLog(worker, "redrive-lost.log", "waiting for a confirmed receipt");
                unknown = savedBatch(db, target);
                assertUnknownAcceptance(unknown);
                assertThat(unknown.get("fcm_rejections")).isEqualTo(0);
                assertThat(directory.resolve("sent." + target)).hasContent(target.toString());
                assertThat(directory.resolve("sent." + target + ".receipt.json")).doesNotExist();
                awaitFcmAlerts(http, monitoring, "inactive", 1, 1, 1, TIMEOUT);
                assertRedriveProgress(admin, fake, source, target, "before_restart", 1);
            } finally {
                stopWorker(worker);
            }

            var restarted = startMockWorker(fake.port(), "redrive-wait.log");
            try {
                awaitWorkerLog(restarted, "redrive-wait.log", "waiting for a confirmed receipt");
                var members = memberIds(admin);
                assertThat(members).hasSize(1);
                assertThat(savedBatch(db, target)).isEqualTo(unknown);
                assertRedriveProgress(admin, fake, source, target, "after_restart", 1);
                var replay = post(http, app, path + "/redrive", REDRIVE, null);
                assertThat(replay.statusCode()).isEqualTo(200);
                assertThat(JSON.readTree(replay.body())).isEqualTo(audit);
                assertThat(post(http, app, QUARANTINES + "/" + target + "/redrive", REDRIVE, null)
                        .statusCode()).isEqualTo(409);
                var detail = JSON.readTree(get(http, app, path).body());
                assertThat(detail.required("eligible").asBoolean()).isFalse();
                assertThat(detail.required("targetStatus").asText()).isEqualTo("ACCEPTANCE_UNKNOWN");

                // The source ages out of the recent-quarantine window while its replacement is still pending.
                awaitFcmAlerts(http, monitoring, "firing", 1, 1, 0, Duration.ofSeconds(90));
                assertThat(savedBatch(db, target)).isEqualTo(unknown);
                assertThat(savedBatch(db, source)).isEqualTo(quarantined);
                assertRedriveProgress(admin, fake, source, target, "before_receipt", 1);
                var evidence = fake.accepted.element();
                runReconciliation(PROJECT, target, evidence.notificationId(), evidence.messageName(), 0, "RECORDED");
                Instant recorded = Instant.now();
                assertReconciledReceipt(savedBatch(db, target), unknown, evidence);
                await().atMost(TIMEOUT).until(() -> committed(admin) == 2);
                awaitFcmAlerts(http, monitoring, "inactive", 0, 1, 0, TIMEOUT);
                assertThat(restarted.isAlive()).isTrue();
                assertThat(memberIds(admin)).isEqualTo(members);
                assertThat(savedBatch(db, source)).isEqualTo(quarantined);
                assertThat(JSON.readTree(get(http, app, path).body()).required("targetStatus").asText())
                        .isEqualTo("ACCEPTED");
                assertThat(db.queryForObject("SELECT COUNT(*) FROM prepared_fcm_redrive", Integer.class)).isOne();
                assertThat(db.queryForObject("SELECT COUNT(*) FROM campaign", Integer.class)).isEqualTo(2);
                assertRedriveProgress(admin, fake, source, target, "after_receipt", 2);
                System.out.printf("FCM_REDRIVE_LOST recorded_at=%s same_member=true replay=200 child_redrive=409%n",
                        recorded);
            } finally {
                stopWorker(restarted);
            }
        }
    }

    private static void assertRedriveProgress(Admin admin, RejectingFcm fake, UUID source, UUID target,
                                              String phase, long expectedCommit) throws Exception {
        long end = endOffset(admin);
        long offset = committed(admin);
        assertThat(end).isEqualTo(2);
        assertThat(offset).isEqualTo(expectedCommit);
        assertThat(fake.calls).hasSize(4);
        assertThat(fake.requested).containsExactly(source, source, source, target);
        assertThat(fake.accepted).containsExactly(new ProviderAcceptance(target, MESSAGE));
        System.out.printf("FCM_REDRIVE_LOST phase=%s calls=%d accepted=%d end=%d committed=%d%n",
                phase, fake.calls.size(), fake.accepted.size(), end, offset);
    }

    private static JsonNode simultaneousRedrive(HttpClient http, ServletWebServerApplicationContext app, String path)
            throws Exception {
        var barrier = new CyclicBarrier(2);
        try (var executor = Executors.newFixedThreadPool(2)) {
            Callable<HttpResponse<String>> submit = () -> {
                barrier.await(5, TimeUnit.SECONDS);
                return post(http, app, path, REDRIVE, null);
            };
            var left = executor.submit(submit);
            var right = executor.submit(submit);
            var a = left.get(10, TimeUnit.SECONDS);
            var b = right.get(10, TimeUnit.SECONDS);
            assertThat(List.of(a.statusCode(), b.statusCode())).containsExactlyInAnyOrder(202, 200);
            var result = JSON.readTree(a.body());
            assertThat(JSON.readTree(b.body())).isEqualTo(result);
            assertThat(a.headers().firstValue("Location")).contains("/campaigns/" + result.get("targetCampaignId").asText());
            return result;
        }
    }

    private static void exhaustRejections(JdbcTemplate db, UUID id, int status) {
        for (int attempt = 1; attempt <= 2; attempt++) {
            awaitRejection(db, id, attempt, status);
            advanceRetry(db, id);
        }
        await().atMost(TIMEOUT).untilAsserted(() -> assertQuarantined(savedBatch(db, id), status));
    }

    @Test
    void redriveBudgetEndsWhenTheReplacementIsAlsoQuarantined() throws Exception {
        try (var fake = new RejectingFcm(429, 6, true);
             var http = HttpClient.newHttpClient();
             var admin = Admin.create(Map.of("bootstrap.servers", kafka.getBootstrapServers()));
             var app = start("LOCAL_FCM", fake.port())) {
            var db = app.getBean(JdbcTemplate.class);
            UUID source = publishSingleCampaign(http, app, db, "redrive-limit");
            exhaustRejections(db, source, 429);
            var response = post(http, app, QUARANTINES + "/" + source + "/redrive", REDRIVE, null);
            assertThat(response.statusCode()).isEqualTo(202);
            UUID target = UUID.fromString(JSON.readTree(response.body()).get("targetCampaignId").asText());
            exhaustRejections(db, target, 429);
            await().atMost(TIMEOUT).until(() -> committed(admin) == 2);
            var detail = JSON.readTree(get(http, app, QUARANTINES + "/" + target).body());
            assertThat(detail.get("eligible").asBoolean()).isFalse();
            assertThat(detail.get("parentCampaignId").asText()).isEqualTo(source.toString());
            assertThat(post(http, app, QUARANTINES + "/" + target + "/redrive", REDRIVE, null)
                    .statusCode()).isEqualTo(409);
            assertThat(db.queryForObject("SELECT COUNT(*) FROM prepared_fcm_redrive", Integer.class)).isOne();
            assertThat(fake.requested).containsExactly(source, source, source, target, target, target);
            assertThat(fake.accepted).isEmpty();
            assertThat(endOffset(admin)).isEqualTo(2);
            System.out.printf("FCM_REDRIVE_LIMIT calls=%d accepted=%d end=%d committed=%d child_redrive=409%n",
                    fake.calls.size(), fake.accepted.size(), endOffset(admin), committed(admin));
        }
    }

    private static void advanceRetry(JdbcTemplate db, UUID id) {
        assertThat(db.update("""
                UPDATE prepared_campaign_batch SET fcm_retry_at=UTC_TIMESTAMP(6)
                WHERE campaign_id=? AND delivery_status='RETRY_WAIT'
                """, id.toString())).isOne();
    }

    private static final class RejectingFcm implements AutoCloseable {
        private final HttpServer server;
        private final Queue<Long> calls = new ConcurrentLinkedQueue<>();
        private final Queue<UUID> requested = new ConcurrentLinkedQueue<>();
        private final Queue<ProviderAcceptance> accepted = new ConcurrentLinkedQueue<>();

        RejectingFcm(int status, int refusals, boolean reply) throws IOException {
            server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            server.createContext("/send", exchange -> {
                try (exchange) {
                    calls.add(System.nanoTime());
                    var payload = JSON.readTree(exchange.getRequestBody());
                    UUID id = UUID.fromString(payload.at("/message/data/smokeId").asText());
                    requested.add(id);
                    boolean outage = RETRY_TIMING && refusals == 1 && reply
                            && System.nanoTime() - calls.element() < TimeUnit.SECONDS.toNanos(60);
                    if (calls.size() <= refusals || outage) {
                        if (refusals == 1) exchange.getResponseHeaders().set("Retry-After", "60");
                        var body = JSON.writeValueAsBytes(Map.of("error", Map.of("code", status,
                                "status", status == 429 ? "RESOURCE_EXHAUSTED" : "UNAVAILABLE")));
                        exchange.getResponseHeaders().set("Content-Type", "application/json");
                        exchange.sendResponseHeaders(status, body.length);
                        exchange.getResponseBody().write(body);
                        return;
                    }
                    var acceptance = new ProviderAcceptance(id, MESSAGE);
                    accepted.add(acceptance);
                    if (reply) {
                        var body = JSON.writeValueAsBytes(Map.of("name", acceptance.messageName()));
                        exchange.sendResponseHeaders(200, body.length);
                        exchange.getResponseBody().write(body);
                    }
                }
            });
            server.start();
        }

        int port() { return server.getAddress().getPort(); }

        long intervalMillis(int attempt) {
            var times = List.copyOf(calls);
            return TimeUnit.NANOSECONDS.toMillis(times.get(attempt) - times.get(attempt - 1));
        }

        @Override public void close() { server.stop(0); }
    }

    @Test
    void lostFcmResponseRemainsUnknownAfterWorkerProcessRestart() throws Exception {
        var httpCalls = new AtomicInteger();
        var accepted = new ConcurrentLinkedQueue<ProviderAcceptance>();
        var fake = startFakeFcm(httpCalls, accepted, false);
        int fakePort = fake.getAddress().getPort();
        try (var http = HttpClient.newHttpClient();
             var admin = Admin.create(Map.of("bootstrap.servers", kafka.getBootstrapServers()));
             var api = start("FCM", fakePort, "--app.async.worker-enabled=false")) {
            var db = api.getBean(JdbcTemplate.class);
            UUID id = publishSingleCampaign(http, api, db);
            assertThat(httpCalls.get()).isZero();

            runWorkerUntilPaused(fakePort, admin, "first-worker.log");
            assertThat(httpCalls.get()).isEqualTo(1);
            assertThat(accepted).containsExactly(new ProviderAcceptance(id, MESSAGE));
            assertThat(directory.resolve("sent")).hasContent(id.toString());
            var first = savedBatch(db, id);
            assertUnknownAcceptance(first);
            assertUncommitted(admin);

            runWorkerUntilPaused(fakePort, admin, "restarted-worker.log");
            assertThat(httpCalls.get()).isEqualTo(1);
            assertThat(accepted).containsExactly(new ProviderAcceptance(id, MESSAGE));
            assertThat(directory.resolve("sent")).hasContent(id.toString());
            assertThat(savedBatch(db, id)).isEqualTo(first);
            assertThat(directory.resolve("sent.receipt.json")).doesNotExist();
            assertUncommitted(admin);
        } finally {
            fake.stop(0);
        }
    }

    @Test
    void confirmedReceiptResumesTheSameConsumerWithoutAnotherSend() throws Exception {
        var httpCalls = new AtomicInteger();
        var accepted = new ConcurrentLinkedQueue<ProviderAcceptance>();
        var fake = startFakeFcm(httpCalls, accepted, false);
        int fakePort = fake.getAddress().getPort();
        try (var http = HttpClient.newHttpClient();
             var admin = Admin.create(Map.of("bootstrap.servers", kafka.getBootstrapServers()));
             var api = start("FCM", fakePort, "--app.async.worker-enabled=false")) {
            var db = api.getBean(JdbcTemplate.class);
            UUID pending = create(http, api, 1, "fcm-unstarted");
            Process worker = startWorker(fakePort, "automatic-reconciliation-worker.log");
            try {
                List<String> originalMembers = await().ignoreExceptions().atMost(WORKER_TIMEOUT)
                        .until(() -> memberIds(admin), members -> members.size() == 1);
                UUID id = publishSingleCampaign(http, api, db);
                publishReplay(id);
                await().atMost(TIMEOUT).untilAsserted(() -> assertUnknownAcceptance(savedBatch(db, id)));
                var unknown = savedBatch(db, id);
                assertThat(accepted).hasSize(1);
                ProviderAcceptance evidence = accepted.element();
                assertThat(evidence.notificationId()).isEqualTo(id);

                runReconciliation(PROJECT, id, pending, evidence.messageName(), 1, "INVALID_INPUT");
                runReconciliation("other-fcm-project", id, id, evidence.messageName(), 1, "INVALID_INPUT");
                runReconciliation(PROJECT, pending, pending, evidence.messageName(), 1, "NO_UNCONFIRMED_BATCH");
                assertThat(savedBatch(db, pending).get("delivery_status")).isEqualTo("PENDING");
                assertThat(savedBatch(db, id)).isEqualTo(unknown);
                await().during(Duration.ofSeconds(3)).atMost(TIMEOUT).untilAsserted(() -> assertUncommitted(admin, 2));
                var membersWhileUnknown = memberIds(admin);

                runReconciliation(PROJECT, id, id, evidence.messageName(), 0, "RECORDED");
                var reconciled = savedBatch(db, id);
                var receipt = assertReconciledReceipt(reconciled, unknown, evidence);

                await().alias("the original consumer commits both records after receipt registration")
                        .atMost(TIMEOUT).until(() -> committed(admin) == 2);
                assertThat(endOffset(admin)).isEqualTo(2);
                assertThat(membersWhileUnknown).isEqualTo(originalMembers);
                assertThat(memberIds(admin)).isEqualTo(originalMembers);
                assertThat(worker.isAlive()).isTrue();

                runReconciliation(PROJECT, id, id, evidence.messageName(), 0, "ALREADY_RECORDED");
                runReconciliation(PROJECT, id, id, evidence.messageName() + "-different", 1, "CONFLICTING_RECEIPT");
                var completed = savedBatch(db, id);
                assertThat(completed.get("accepted_at")).isEqualTo(reconciled.get("accepted_at"));
                assertThat(completed.get("fcm_acceptance_unknown_at")).isEqualTo(unknown.get("fcm_acceptance_unknown_at"));
                assertThat(JSON.readTree((byte[]) completed.get("receipt"))).isEqualTo(receipt);
                assertThat(committed(admin)).isEqualTo(2);
                assertThat(httpCalls.get()).isEqualTo(1);
                assertThat(accepted).containsExactly(evidence);
            } finally {
                stopWorker(worker);
            }
        } finally {
            fake.stop(0);
        }
    }

    @Test
    void failedSharedClaimStopsBeforeHttpAndLeavesTheAttemptAvailableToAnotherHost() throws Exception {
        var httpCalls = new AtomicInteger();
        var accepted = new ConcurrentLinkedQueue<ProviderAcceptance>();
        var fake = startFakeFcm(httpCalls, accepted, true);
        int fakePort = fake.getAddress().getPort();
        try (var http = HttpClient.newHttpClient();
             var admin = Admin.create(Map.of("bootstrap.servers", kafka.getBootstrapServers()));
             var api = start("FCM", fakePort, "--app.async.worker-enabled=false")) {
            var db = api.getBean(JdbcTemplate.class);
            UUID id = publishSingleCampaign(http, api, db);
            mysqlRootStatement("""
                    CREATE TRIGGER reject_send_claim BEFORE INSERT ON prepared_fcm_send_claim FOR EACH ROW
                    SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'Test rejected FCM send claim'
                    """);
            try {
                runWorkerUntilStopped(fakePort, admin, "rejected-claim.log", "Test rejected FCM send claim");
                assertThat(claimedAttempts(db, id)).isEmpty();
                assertThat(savedBatch(db, id).get("delivery_status")).isEqualTo("PENDING");
                assertThat(directory.resolve("sent")).doesNotExist();
                assertThat(httpCalls.get()).isZero();
                assertThat(accepted).isEmpty();
                assertUncommitted(admin);
                System.out.println("FCM_SEND_CLAIM rejected calls=0 accepted=0 end=1 committed=none");
            } finally {
                mysqlRootStatement("DROP TRIGGER reject_send_claim");
            }
            var worker = startWorkerIn(Files.createDirectory(directory.resolve("host-b")), fakePort, "retry-claim.log");
            try {
                await().atMost(WORKER_TIMEOUT).until(() -> committed(admin) == 1);
                assertThat(endOffset(admin)).isEqualTo(1);
                assertThat(savedBatch(db, id).get("delivery_status")).isEqualTo("ACCEPTED");
                assertThat(claimedAttempts(db, id)).containsExactly(1);
                assertThat(httpCalls.get()).isOne();
                assertThat(accepted).containsExactly(new ProviderAcceptance(id, MESSAGE));
                System.out.println("FCM_SEND_CLAIM recovered calls=1 accepted=1 end=1 committed=1");
            } finally {
                stopWorker(worker);
            }
        } finally {
            fake.stop(0);
        }
    }

    @Test
    void restartRecordsUnknownFromTheMarkerWhenMySqlRejectedTheFirstWrite() throws Exception {
        recoverAfterRejectedUnknownWrite(directory);
    }

    @Test
    void newHostWithoutMarkersMustNotResendAfterLostResponseAndFailedUnknownWrite() throws Exception {
        recoverAfterRejectedUnknownWrite(Files.createDirectory(directory.resolve("host-b")));
    }

    private void recoverAfterRejectedUnknownWrite(Path recoveryDirectory) throws Exception {
        var httpCalls = new AtomicInteger();
        var accepted = new ConcurrentLinkedQueue<ProviderAcceptance>();
        var fake = startFakeFcm(httpCalls, accepted, false);
        int fakePort = fake.getAddress().getPort();
        try (var http = HttpClient.newHttpClient();
             var admin = Admin.create(Map.of("bootstrap.servers", kafka.getBootstrapServers()));
             var api = start("FCM", fakePort, "--app.async.worker-enabled=false")) {
            var db = api.getBean(JdbcTemplate.class);
            UUID id = publishSingleCampaign(http, api, db);
            mysqlRootStatement("""
                    CREATE TRIGGER reject_unknown_acceptance BEFORE UPDATE ON prepared_campaign_batch FOR EACH ROW
                    BEGIN
                        IF NEW.fcm_acceptance_unknown_at IS NOT NULL THEN
                            SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'Test rejected first unknown acceptance write';
                        END IF;
                    END
                    """);
            try {
                Process first = startWorker(fakePort, "rejected-write-worker.log");
                try {
                    awaitWorkerLog(first, "rejected-write-worker.log", "Test rejected first unknown acceptance write");
                } finally {
                    first.destroyForcibly();
                    assertThat(first.waitFor(10, TimeUnit.SECONDS)).isTrue();
                }
                var pending = savedBatch(db, id);
                assertThat(pending.get("delivery_status")).isEqualTo("PENDING");
                assertThat(pending.get("fcm_acceptance_unknown_at")).isNull();
                assertThat(pending.get("receipt")).isNull();
                assertThat(directory.resolve("sent")).hasContent(id.toString());
                assertThat(httpCalls.get()).isEqualTo(1);
                assertThat(accepted).containsExactly(new ProviderAcceptance(id, MESSAGE));
                assertUncommitted(admin);
            } finally {
                mysqlRootStatement("DROP TRIGGER reject_unknown_acceptance");
            }

            boolean separate = !directory.equals(recoveryDirectory);
            Path marker = recoveryDirectory.resolve("sent");
            if (separate) assertThat(recoveryDirectory).isEmptyDirectory();
            Process recovery = startWorkerIn(recoveryDirectory, fakePort, "recovered-write-worker.log");
            try {
                awaitWorkerLog(recovery, "recovered-write-worker.log", "waiting for a confirmed receipt");
                var unknown = savedBatch(db, id);
                assertUnknownAcceptance(unknown);
                assertUncommitted(admin);
                var members = memberIds(admin);
                assertThat(members).hasSize(1);
                System.out.printf("FCM_HANDOFF separate=%s state=%s calls=%d accepted=%d marker=%s end=%d committed=none%n",
                        separate, unknown.get("delivery_status"), httpCalls.get(), accepted.size(),
                        Files.exists(marker), endOffset(admin));
                assertThat(httpCalls.get()).isEqualTo(1);
                assertThat(accepted).containsExactly(new ProviderAcceptance(id, MESSAGE));
                if (separate) assertThat(marker).doesNotExist();

                var evidence = accepted.element();
                runReconciliation(PROJECT, id, evidence.notificationId(), evidence.messageName(), 0, "RECORDED");
                await().atMost(TIMEOUT).until(() -> committed(admin) == 1);
                assertReconciledReceipt(savedBatch(db, id), unknown, evidence);
                assertThat(memberIds(admin)).isEqualTo(members);
                assertThat(endOffset(admin)).isEqualTo(1);
                assertThat(httpCalls.get()).isEqualTo(1);
                assertThat(accepted).containsExactly(evidence);
                System.out.printf("FCM_HANDOFF separate=%s state=ACCEPTED calls=%d accepted=%d end=%d committed=%d%n",
                        separate, httpCalls.get(), accepted.size(), endOffset(admin), committed(admin));
            } finally {
                stopWorker(recovery);
            }
        } finally {
            fake.stop(0);
        }
    }

    private record ProviderAcceptance(UUID notificationId, String messageName) { }

    private record AcceptanceMetrics(double count, double oldestWaitSeconds) {
        boolean isEmpty() {
            return count == 0 && oldestWaitSeconds == 0;
        }
    }

    private static AcceptanceMetrics acceptanceMetrics(HttpClient http, ServletWebServerApplicationContext app)
            throws Exception {
        URI uri = URI.create("http://127.0.0.1:" + app.getWebServer().getPort() + "/actuator/prometheus");
        var request = HttpRequest.newBuilder(uri).timeout(Duration.ofSeconds(5)).GET().build();
        var response = http.send(request, HttpResponse.BodyHandlers.ofString());
        assertThat(response.statusCode()).isEqualTo(200);
        String count = "notification_prepared_fcm_acceptance_unknown";
        return new AcceptanceMetrics(prometheusSample(response.body(), count),
                prometheusSample(response.body(), count + "_oldest_wait_seconds"));
    }

    private static double prometheusSample(String body, String metric) {
        String prefix = metric + " ";
        return body.lines().filter(line -> line.startsWith(prefix))
                .mapToDouble(line -> Double.parseDouble(line.substring(prefix.length())))
                .findFirst().orElseThrow(() -> new AssertionError("Missing Prometheus sample " + metric));
    }

    private static HttpServer startFakeFcm(AtomicInteger httpCalls, Queue<ProviderAcceptance> accepted,
                                           boolean sendReceipt) throws IOException {
        var fake = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        fake.createContext("/send", exchange -> {
            try (exchange) {
                httpCalls.incrementAndGet();
                var payload = JSON.readTree(exchange.getRequestBody());
                accepted.add(new ProviderAcceptance(UUID.fromString(payload.at("/message/data/smokeId").asText()), MESSAGE));
                if (sendReceipt) {
                    byte[] reply = JSON.writeValueAsBytes(Map.of("name", MESSAGE));
                    exchange.sendResponseHeaders(200, reply.length);
                    exchange.getResponseBody().write(reply);
                }
            }
        });
        fake.start();
        return fake;
    }

    private static UUID publishSingleCampaign(HttpClient http, ServletWebServerApplicationContext api, JdbcTemplate db)
            throws Exception {
        return publishSingleCampaign(http, api, db, "fcm-lost-response");
    }

    private static UUID publishSingleCampaign(HttpClient http, ServletWebServerApplicationContext api, JdbcTemplate db,
                                              String idempotencyKey) throws Exception {
        UUID id = create(http, api, 1, idempotencyKey);
        assertThat(post(http, api, "/campaigns/" + id + "/start", null, null).statusCode()).isEqualTo(202);
        await().atMost(TIMEOUT).until(() -> db.queryForObject("""
                SELECT published_at IS NOT NULL FROM prepared_campaign_batch WHERE campaign_id=? AND batch_no=0
                """, Boolean.class, id.toString()));
        return id;
    }

    private void mysqlRootStatement(String sql) throws SQLException {
        try (var connection = DriverManager.getConnection(mysql.getJdbcUrl(), "root", mysql.getPassword());
             var statement = connection.createStatement()) {
            statement.execute(sql);
        }
    }

    private static boolean waitingForReceiptWrite(JdbcTemplate observer, long blocker) {
        return Boolean.TRUE.equals(observer.queryForObject("""
                SELECT EXISTS (
                    SELECT 1 FROM performance_schema.data_lock_waits w
                    JOIN performance_schema.threads holder ON holder.THREAD_ID=w.BLOCKING_THREAD_ID
                    JOIN performance_schema.threads writer ON writer.THREAD_ID=w.REQUESTING_THREAD_ID
                    WHERE holder.PROCESSLIST_ID=?
                        AND writer.PROCESSLIST_INFO LIKE 'UPDATE prepared_campaign_batch SET receipt=%')
                """, Boolean.class, blocker));
    }

    private static Map<String, Object> savedBatch(JdbcTemplate db, UUID id) {
        return db.queryForMap("""
                SELECT provider_kind, published_at, accepted_at, receipt, fcm_acceptance_unknown_at, delivery_status,
                    fcm_rejections, fcm_last_rejection, fcm_retry_at, fcm_quarantined_at
                FROM prepared_campaign_batch
                WHERE campaign_id=? AND batch_no=0
                """, id.toString());
    }

    private static List<Integer> claimedAttempts(JdbcTemplate db, UUID id) {
        return db.queryForList("""
                SELECT attempt_no FROM prepared_fcm_send_claim WHERE campaign_id=? ORDER BY attempt_no
                """, Integer.class, id.toString());
    }

    private static void assertUnknownAcceptance(Map<String, Object> stored) {
        assertThat(stored.get("published_at")).isNotNull();
        assertThat(stored.get("delivery_status")).isEqualTo("ACCEPTANCE_UNKNOWN");
        assertThat(stored.get("fcm_acceptance_unknown_at")).isNotNull();
        assertThat(stored.get("fcm_quarantined_at")).isNull();
        assertThat(stored.get("accepted_at")).isNull();
        assertThat(stored.get("receipt")).isNull();
    }

    private static JsonNode assertReconciledReceipt(Map<String, Object> stored, Map<String, Object> unknown,
                                                   ProviderAcceptance evidence) throws IOException {
        assertThat(stored.get("delivery_status")).isEqualTo("ACCEPTED");
        assertThat(stored.get("fcm_acceptance_unknown_at")).isEqualTo(unknown.get("fcm_acceptance_unknown_at"));
        assertThat(stored.get("accepted_at")).isNotNull();
        var receipt = JSON.readTree((byte[]) stored.get("receipt"));
        assertThat(receipt.path("notificationId").asText()).isEqualTo(evidence.notificationId().toString());
        assertThat(receipt.path("providerMessageId").asText()).isEqualTo(evidence.messageName());
        return receipt;
    }

    private static void assertUncommitted(Admin admin) throws Exception {
        assertUncommitted(admin, 1);
    }

    private static void assertUncommitted(Admin admin, long end) throws Exception {
        assertThat(endOffset(admin)).isEqualTo(end);
        assertThat(admin.listConsumerGroupOffsets(GROUP).partitionsToOffsetAndMetadata().get(5, TimeUnit.SECONDS))
                .doesNotContainKey(PARTITION);
    }

    private static List<String> memberIds(Admin admin) throws Exception {
        return admin.describeConsumerGroups(List.of(GROUP)).all().get(5, TimeUnit.SECONDS)
                .get(GROUP).members().stream().map(MemberDescription::consumerId).toList();
    }

    private void publishReplay(UUID id) throws Exception {
        try (var producer = new KafkaProducer<>(Map.of("bootstrap.servers", kafka.getBootstrapServers()),
                new StringSerializer(), new StringSerializer())) {
            producer.send(new ProducerRecord<>(TOPIC, 0, id.toString(), "0")).get(5, TimeUnit.SECONDS);
        }
    }

    private static long endOffset(Admin admin) throws Exception {
        return admin.listOffsets(Map.of(PARTITION, OffsetSpec.latest())).partitionResult(PARTITION)
                .get(5, TimeUnit.SECONDS).offset();
    }

    private void runReconciliation(String project, UUID campaignId, UUID notificationId, String messageName,
                                   int exitCode, String outcome) throws Exception {
        var command = javaCommand(FcmAcceptanceReconcileCommand.class);
        command.addAll(List.of(project, campaignId.toString(), notificationId.toString(), messageName));
        Path log = Files.createTempFile(directory, "reconciliation-", ".log");
        var builder = new ProcessBuilder(command).redirectErrorStream(true).redirectOutput(log.toFile());
        builder.environment().put("DB_URL", mysql.getJdbcUrl());
        builder.environment().put("MYSQL_USER", mysql.getUsername());
        builder.environment().put("MYSQL_PASSWORD", mysql.getPassword());
        Process process = builder.start();
        try {
            assertThat(process.waitFor(20, TimeUnit.SECONDS)).isTrue();
            String output = Files.readString(log);
            assertThat(output).containsPattern("(?m)^PREPARED_FCM_RECONCILIATION " + outcome + "\\b");
            assertThat(process.exitValue()).isEqualTo(exitCode);
        } finally {
            if (process.isAlive()) stopWorker(process);
        }
    }

    private void runWorkerUntilStopped(int fakePort, Admin admin, String logName, String expectedFailure) throws Exception {
        Process worker = startWorker(fakePort, logName);
        try {
            awaitWorkerLog(worker, logName, expectedFailure);
            await().atMost(TIMEOUT).until(() -> memberIds(admin).isEmpty());
        } finally {
            stopWorker(worker);
        }
    }

    private void runWorkerUntilPaused(int fakePort, Admin admin, String logName) throws Exception {
        Process worker = startWorker(fakePort, logName);
        try {
            awaitWorkerLog(worker, logName, "Prepared FCM lab is waiting for a confirmed receipt");
            assertThat(memberIds(admin)).hasSize(1);
            assertUncommitted(admin);
        } finally {
            stopWorker(worker);
        }
    }

    private void awaitWorkerLog(Process worker, String logName, String message) {
        await().atMost(WORKER_TIMEOUT).untilAsserted(() -> {
            assertThat(Files.readString(directory.resolve(logName))).contains(message);
            assertThat(worker.isAlive()).isTrue();
        });
    }

    private static ArrayList<String> javaCommand(Class<?> entryPoint) {
        String classpath = System.getProperty("notificationLab.testClasspath");
        assertThat(classpath).as("Run through the Gradle test task to supply the child JVM classpath").isNotBlank();
        return new ArrayList<>(List.of(Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-Xmx256m", "-cp", classpath, entryPoint.getName()));
    }

    private Process startWorker(int fakePort, String logName, String... vmOptions) throws IOException {
        return startWorkerIn(directory, fakePort, logName, vmOptions);
    }

    private Process startWorkerIn(Path storage, int fakePort, String logName, String... vmOptions) throws IOException {
        var command = javaCommand(FcmWorkerProcess.class);
        command.addAll(1, List.of(vmOptions));
        command.addAll(applicationArguments("FCM", fakePort, storage));
        return launchWorker(command, logName);
    }

    private Process startMockWorker(int fakePort, String logName) throws IOException {
        var command = javaCommand(NotificationLabApplication.class);
        command.addAll(applicationArguments("LOCAL_FCM", fakePort));
        return launchWorker(command, logName);
    }

    private Process launchWorker(List<String> command, String logName) throws IOException {
        command.add("--app.async.relay-enabled=false");
        Path log = directory.resolve(logName);
        var builder = new ProcessBuilder(command).redirectErrorStream(true).redirectOutput(log.toFile());
        builder.environment().put("SPRING_DATASOURCE_PASSWORD", mysql.getPassword());
        return builder.start();
    }

    private static void stopWorker(Process worker) throws InterruptedException {
        worker.destroy();
        if (!worker.waitFor(10, TimeUnit.SECONDS)) {
            worker.destroyForcibly();
            assertThat(worker.waitFor(10, TimeUnit.SECONDS)).isTrue();
        }
    }

    public static class FcmWorkerProcess {
        public static void main(String[] args) {
            new SpringApplicationBuilder(NotificationLabApplication.class, FakeEndpoint.class).run(args);
        }
    }

    private ServletWebServerApplicationContext start(String provider, int fakePort, String... overrides) throws IOException {
        var args = applicationArguments(provider, fakePort);
        args.add("--spring.datasource.password=" + mysql.getPassword());
        args.addAll(List.of(overrides));
        var builder = new SpringApplicationBuilder(NotificationLabApplication.class);
        if (provider.equals("FCM")) builder.sources(FakeEndpoint.class);
        return (ServletWebServerApplicationContext) builder.run(args.toArray(String[]::new));
    }

    private List<String> applicationArguments(String provider, int fakePort) throws IOException {
        return applicationArguments(provider, fakePort, directory);
    }

    private List<String> applicationArguments(String provider, int fakePort, Path storage) throws IOException {
        boolean local = provider.equals("LOCAL_FCM");
        var args = new ArrayList<>(List.of("--server.port=0", "--server.address=127.0.0.1",
                "--spring.datasource.url=" + mysql.getJdbcUrl(), "--spring.datasource.username=" + mysql.getUsername(),
                "--spring.kafka.bootstrap-servers=" + kafka.getBootstrapServers(),
                "--app.traffic.lane=CAMPAIGN", "--app.traffic.split-enabled=true", "--app.campaign.prepared.enabled=true",
                "--app.rate-limit.client-enabled=true", "--app.rate-limit.port=" + redis.getFirstMappedPort(),
                "--app.provider.mode=" + (local ? "FCM" : provider),
                "--logging.level.root=WARN", "--spring.main.banner-mode=off"));
        if (local) {
            args.addAll(List.of("--app.delivery.max-attempts=1", "--app.provider.fcm.project-id=" + PROJECT,
                    "--app.provider.fcm.send-marker=" + storage.resolve("sent"),
                    "--app.provider.fcm.mock-port=" + fakePort));
        } else if (provider.equals("FCM")) {
            args.addAll(List.of("--app.delivery.max-attempts=1", "--app.provider.fcm.project-id=" + PROJECT,
                    "--app.provider.fcm.device-token-file=" + Files.writeString(storage.resolve("device"), "synthetic_emulator_registration_token"),
                    "--app.provider.fcm.access-token-file=" + Files.writeString(storage.resolve("access"), "synthetic.oauth.access.token"),
                    "--app.provider.fcm.send-marker=" + storage.resolve("sent"),
                    "--test.fcm.endpoint=http://127.0.0.1:" + fakePort + "/send"));
        } else {
            args.addAll(List.of("--app.async.worker-enabled=false", "--app.async.relay-enabled=false"));
        }
        return args;
    }

    @TestConfiguration(proxyBeanMethods = false)
    static class FakeEndpoint {
        @Bean
        @Primary
        FcmPushProvider testFcmPushProvider(FcmLabProperties settings, ObjectMapper mapper,
                                           @Value("${test.fcm.endpoint}") URI endpoint,
                                           @Value("${test.fcm.per-notification-markers:false}") boolean separateMarkers) {
            return new FcmPushProvider(settings, mapper, endpoint, separateMarkers);
        }
    }

    private static <T extends GenericContainer<?>> T loopback(T container) {
        container.withCreateContainerCmdModifier(cmd -> cmd.getHostConfig().withPortBindings(
                Arrays.stream(cmd.getExposedPorts()).map(port ->
                        new PortBinding(Ports.Binding.bindIpAndPort("127.0.0.1", 0), port)).toList()));
        return container;
    }

    private static long committed(Admin admin) throws Exception {
        var offsets = admin.listConsumerGroupOffsets(GROUP).partitionsToOffsetAndMetadata().get(5, TimeUnit.SECONDS);
        var offset = offsets.get(PARTITION);
        return offset == null ? 0 : offset.offset();
    }

    private static UUID create(HttpClient http, ServletWebServerApplicationContext app, int size, String key)
            throws Exception {
        var response = post(http, app, "/campaigns", definition(size), key);
        assertThat(response.statusCode()).isEqualTo(201);
        return UUID.fromString(JSON.readTree(response.body()).path("campaignId").asText());
    }

    private static String definition(int size) {
        return """
                {"name":"single synthetic campaign","title":"Lab","body":"Synthetic",
                 "targetCount":%d,"deliveryMode":"PREPARED"}
                """.formatted(size);
    }

    private static HttpResponse<String> get(HttpClient client, ServletWebServerApplicationContext app, String path)
            throws Exception {
        URI uri = URI.create("http://127.0.0.1:" + app.getWebServer().getPort() + path);
        return client.send(HttpRequest.newBuilder(uri).timeout(Duration.ofSeconds(5)).GET().build(),
                HttpResponse.BodyHandlers.ofString());
    }

    private static HttpResponse<String> post(HttpClient client, ServletWebServerApplicationContext app,
                                             String path, String data, String key) throws Exception {
        URI uri = URI.create("http://127.0.0.1:" + app.getWebServer().getPort() + path);
        var request = HttpRequest.newBuilder(uri).timeout(Duration.ofSeconds(5));
        if (key != null) request.header("Idempotency-Key", key);
        if (data != null) request.header("Content-Type", "application/json");
        return client.send(request.POST(data == null ? HttpRequest.BodyPublishers.noBody()
                : HttpRequest.BodyPublishers.ofString(data)).build(), HttpResponse.BodyHandlers.ofString());
    }
}
