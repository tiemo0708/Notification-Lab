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
import dev.jinhyeon.notificationlab.campaign.batch.FixedProbeSchedule;
import dev.jinhyeon.notificationlab.campaign.batch.RealtimeAdmissionProcess;
import dev.jinhyeon.notificationlab.campaign.batch.RealtimeJvmObservation;
import dev.jinhyeon.notificationlab.campaign.batch.RealtimeSelectProbe;
import dev.jinhyeon.notificationlab.campaign.batch.SeparateJvmSelect;
import dev.jinhyeon.notificationlab.campaign.batch.SelectHistory;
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
import java.net.http.HttpTimeoutException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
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
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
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
import org.apache.kafka.common.ConsumerGroupState;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AutoClose;
import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.RepetitionInfo;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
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
    private static final boolean SELECT_HISTORY = Boolean.getBoolean("preparedFcm.selectHistory");
    private static final boolean SELECT_PROBE = Boolean.getBoolean("preparedFcm.realtimeSelectProbe");
    private static final boolean OBSERVE_JVM = Boolean.getBoolean("preparedFcm.realtimeJfr");
    private static final boolean OBSERVE_MYSQL = Boolean.getBoolean("preparedFcm.realtimeMysql");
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
            .withPassword(UUID.randomUUID().toString()).withCommand(OBSERVE_MYSQL
                    ? new String[]{"--default-time-zone=+00:00", "--performance-schema-consumer-events-waits-current=ON",
                            "--performance-schema-consumer-events-waits-history=ON",
                            "--performance-schema-consumer-events-statements-history=ON",
                            "--performance-schema-events-waits-history-size=64",
                            "--performance-schema-events-statements-history-size=16"}
                    : new String[]{"--default-time-zone=+00:00"}));
    @AutoClose
    private final WorkerKafkaLink kafkaLink = new WorkerKafkaLink();
    @Container
    private final KafkaContainer kafka = loopback(kafkaLink.configure(new KafkaContainer("apache/kafka:4.0.2")
            .withEnv("KAFKA_HEAP_OPTS", "-Xms256m -Xmx512m")));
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

    // Keep the normal workload and 3s heartbeat identical. Only the session timeout changes.
    @Tag("prepared-fcm-standby")
    @ParameterizedTest(name = "{index}: session.timeout.ms={0}")
    @ValueSource(ints = {45_000, 9_000, 9_000, 9_000})
    @Timeout(210)
    void runningStandbyInheritsUnknownAcceptanceWithoutResending(int sessionMs) throws Exception {
        runStandbyTrial(sessionMs, 3_000, 0);
    }

    @Tag("prepared-fcm-pause")
    @ParameterizedTest(name = "{index}: stopped for {0}s, session.timeout.ms=9000")
    @ValueSource(ints = {5, 12, 12, 5})
    @Timeout(210)
    void suspendedOwnerRejoinsWithoutResendingOrSkippingUnknownAcceptance(int seconds) throws Exception {
        runStandbyTrial(9_000, 3_000, seconds);
    }

    // Reverse the heartbeat order in the second half. Each row starts with a fresh group.
    @Tag("prepared-fcm-heartbeat")
    @ParameterizedTest(name = "{index}: heartbeat.interval.ms={0}, stopped for {1}s")
    @CsvSource({
            "3000,5", "1000,5",
            "3000,12", "1000,12", "1000,12", "3000,12",
            "1000,12", "3000,12", "3000,12", "1000,12",
            "1000,5", "3000,5"
    })
    @Timeout(210)
    void heartbeatIntervalPreservesUnknownAcceptanceAcrossSuspension(int heartbeatMs, int seconds) throws Exception {
        runStandbyTrial(9_000, heartbeatMs, seconds);
    }

    @Tag("prepared-fcm-load")
    @ParameterizedTest(name = "{index}: concurrent campaign reads, stopped for {0}s")
    @ValueSource(ints = {5, 12, 12, 12, 12, 5})
    @Timeout(210)
    void loadedStandbyPreservesUnknownAcceptanceAcrossSuspension(int seconds) throws Exception {
        runStandbyTrial(9_000, 1_000, seconds, true);
    }

    @Tag("prepared-fcm-kafka-delay")
    @ParameterizedTest(name = "{index}: Kafka one-way delay {0}ms, stopped for {1}s")
    @CsvSource({
            "0,5", "50,5",
            "0,12", "50,12", "50,12", "0,12",
            "50,12", "0,12", "0,12", "50,12",
            "50,5", "0,5"
    })
    @Timeout(210)
    void loadedStandbyPreservesUnknownAcceptanceWithKafkaDelay(int oneWayMs, int seconds) throws Exception {
        kafkaLink.start(kafka, oneWayMs);
        runStandbyTrial(9_000, 1_000, seconds, true);
    }

    @Tag("prepared-fcm-session-delay")
    @ParameterizedTest(name = "{index}: session.timeout.ms={0}, stopped for {1}s with 50ms each way")
    @CsvSource({
            "9000,5", "8000,5",
            "9000,12", "8000,12", "8000,12", "9000,12",
            "8000,12", "9000,12", "9000,12", "8000,12",
            "8000,5", "9000,5"
    })
    @Timeout(210)
    void sessionTimeoutPreservesUnknownAcceptanceWithKafkaDelay(int sessionMs, int seconds) throws Exception {
        kafkaLink.start(kafka, 50);
        runStandbyTrial(sessionMs, 1_000, seconds, true);
    }

    // Zero means no alignment. Probe late in the heartbeat interval separately from ordinary pauses.
    @Tag("prepared-fcm-short-pause")
    @ParameterizedTest(name = "{index}: stopped for {0}s, heartbeat age target {1}ms")
    @CsvSource({
            "6,0", "7,0", "7,0", "6,0",
            "7,0", "6,0", "6,0", "7,0",
            "6,900", "7,900", "7,940", "6,940"
    })
    @Timeout(210)
    void shortPausePreservesUnknownAcceptanceWithKafkaDelay(int seconds, int targetAgeMs) throws Exception {
        kafkaLink.start(kafka, 50);
        runStandbyTrial(8_000, 1_000, seconds, true, targetAgeMs);
    }

    // At 940 ms the next heartbeat was already in flight. Sample two intermediate timings separately.
    @Tag("prepared-fcm-short-pause")
    @ParameterizedTest(name = "{index}: stopped for {0}s, heartbeat age target {1}ms")
    @CsvSource({"6,920", "7,920", "7,930", "6,930"})
    @Timeout(210)
    void nearExpiryPausePreservesUnknownAcceptance(int seconds, int targetAgeMs) throws Exception {
        kafkaLink.start(kafka, 50);
        runStandbyTrial(8_000, 1_000, seconds, true, targetAgeMs);
    }

    // Reverse paired runs to balance order. For late stops match the nominal time left in
    // each heartbeat interval, not the age of the last beat. Zero leaves the timing unaligned.
    @Tag("prepared-fcm-heartbeat-delay")
    @ParameterizedTest(name = "{index}: heartbeat {0}ms, stopped for {1}s, lead {2}ms")
    @CsvSource({
            "1000,7,0", "500,7,0", "500,12,0", "1000,12,0", "1000,7,100", "500,7,100",
            "500,7,0", "1000,7,0", "1000,12,0", "500,12,0", "500,7,60", "1000,7,60",
            "500,7,0", "1000,7,0", "1000,12,0", "500,12,0", "500,7,80", "1000,7,80",
            "1000,7,0", "500,7,0", "500,12,0", "1000,12,0", "1000,7,70", "500,7,70"
    })
    @Timeout(210)
    void compareHeartbeatsUnderLoadWithKafkaDelay(int heartbeatMs, int seconds, int leadMs) throws Exception {
        kafkaLink.start(kafka, 50);
        int targetAgeMs = leadMs == 0 ? 0 : heartbeatMs - leadMs;
        runStandbyTrial(8_000, heartbeatMs, seconds, true, targetAgeMs);
    }

    // Same workload as the four unaligned 12s pauses at 500ms, but the owner never rejoins.
    @Tag("prepared-fcm-kill-delay")
    @RepeatedTest(4)
    @Timeout(210)
    void loadedStandbyInheritsUnknownAcceptanceAfterOwnerKill() throws Exception {
        kafkaLink.start(kafka, 50);
        runStandbyTrial(8_000, 500, 0, true);
    }

    @Tag("prepared-fcm-fresh-kill")
    @RepeatedTest(4)
    @Timeout(210)
    void standbyAcceptsNewCampaignAfterOwnerExit() throws Exception {
        kafkaLink.start(kafka, 50);
        runStandbyTrial(8_000, 500, 0, true, 0, StandbyScenario.NEW_AFTER_EXIT);
    }

    @Tag("prepared-fcm-pending")
    @RepeatedTest(4)
    @Timeout(210)
    void newCampaignWaitsBehindUnknownReceiptOnSamePartition() throws Exception {
        kafkaLink.start(kafka, 50);
        runStandbyTrial(8_000, 500, 0, true, 0, StandbyScenario.NEW_BEHIND_UNKNOWN);
    }

    private boolean pollRealtimeWaits;
    private int campaignReadRps;

    @Tag("prepared-fcm-realtime-probe")
    @Test
    @Timeout(120)
    void recordsUnconfirmedPostWithoutSendingItAgain() throws Exception {
        assertThat(StandbyRealtimeProbe.TIMING).isTrue();
        var db = new JdbcTemplate(new DriverManagerDataSource(mysql.getJdbcUrl(), mysql.getUsername(), mysql.getPassword()));
        db.setQueryTimeout(3);
        try (var admin = Admin.create(Map.of("bootstrap.servers", kafka.getBootstrapServers()));
             var probe = new StandbyRealtimeProbe(directory, redis.getFirstMappedPort());
             var app = realtimeWorker(probe.port(), true)) {
            await().atMost(WORKER_TIMEOUT).until(() -> Files.readString(app.log()).contains("Tomcat started on port"));
            probe.warmUp(app.log(), db, admin);
            assertThatThrownBy(() -> probe.measure("baseline", db, admin)).isInstanceOf(HttpTimeoutException.class);
            assertThat(Files.readString(app.log()).contains("FCM_HELD_202 n=10")).isTrue();
            var lines = Files.readAllLines(probe.progressFile());
            assertThat(lines).hasSize(5);
            var failure = JSON.readTree(lines.get(3));
            var after = JSON.readTree(lines.get(4));
            assertThat(failure.required("state").asText()).isEqualTo("POST_TIMEOUT");
            assertThat(after.required("state").asText()).isEqualTo("AFTER_TIMEOUT");
            for (var row : List.of(failure, after)) {
                assertThat(row.required("verifiedThrough").asInt()).isEqualTo(8);
                assertThat(row.required("confirmed202").asInt()).isEqualTo(9);
                assertThat(row.required("unconfirmedPost").asInt()).isEqualTo(10);
                assertThat(row.required("phaseNotSent").asInt()).isEqualTo(30);
                assertThat(row.required("apiUs").size()).isEqualTo(1);
                assertThat(row.required("calls").asInt()).isEqualTo(10);
                assertThat(row.required("receipts").asInt()).isEqualTo(10);
                assertThat(row.required("replayCalls").asInt()).isZero();
            }
            var evidence = after.required("evidence");
            assertThat(evidence.required("diagnosticErrors").asInt()).isZero();
            assertThat(evidence.required("unconfirmedHasMockReceipt").asBoolean()).isTrue();
            assertThat(evidence.required("matchedDurableReceipts").asInt()).isEqualTo(10);
            assertThat(evidence.required("published").asInt()).isEqualTo(10);
            assertThat(evidence.required("endsMatchNoRetryOrDlq").asBoolean()).isTrue();
            int committed = 0;
            for (var value : evidence.required("offsets")) committed += value.asInt();
            assertThat(committed).isEqualTo(10);
        }
    }

    @Tag("prepared-fcm-realtime")
    @RepeatedTest(4)
    @Timeout(240)
    void realtimeNotificationsCompleteWhileCampaignAwaitsReceipt(RepetitionInfo repetition) throws Exception {
        String order = System.getProperty("preparedFcm.realtimePollOrder", "1111");
        assertThat(order).hasSize(repetition.getTotalRepetitions()).matches("[01]+");
        pollRealtimeWaits = order.charAt(repetition.getCurrentRepetition() - 1) == '1';
        campaignReadRps = StandbyCampaignReadLoad.rateFor(System.getProperty("preparedFcm.realtimeReadRps", "0,0,0,0"),
                repetition.getCurrentRepetition(), repetition.getTotalRepetitions());
        runRealtimeComparison(false);
    }

    @Tag("prepared-fcm-realtime-probe")
    @Test
    @Timeout(240)
    void comparesIndependentSelectsAcrossJvms() throws Exception {
        assertThat(SELECT_PROBE && OBSERVE_JVM && OBSERVE_MYSQL).isTrue();
        assertThat(System.getProperty("preparedFcm.realtimePollOrder")).isEqualTo("0000");
        pollRealtimeWaits = false;
        campaignReadRps = StandbyCampaignReadLoad.rateFor(System.getProperty("preparedFcm.realtimeReadRps"), 1, 4);
        assertThat(campaignReadRps).isEqualTo(400);
        runRealtimeComparison(true);
    }

    private Path fixedGate() {
        return Boolean.getBoolean("preparedFcm.fixedReads") ? directory.resolve("fixed.start") : null;
    }

    private void runRealtimeComparison(boolean separate) throws Exception {
        kafkaLink.start(kafka, 50);
        Path clientFile = separate ? directory.resolve("client.jfr") : null;
        Path testHistory = separate && SELECT_HISTORY ? directory.resolve("test-history.json") : null;
        int port = mysql.getMappedPort(3306);
        try (var recording = separate ? SeparateJvmSelect.start(clientFile) : null) {
            try (var outside = separate ? new RealtimeSelectProbe(port, mysql.getPassword(), testHistory, fixedGate()) : null) {
                runStandbyTrial(8_000, 500, 0, true, 0, StandbyScenario.REALTIME_BEHIND_UNKNOWN);
            }
            if (recording != null) recording.stop();
        }
        if (OBSERVE_MYSQL) verifyMysqlReport();
        if (OBSERVE_JVM) {
            var paired = RealtimeJvmObservation.readBoth(directory.resolve("realtime.jfr"), port, 168, clientFile);
            var report = paired.application();
            if (separate) {
                var other = paired.separate().control();
                if (fixedGate() != null) {
                    for (var control : List.of(report.control(), other)) {
                        assertThat(control.timing().count()).isEqualTo(FixedProbeSchedule.SELECTS);
                        assertThat(control.timing().lastStartUs()).isBetween(109_000_000L, 112_000_000L);
                        assertThat(control.queries().getFirst().position()).isGreaterThan(1);
                        assertThat(control.queries().getLast().position()).isLessThan(FixedProbeSchedule.SELECTS);
                    }
                }
                assertThat(other.requests()).hasSize(168);
                assertThat(other.queries()).isNotEmpty();
                for (int i = 0; i < 168; i++) {
                    var internal = report.control().requests().get(i);
                    var external = other.requests().get(i);
                    assertThat(internal.startNs()).isEqualTo(external.startNs());
                    assertThat(internal.reads()).isEqualTo(external.reads());
                }
                System.out.println("FCM_SEPARATE " + JSON.writeValueAsString(paired.separate()));
                if (testHistory != null) {
                    showSelectHistory("test", testHistory, other);
                    showSelectHistory("app", directory.resolve("app-history.json"), report.control());
                } else {
                    assertThat(directory.resolve("test-history.json")).doesNotExist();
                    assertThat(directory.resolve("app-history.json")).doesNotExist();
                }
                System.out.println("FCM_HISTORY_MODE enabled=" + SELECT_HISTORY);
            }
            assertThat(report.jdbc().size()).isEqualTo(168);
            if (SELECT_PROBE) {
                assertThat(report.control()).isNotNull();
                assertThat(report.control().requests()).hasSize(168);
                assertThat(report.control().queries()).isNotEmpty();
            } else {
                assertThat(report.control()).isNull();
            }
            System.out.println("FCM_JVM " + JSON.writeValueAsString(report));
        }
    }

    private static void showSelectHistory(String role, Path path, RealtimeSelectProbe.Report probe) throws IOException {
        var history = SelectHistory.read(path, role);
        System.out.println("FCM_SELECT_HISTORY " + JSON.writeValueAsString(history));
        if (probe.timing() != null) {
            assertThat(history.serverPs()).hasSize(FixedProbeSchedule.SELECTS).doesNotContainNull();
            assertThat(history.polls()).hasSize(FixedProbeSchedule.SELECTS / 8);
        }
        int next = probe.queries().getFirst().position();
        for (var query : probe.queries()) {
            assertThat(query.position()).isEqualTo(next++);
            assertThat(history.serverPs().get(query.position() - 1)).as("matched SELECT duration").isPositive();
        }
    }

    private enum StandbyScenario {
        LOST_RESPONSE, DELAYED_INITIAL_SYNC, NEW_AFTER_EXIT, NEW_BEHIND_UNKNOWN, REALTIME_BEHIND_UNKNOWN
    }

    @Tag("prepared-fcm-assignment")
    @ParameterizedTest(name = "{index}: hold startup sync {0}, stopped for {1}s")
    @CsvSource({"false,7", "true,7", "true,12", "true,7", "false,7"})
    @Timeout(210)
    void baselineRequiresTheSameGenerationOnBothWorkers(boolean holdSync, int seconds) throws Exception {
        kafkaLink.start(kafka, 50);
        runStandbyTrial(8_000, 500, seconds, true, seconds == 7 ? 430 : 0,
                holdSync ? StandbyScenario.DELAYED_INITIAL_SYNC : StandbyScenario.LOST_RESPONSE);
    }

    private void runStandbyTrial(int sessionMs, int heartbeatMs, int pauseSeconds) throws Exception {
        runStandbyTrial(sessionMs, heartbeatMs, pauseSeconds, false);
    }

    private void runStandbyTrial(int sessionMs, int heartbeatMs, int pauseSeconds, boolean withLoad) throws Exception {
        runStandbyTrial(sessionMs, heartbeatMs, pauseSeconds, withLoad, 0);
    }

    private void runStandbyTrial(int sessionMs, int heartbeatMs, int pauseSeconds, boolean withLoad,
                                 int targetAgeMs) throws Exception {
        runStandbyTrial(sessionMs, heartbeatMs, pauseSeconds, withLoad, targetAgeMs, StandbyScenario.LOST_RESPONSE);
    }

    private void runStandbyTrial(int sessionMs, int heartbeatMs, int pauseSeconds, boolean withLoad,
                                 int targetAgeMs, StandbyScenario scenario) throws Exception {
        boolean holdSync = scenario == StandbyScenario.DELAYED_INITIAL_SYNC;
        try (var http = HttpClient.newHttpClient();
             var admin = Admin.create(Map.of("bootstrap.servers", kafka.getBootstrapServers()));
             var mock = new StandbyFcm(directory.resolve("mock-receipts"));
             var api = start("LOCAL_FCM", mock.port(), "--app.async.worker-enabled=false");
             var realtime = scenario == StandbyScenario.REALTIME_BEHIND_UNKNOWN
                     ? new StandbyRealtimeProbe(directory, redis.getFirstMappedPort()) : null;
             var realtimeApp = realtime == null ? null : realtimeWorker(realtime.port());
             var a = standbyWorker("a", sessionMs, heartbeatMs, mock.port(), withLoad);
             var b = secondWorker(admin, a, sessionMs, heartbeatMs, mock.port(), withLoad, holdSync);
             var load = withLoad ? new StandbyCampaignReadLoad(campaignReadRps, fixedGate()) : null) {
            var db = api.getBean(JdbcTemplate.class);
            var members = await().atMost(WORKER_TIMEOUT).ignoreExceptions().until(() -> stablePair(admin),
                    pair -> pair.size() == 2);
            if (holdSync) {
                // The old predicate passes while A still reports its solo generation.
                var early = await().atMost(TIMEOUT).until(() -> assignments(a, b, members),
                        pair -> pair.a().callbacks() > 0 && pair.b().callbacks() > 0);
                int released = kafkaLink.releaseSync();
                System.out.printf("FCM_GATE generationA=%d generationB=%d released=%d%n",
                        early.a().generation(), early.b().generation(), released);
                assertThat(early.a().generation()).isPositive().isLessThan(released);
                assertThat(early.b().generation()).isEqualTo(released);
                assertThat(early.ready()).isFalse();
            }
            var initial = await().alias("both assignment callbacks in the same Kafka generation").atMost(TIMEOUT)
                    .until(() -> assignments(a, b, members), StandbyAssignments::ready);
            assertThat(stablePair(admin)).isEqualTo(members);
            int initialA = initial.a().callbacks();
            int initialB = initial.b().callbacks();
            a.checkConfig(sessionMs, heartbeatMs);
            b.checkConfig(sessionMs, heartbeatMs);
            kafkaLink.watch(GROUP, members);

            var ids = new ArrayList<UUID>();
            long normalStart = System.nanoTime();
            for (int i = 0; i < 30; i++) {
                UUID id = publishSingleCampaign(http, api, db, "normal-" + i);
                ids.add(id);
                await().atMost(TIMEOUT).until(() -> committed(admin) == ids.size());
                assertThat(stablePair(admin)).isEqualTo(members);
                if (load != null && i == 0) {
                    assertThat(a.sent(id)).isNotEqualTo(b.sent(id));
                    load.start(http, a.sent(id) ? b.log() : a.log(), id);
                }
                Thread.sleep(1_000);
            }
            long normalMs = elapsedMillis(normalStart);
            if (load != null) load.normalComplete();
            int previous = ids.size();
            assertThat(mock.calls.get()).isEqualTo(previous);
            assertThat(endOffset(admin)).isEqualTo(previous);

            if (scenario == StandbyScenario.NEW_AFTER_EXIT) {
                var owner = a.sent(ids.getLast()) ? a : b;
                var standby = owner == a ? b : a;
                assertThat(owner.sent(ids.getLast())).isTrue();
                assertThat(standby.sent(ids.getLast())).isFalse();
                verifyStableBeforeStop(admin, members, a, b, initial, previous);
                assertThat(endOffset(admin)).isEqualTo(previous);
                assertThat(owner.waiting() || standby.waiting()).isFalse();
                sendAfterExit(http, api, admin, members, mock, owner, standby, load, ids, normalMs, null);
                return;
            }

            if (realtime != null) {
                realtime.warmUp(realtimeApp.log(), db, admin);
                measureRealtime(realtime, "baseline", db, admin, previous, previous);
            }
            // Only the next receipt is lost on the wire. The mock keeps its own durable copy.
            UUID lost = create(http, api, 1, "lost-response");
            mock.dropResponseFor.set(lost);
            ids.add(lost);
            assertThat(post(http, api, "/campaigns/" + lost + "/start", null, null).statusCode()).isEqualTo(202);
            await().atMost(TIMEOUT).untilAsserted(() -> assertUnknownAcceptance(savedBatch(db, lost)));
            var unknown = savedBatch(db, lost);
            var owner = a.sent(lost) ? a : b;
            var standby = owner == a ? b : a;
            assertThat(owner.sent(lost)).isTrue();
            assertThat(standby.sent(lost)).isFalse();
            await().atMost(TIMEOUT).until(owner::waiting);
            assertThat(standby.waiting()).isFalse();
            if (realtime != null) {
                measureRealtime(realtime, "ownerWaiting", db, admin, previous, previous + 1);
                assertThat(savedBatch(db, lost)).isEqualTo(unknown);
            }
            // A paused but healthy consumer must keep its assignment past the shorter session.
            verifyStableBeforeStop(admin, members, a, b, initial, previous);
            assertThat(endOffset(admin)).isEqualTo(previous + 1);
            assertThat(owner.process().isAlive()).isTrue();
            if (scenario == StandbyScenario.NEW_BEHIND_UNKNOWN || realtime != null) {
                sendAfterExit(http, api, admin, members, mock, owner, standby, load, ids, normalMs,
                        new PendingReceipt(lost, unknown, realtime));
                return;
            }
            if (targetAgeMs > 0) kafkaLink.awaitOwnerBeatAge(targetAgeMs);
            var result = pauseSeconds == 0
                    ? killOwner(admin, members, owner, standby, previous, load)
                    : pauseOwner(admin, members, owner, standby, pauseSeconds, previous, load);
            int standbyAssignments = standby.assignments();
            int ownerAssignments = owner.assignments();
            if (holdSync && pauseSeconds == 12) {
                var rejoined = assignments(a, b, result.finalMembers());
                assertThat(rejoined.ready()).isTrue();
                assertThat(rejoined.a().generation()).isGreaterThan(initial.a().generation());
                System.out.printf("FCM_REJOIN generation=%d extraA=%d extraB=%d%n", rejoined.a().generation(),
                        rejoined.a().callbacks() - initialA, rejoined.b().callbacks() - initialB);
            }
            long hold = System.nanoTime();
            do {
                assertThat(committed(admin)).isEqualTo(previous);
                Thread.sleep(100);
            } while (elapsedMillis(hold) < 6_000);
            assertThat(committed(admin)).isEqualTo(previous);
            assertThat(savedBatch(db, lost)).isEqualTo(unknown);
            assertThat(mock.calls.get()).isEqualTo(previous + 1);
            assertThat(standby.sent(lost)).isFalse();

            // The first stable pair after SIGCONT can predate the resumed owner's first heartbeat.
            // Count even a completed rebalance that assigns the partition back to the original Worker.
            if (pauseSeconds == 6 || pauseSeconds == 7) {
                var settled = await().atMost(TIMEOUT).until(() -> stablePair(admin), pair -> pair.size() == 2);
                assertThat(settled).contains(members.getLast());
                result = new Handoff(result.readMs(), result.assignmentMs(), result.pauseMs(), result.resumeMs(),
                        settled, settled.getFirst().equals(members.getLast()));
                ownerAssignments = owner.assignments();
                standbyAssignments = standby.assignments();
                int ownerExtra = ownerAssignments - (owner == a ? initialA : initialB);
                int standbyExtra = standbyAssignments - (standby == a ? initialA : initialB);
                if (ownerExtra == 0 && standbyExtra == 0) {
                    assertThat(settled).isEqualTo(members);
                    assertThat(standby.waiting()).isFalse();
                }
                kafkaLink.reportRecovery(targetAgeMs, ownerExtra, standbyExtra, standby.waiting());
            }

            var evidence = mock.read(lost);
            long register = System.nanoTime();
            runReconciliation(PROJECT, lost, evidence.notificationId(), evidence.messageName(), 0, "RECORDED");
            await().atMost(TIMEOUT).until(() -> committed(admin) == previous + 1);
            long commitMs = elapsedMillis(register);
            assertReconciledReceipt(savedBatch(db, lost), unknown, evidence);
            UUID next = publishSingleCampaign(http, api, db, "after-recovery");
            ids.add(next);
            await().atMost(TIMEOUT).until(() -> committed(admin) == ids.size());
            assertThat(standby.sent(next)).isEqualTo(result.standbyOwns());
            assertThat(owner.sent(next)).isEqualTo(!result.standbyOwns());
            assertThat(standby.sent(lost)).isFalse();
            assertThat(standby.assignments()).isEqualTo(standbyAssignments);
            assertThat(owner.assignments()).isEqualTo(ownerAssignments);
            if (pauseSeconds == 0) assertThat(memberIds(admin)).containsExactly(members.getLast());
            else assertThat(stablePair(admin)).isEqualTo(result.finalMembers());
            verifyStandbyReceipts(admin, db, mock, ids);
            if (pauseSeconds == 0) {
                System.out.printf("FCM_STANDBY sessionMs=%d normalMs=%d normalCount=%d extraAssignments=0 "
                                + "killToReadMs=%d registerToCommitMs=%d before=%d after=%d final=%d calls=%d%n",
                        sessionMs, normalMs, previous, result.readMs(), commitMs, previous, previous + 1, ids.size(), mock.calls.get());
                if (sessionMs <= 9_000) assertThat(result.readMs()).isLessThanOrEqualTo(10_000L);
            } else {
                System.out.printf("FCM_PAUSE requestedSec=%d signalIntervalMs=%d normalMs=%d standbyReadMs=%d "
                                + "resumeToStableMs=%d ownerIdRetained=%b finalOwner=%s registerToCommitMs=%d "
                                + "before=%d after=%d final=%d calls=%d heartbeatMs=%d sessionMs=%d standbyAssignmentMs=%d%n",
                        pauseSeconds, result.pauseMs(), normalMs, result.readMs(), result.resumeMs(),
                        result.finalMembers().contains(members.getFirst()), result.standbyOwns() ? "standby" : "original",
                        commitMs, previous, previous + 1, ids.size(), mock.calls.get(), heartbeatMs, sessionMs, result.assignmentMs());
            }
        }
    }

    private void verifyStableBeforeStop(Admin admin, List<String> members, StandbyWorker a, StandbyWorker b,
                                        StandbyAssignments initial, int previous) throws Exception {
        for (int i = 0; i < 10; i++) {
            Thread.sleep(1_000);
            assertThat(stablePair(admin)).isEqualTo(members);
            assertThat(committed(admin)).isEqualTo(previous);
        }
        var beforeStop = assignments(a, b, members);
        System.out.printf("FCM_BASE initialA=%d initialB=%d generation=%d beforeA=%d beforeB=%d generationA=%d generationB=%d%n",
                initial.a().callbacks(), initial.b().callbacks(), initial.a().generation(),
                beforeStop.a().callbacks(), beforeStop.b().callbacks(),
                beforeStop.a().generation(), beforeStop.b().generation());
        kafkaLink.verifyBeforeStop(initial.a().generation());
        assertThat(beforeStop).isEqualTo(initial);
    }

    private static void verifyStandbyReceipts(Admin admin, JdbcTemplate db, StandbyFcm mock, List<UUID> ids)
            throws Exception {
        assertThat(endOffset(admin)).isEqualTo(ids.size());
        assertThat(mock.calls.get()).isEqualTo(ids.size());
        assertThat(ids).doesNotHaveDuplicates();
        for (UUID id : ids) {
            assertThat(claimedAttempts(db, id)).containsExactly(1);
            var row = savedBatch(db, id);
            assertThat(row.get("delivery_status")).isEqualTo("ACCEPTED");
            var stored = JSON.readTree((byte[]) row.get("receipt"));
            assertThat(stored.path("notificationId").asText()).isEqualTo(id.toString());
            assertThat(stored.path("providerMessageId").asText()).isEqualTo(mock.read(id).messageName());
        }
    }

    private static long forceExit(StandbyWorker owner, StandbyWorker standby, StandbyCampaignReadLoad load)
            throws Exception {
        var child = owner.process();
        assertThat(child.toHandle().parent()).contains(ProcessHandle.current());
        long kill = System.nanoTime();
        child.destroyForcibly();
        if (load != null) load.ownerStopped(standby.log());
        assertThat(child.waitFor(5, TimeUnit.SECONDS)).isTrue();
        assertThat(child.exitValue()).isNotZero();
        return kill;
    }

    private record PendingReceipt(UUID id, Map<String, Object> row, StandbyRealtimeProbe realtime) { }

    private static void measureRealtime(StandbyRealtimeProbe probe, String phase, JdbcTemplate db, Admin admin,
                                        int expectedOffset, int expectedEnd) throws Exception {
        assertThat(committed(admin)).isEqualTo(expectedOffset);
        assertThat(endOffset(admin)).isEqualTo(expectedEnd);
        probe.measure(phase, db, admin);
        assertThat(committed(admin)).isEqualTo(expectedOffset);
        assertThat(endOffset(admin)).isEqualTo(expectedEnd);
    }

    private record Registration(long waiting, long command, long lastUnknown, long firstAccepted) { }

    private Registration confirmPredecessor(Admin admin, JdbcTemplate db, StandbyFcm mock, StandbyWorker standby,
                                             PendingReceipt pending, UUID fresh, int previous) throws Exception {
        await().pollInterval(Duration.ofMillis(20)).atMost(TIMEOUT).until(standby::waiting);
        long waiting = System.nanoTime();
        if (pending.realtime() != null) {
            assertThat(claimedAttempts(db, fresh)).isEmpty();
            measureRealtime(pending.realtime(), "standbyWaiting", db, admin, previous - 1, previous + 1);
        }
        // The partition already contains BOTH records. The first one must hold the committed position.
        do {
            assertThat(committed(admin)).isEqualTo(previous - 1L);
            assertThat(mock.calls.get()).isEqualTo(previous);
            assertThat(claimedAttempts(db, fresh)).isEmpty();
            Thread.sleep(100);
        } while (elapsedMillis(waiting) < 6_000);
        assertThat(endOffset(admin)).isEqualTo(previous + 1L);
        assertThat(committed(admin)).isEqualTo(previous - 1L);
        assertThat(savedBatch(db, pending.id())).isEqualTo(pending.row());
        assertThat(standby.sent(pending.id()) || standby.sent(fresh)).isFalse();
        var queued = savedBatch(db, fresh);
        assertThat(queued.get("published_at")).isNotNull();
        assertThat(queued.get("delivery_status")).isEqualTo("PENDING");
        assertThat(queued.get("receipt")).isNull();
        assertThat(claimedAttempts(db, fresh)).isEmpty();
        assertThat(mock.calls.get()).isEqualTo(previous);

        var evidence = mock.read(pending.id());
        // Observe the MySQL transition independently of the command JVM exiting.
        try (var executor = Executors.newSingleThreadExecutor()) {
            long command = System.nanoTime();
            var registration = executor.submit(() -> {
                runReconciliation(PROJECT, pending.id(), evidence.notificationId(), evidence.messageName(), 0, "RECORDED");
                return null;
            });
            long lastUnknown = command;
            while (elapsedMillis(command) < TIMEOUT.toMillis()) {
                long readStart = System.nanoTime();
                var row = savedBatch(db, pending.id());
                if ("ACCEPTED".equals(row.get("delivery_status"))) {
                    long firstAccepted = System.nanoTime();
                    assertReconciledReceipt(row, pending.row(), evidence);
                    registration.get(5, TimeUnit.SECONDS);
                    return new Registration(waiting, command, lastUnknown, firstAccepted);
                }
                assertUnknownAcceptance(row);
                lastUnknown = readStart;
                Thread.sleep(10);
            }
            throw new AssertionError("Confirmed predecessor receipt was not visible in MySQL");
        }
    }

    private void sendAfterExit(HttpClient http, ServletWebServerApplicationContext api, Admin admin,
                               List<String> members, StandbyFcm mock, StandbyWorker owner, StandbyWorker standby,
                               StandbyCampaignReadLoad load, List<UUID> ids, long normalMs,
                               PendingReceipt predecessor) throws Exception {
        var db = api.getBean(JdbcTemplate.class);
        int before = standby.assignments();
        int previous = ids.size();
        long kill = forceExit(owner, standby, load);
        long request = System.nanoTime();
        UUID fresh = create(http, api, 1, "after-exit");
        ids.add(fresh);
        var probe = new AcceptanceProbe(fresh);
        mock.probe = probe;
        long start = System.nanoTime();
        long accepted;
        long responseMs;
        long publishedMs;
        long assignmentMs;
        Registration registration = null;
        try {
            assertThat(post(http, api, "/campaigns/" + fresh + "/start", null, null).statusCode()).isEqualTo(202);
            responseMs = elapsedMillis(kill);
            await().pollInterval(Duration.ofMillis(20)).atMost(TIMEOUT)
                    .until(() -> endOffset(admin) == previous + 1);
            publishedMs = elapsedMillis(kill);
            assertThat(committed(admin)).isEqualTo(predecessor == null ? previous : previous - 1L);
            if (predecessor != null && predecessor.realtime() != null) {
                measureRealtime(predecessor.realtime(), "takeover", db, admin, previous - 1, previous + 1);
            }
            assertThat(standby.assignments()).isEqualTo(before);
            await().pollInterval(Duration.ofMillis(20)).atMost(TIMEOUT)
                    .until(() -> standby.assignments() == before + 1);
            assignmentMs = elapsedMillis(kill);
            if (predecessor != null) {
                registration = confirmPredecessor(admin, db, mock, standby, predecessor, fresh, previous);
            }
            accepted = probe.accepted.get(20, TimeUnit.SECONDS);
            load.finishStopWindow();
            // The mock has synced the receipt but has not yet sent the success response.
            assertThat(committed(admin)).isEqualTo(previous);
            var pending = savedBatch(db, fresh);
            assertThat(pending.get("published_at")).isNotNull();
            assertThat(pending.get("receipt")).isNull();
            assertThat(pending.get("delivery_status")).isEqualTo("PENDING");
            assertThat(claimedAttempts(db, fresh)).containsExactly(1);
        } finally {
            probe.reply.countDown();
        }
        long releasedMs = elapsedMillis(kill);
        kafkaLink.snapshot(kill, 0);
        await().pollInterval(Duration.ofMillis(20)).atMost(TIMEOUT).until(() -> committed(admin) == previous + 1);
        long commitMs = elapsedMillis(kill);
        assertThat(standby.sent(fresh)).isTrue();
        assertThat(owner.sent(fresh)).isFalse();
        assertThat(savedBatch(db, fresh).get("fcm_acceptance_unknown_at")).isNull();

        UUID followUp = publishSingleCampaign(http, api, db, "after-takeover");
        ids.add(followUp);
        await().atMost(TIMEOUT).until(() -> committed(admin) == ids.size());
        assertThat(standby.sent(followUp)).isTrue();
        assertThat(owner.sent(followUp)).isFalse();
        assertThat(standby.process().isAlive()).isTrue();
        // waiting() looks for any historical receipt wait in this JVM's log.
        assertThat(standby.waiting()).isEqualTo(predecessor != null);
        if (predecessor != null) assertThat(standby.sent(predecessor.id())).isFalse();
        assertThat(standby.assignments()).isEqualTo(before + 1);
        assertThat(memberIds(admin)).containsExactly(members.getLast());
        if (predecessor != null && predecessor.realtime() != null) {
            measureRealtime(predecessor.realtime(), "recovered", db, admin, ids.size(), ids.size());
        }
        verifyStandbyReceipts(admin, db, mock, ids);

        System.out.printf("FCM_FRESH normalMs=%d exitCode=%d requestMs=%d startMs=%d responseMs=%d publishedMs=%d "
                        + "assignmentMs=%d killToAcceptUs=%d createToAcceptUs=%d startToAcceptUs=%d releasedMs=%d "
                        + "commitMs=%d before=%d after=%d final=%d calls=%d%n",
                normalMs, owner.process().exitValue(), TimeUnit.NANOSECONDS.toMillis(request - kill),
                TimeUnit.NANOSECONDS.toMillis(start - kill), responseMs, publishedMs, assignmentMs,
                TimeUnit.NANOSECONDS.toMicros(accepted - kill), TimeUnit.NANOSECONDS.toMicros(accepted - request),
                TimeUnit.NANOSECONDS.toMicros(accepted - start), releasedMs, commitMs,
                previous, previous + 1, ids.size(), mock.calls.get());
        if (registration == null) {
            assertThat(accepted - kill).isBetween(1L, TimeUnit.SECONDS.toNanos(10));
        } else {
            assertThat(accepted).isGreaterThan(registration.lastUnknown());
            System.out.printf("FCM_PENDING waitingMs=%d holdMs=%d registerMs=%d visibleMs=%d visibilityWindowUs=%d "
                            + "registerToAcceptUs=%d visibleToAcceptUs=%d blockedOffset=%d queuedEnd=%d%n",
                    TimeUnit.NANOSECONDS.toMillis(registration.waiting() - kill),
                    TimeUnit.NANOSECONDS.toMillis(registration.command() - registration.waiting()),
                    TimeUnit.NANOSECONDS.toMillis(registration.command() - kill),
                    TimeUnit.NANOSECONDS.toMillis(registration.firstAccepted() - kill),
                    TimeUnit.NANOSECONDS.toMicros(registration.firstAccepted() - registration.lastUnknown()),
                    TimeUnit.NANOSECONDS.toMicros(accepted - registration.command()),
                    TimeUnit.NANOSECONDS.toMicros(accepted - registration.firstAccepted()), previous - 1, previous + 1);
        }
    }

    private record Handoff(long readMs, long assignmentMs, long pauseMs, long resumeMs,
                           List<String> finalMembers, boolean standbyOwns) { }

    private Handoff killOwner(Admin admin, List<String> members, StandbyWorker owner, StandbyWorker standby,
                              long previous, StandbyCampaignReadLoad load) throws Exception {
        int before = standby.assignments();
        long kill = forceExit(owner, standby, load);
        long exitMs = elapsedMillis(kill);

        long assignmentMs = -1;
        while (elapsedMillis(kill) < WORKER_TIMEOUT.toMillis()) {
            String snapshot = Files.readString(standby.log());
            long observedMs = elapsedMillis(kill);
            if (assignmentMs < 0 && StandbyWorker.assignments(snapshot) > before) assignmentMs = observedMs;
            if (snapshot.contains(StandbyWorker.WAITING)) {
                if (load != null) load.finishStopWindow();
                kafkaLink.snapshot(kill, 0);
                assertThat(assignmentMs).isBetween(0L, observedMs);
                assertThat(standby.process().isAlive()).isTrue();
                assertThat(memberIds(admin)).containsExactly(members.getLast());
                assertThat(standby.assignments()).isEqualTo(before + 1);
                assertThat(committed(admin)).isEqualTo(previous);
                System.out.printf("FCM_KILL exitCode=%d exitMs=%d standbyAssignmentMs=%d standbyReadMs=%d%n",
                        owner.process().exitValue(), exitMs, assignmentMs, observedMs);
                return new Handoff(observedMs, assignmentMs, 0, 0, List.of(members.getLast()), true);
            }
            Thread.sleep(20);
        }
        throw new AssertionError("Standby did not read the pending receipt after killing the owner");
    }

    private Handoff pauseOwner(Admin admin, List<String> members, StandbyWorker owner,
                               StandbyWorker standby, int seconds, long previous,
                               StandbyCampaignReadLoad load) throws Exception {
        int initialOwner = owner.assignments();
        int initialStandby = standby.assignments();
        long assignmentMs = -1;
        long readMs = -1;
        long resume;
        long start = System.nanoTime();
        try {
            owner.signal("-STOP");
            assertThat(owner.stopped()).isTrue();
            if (load != null) load.ownerStopped(standby.log());
            while (elapsedMillis(start) < seconds * 1_000L) {
                if (readMs < 0) {
                    // Both observations use the same log snapshot and monotonic clock.
                    String snapshot = Files.readString(standby.log());
                    long observedMs = elapsedMillis(start);
                    if (assignmentMs < 0 && StandbyWorker.assignments(snapshot) > initialStandby) {
                        assignmentMs = observedMs;
                    }
                    if (snapshot.contains(StandbyWorker.WAITING)) {
                        readMs = observedMs;
                        assertThat(standby.process().isAlive()).isTrue();
                        assertThat(memberIds(admin)).containsExactly(members.getLast());
                        assertThat(committed(admin)).isEqualTo(previous);
                    }
                }
                Thread.sleep(20);
            }
            assertThat(owner.stopped()).isTrue();
            if (load != null) load.finishStopWindow();
            kafkaLink.snapshot(start, seconds);
        } finally {
            resume = System.nanoTime();
            if (owner.process().isAlive()) owner.signal("-CONT");
        }
        long pauseMs = TimeUnit.NANOSECONDS.toMillis(resume - start);
        assertThat(pauseMs).isBetween(seconds * 1_000L, seconds * 1_000L + 500);
        assertThat(owner.stopped()).isFalse();
        var pair = await().atMost(TIMEOUT).until(() -> stablePair(admin), ids -> ids.size() == 2);
        long resumeMs = elapsedMillis(resume);
        assertThat(pair).contains(members.getLast());
        if (seconds == 5) {
            assertThat(assignmentMs).isNegative();
            assertThat(readMs).isNegative();
            assertThat(pair).isEqualTo(members);
            assertThat(owner.assignments()).isEqualTo(initialOwner);
            assertThat(standby.assignments()).isEqualTo(initialStandby);
        } else if (seconds == 12) {
            assertThat(readMs).isPositive();
            assertThat(assignmentMs).isBetween(0L, readMs);
            // Expiry and rejoin are separate rebalances. Either process may own the single partition.
            await().atMost(TIMEOUT).untilAsserted(() -> {
                assertThat(owner.assignments()).isEqualTo(initialOwner + 1);
                assertThat(standby.assignments()).isEqualTo(initialStandby + 2);
            });
        }
        return new Handoff(readMs, assignmentMs, pauseMs, resumeMs, pair, pair.getFirst().equals(members.getLast()));
    }

    private static long elapsedMillis(long start) {
        return TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
    }

    // Owner first, idle member second. A transition during normal traffic must fail the check.
    private static List<String> stablePair(Admin admin) throws Exception {
        var group = admin.describeConsumerGroups(List.of(GROUP)).all().get(5, TimeUnit.SECONDS).get(GROUP);
        if (group.state() != ConsumerGroupState.STABLE || group.members().size() != 2) return List.of();
        var owner = group.members().stream().filter(m -> m.assignment().topicPartitions().contains(PARTITION))
                .findFirst().orElseThrow();
        var idle = group.members().stream().filter(m -> m.assignment().topicPartitions().isEmpty())
                .findFirst().orElseThrow();
        return List.of(owner.consumerId(), idle.consumerId());
    }

    private static StandbyAssignments assignments(StandbyWorker a, StandbyWorker b, List<String> members)
            throws IOException {
        return StandbyAssignments.read(GROUP, members, Files.readString(a.log()), Files.readString(b.log()));
    }

    private StandbyWorker secondWorker(Admin admin, StandbyWorker a, int sessionMs, int heartbeatMs,
                                       int port, boolean withLoad, boolean holdSync) throws Exception {
        if (holdSync) {
            await().atMost(WORKER_TIMEOUT).until(() -> a.assignments() > 0);
            var ids = memberIds(admin);
            assertThat(ids).hasSize(1);
            kafkaLink.holdNextSync(GROUP, ids.getFirst());
        }
        return standbyWorker("b", sessionMs, heartbeatMs, port, withLoad);
    }

    private StandbyWorker standbyWorker(String role, int sessionMs, int heartbeatMs, int port, boolean withLoad)
            throws IOException {
        Path storage = Files.createDirectory(directory.resolve(role));
        var command = javaCommand(NotificationLabApplication.class);
        command.addAll(applicationArguments("LOCAL_FCM", port, storage, kafkaLink.workerAddress(kafka)));
        if (withLoad) command.add("--logging.level.org.springframework.boot.web.embedded.tomcat.TomcatWebServer=INFO");
        command.addAll(List.of("--spring.kafka.consumer.properties[session.timeout.ms]=" + sessionMs,
                "--spring.kafka.consumer.properties[heartbeat.interval.ms]=" + heartbeatMs,
                "--logging.level.org.apache.kafka.clients.consumer.ConsumerConfig=INFO",
                "--logging.level.org.apache.kafka.clients.consumer.internals.ConsumerCoordinator=INFO",
                "--logging.level.org.springframework.kafka.listener=INFO"));
        return new StandbyWorker(launchWorker(command, role + ".log"), storage, directory.resolve(role + ".log"));
    }

    private record StandbyWorker(Process process, Path storage, Path log) implements AutoCloseable {
        private static final String WAITING = "waiting for a confirmed receipt";

        // Only the disposable child started by this test may be suspended.
        void signal(String signal) throws Exception {
            assertThat(process.toHandle().parent()).contains(ProcessHandle.current());
            assertThat(process.isAlive()).isTrue();
            var command = new ProcessBuilder("/bin/kill", signal, Long.toString(process.pid())).start();
            assertThat(command.waitFor(2, TimeUnit.SECONDS)).isTrue();
            assertThat(command.exitValue()).isZero();
        }

        boolean stopped() throws Exception {
            var command = new ProcessBuilder("/bin/ps", "-o", "stat=", "-p", Long.toString(process.pid())).start();
            assertThat(command.waitFor(2, TimeUnit.SECONDS)).isTrue();
            assertThat(command.exitValue()).isZero();
            return command.inputReader().readLine().strip().startsWith("T");
        }

        boolean sent(UUID id) { return Files.exists(storage.resolve("sent." + id)); }

        boolean waiting() throws IOException {
            return process.isAlive() && Files.readString(log).contains(WAITING);
        }

        void checkConfig(int sessionMs, int heartbeatMs) throws IOException {
            var config = Files.readString(log).lines().map(String::strip).toList();
            assertThat(config).contains("session.timeout.ms = " + sessionMs, "heartbeat.interval.ms = " + heartbeatMs,
                    "group.protocol = classic");
        }

        int assignments() throws IOException {
            return assignments(Files.readString(log));
        }

        static int assignments(String snapshot) {
            // Count Spring callbacks as well as Admin samples to catch a fast rejoin by the same member.
            return (int) snapshot.lines().filter(line -> line.contains(GROUP + ": partitions assigned:")).count();
        }

        @Override public void close() throws InterruptedException { stopWorker(process); }
    }

    // Time the completed synchronous write, independently of the offset observer's polling interval.
    private static final class AcceptanceProbe {
        final UUID target;
        final CompletableFuture<Long> accepted = new CompletableFuture<>();
        final CountDownLatch reply = new CountDownLatch(1);

        AcceptanceProbe(UUID target) { this.target = target; }

        void afterSync() throws IOException {
            accepted.complete(System.nanoTime());
            try {
                if (!reply.await(2, TimeUnit.SECONDS)) throw new IOException("Receipt observation timed out");
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new IOException(interrupted);
            }
        }
    }

    private static final class StandbyFcm implements AutoCloseable {
        private volatile AcceptanceProbe probe;
        private final HttpServer server;
        private final Path receipts;
        private final AtomicInteger calls = new AtomicInteger();
        private final AtomicReference<UUID> dropResponseFor = new AtomicReference<>();

        StandbyFcm(Path receipts) throws IOException {
            this.receipts = Files.createDirectory(receipts);
            server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            server.createContext("/send", exchange -> {
                try (exchange) {
                    calls.incrementAndGet();
                    UUID id = UUID.fromString(JSON.readTree(exchange.getRequestBody()).at("/message/data/smokeId").asText());
                    var receipt = new ProviderAcceptance(id, MESSAGE + "-" + id);
                    Files.write(receipts.resolve(id.toString()), JSON.writeValueAsBytes(receipt),
                            StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE, StandardOpenOption.SYNC);
                    var timing = probe;
                    if (timing != null && id.equals(timing.target)) timing.afterSync();
                    if (id.equals(dropResponseFor.get())) return;
                    byte[] body = JSON.writeValueAsBytes(Map.of("name", receipt.messageName()));
                    exchange.sendResponseHeaders(200, body.length);
                    exchange.getResponseBody().write(body);
                }
            });
            server.start();
        }

        int port() { return server.getAddress().getPort(); }

        ProviderAcceptance read(UUID id) throws IOException {
            return JSON.readValue(Files.readAllBytes(receipts.resolve(id.toString())), ProviderAcceptance.class);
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
        return launchApplication(command, logName);
    }

    private void verifyMysqlReport() throws IOException {
        var report = JSON.readTree(Files.readString(directory.resolve("realtime-db.json")));
        var sampling = report.required("sampling");
        assertThat(sampling.required("errors").asInt()).isZero();
        assertThat(sampling.required("samplerTerminated").asBoolean()).isTrue();
        assertThat(sampling.required("openRequests").asInt()).isZero();
        assertThat(sampling.required("enabled").asBoolean()).isEqualTo(pollRealtimeWaits);
        if (pollRealtimeWaits) {
            assertThat(sampling.required("queries").asInt()).isPositive();
        } else {
            assertThat(sampling.required("queries").asInt()).isZero();
            assertThat(sampling.required("observedEligibleCalls").asInt()).isZero();
        }
        var observations = sampling.required("rows");
        var histories = report.required("history");
        assertThat(observations.size()).isEqualTo(168);
        assertThat(histories.size()).isEqualTo(observations.size());
        int matched = 0;
        int bothTransitions = 0;
        for (int i = 0; i < histories.size(); i++) {
            var history = histories.get(i);
            assertThat(history.required("n").asInt()).isEqualTo(i + 1);
            assertThat(observations.get(i).required("failed").asBoolean()).isFalse();
            var status = history.required("status").asText();
            assertThat(status).isIn("MATCHED", "PARTIAL", "UNMATCHED", "EMPTY");
            int retained = history.required("historyRows").asInt();
            assertThat(retained).isBetween(0, 16);
            assertThat(status.equals("EMPTY")).isEqualTo(retained == 0);
            assertThat(history.required("queueUs").asLong()).isNotNegative();
            assertThat(history.required("historyQueryUs").asLong()).isNotNegative();
            if (history.required("advancedBefore").asBoolean()) assertThat(history.required("advanced").asBoolean()).isTrue();
            int tagged = history.required("taggedRows").asInt();
            assertThat(tagged).isBetween(0, retained);
            if (status.equals("MATCHED") || status.equals("PARTIAL")) {
                assertThat(tagged).isEqualTo(4);
                var auto = history.required("autoCommit");
                var disable = auto.required("disablePs");
                var restore = auto.required("restorePs");
                if (!disable.isNull()) assertThat(disable.asLong()).isPositive();
                if (!restore.isNull()) assertThat(restore.asLong()).isPositive();
                if (!disable.isNull() && !restore.isNull()) bothTransitions++;
            } else {
                assertThat(history.has("autoCommit")).isFalse();
            }
            if (status.equals("MATCHED")) matched++;
            System.out.println("FCM_MYSQL_ROW " + history + " " + observations.get(i));
        }
        assertThat(matched).as("complete admission and wait histories").isPositive();
        assertThat(bothTransitions).as("admissions with both auto-commit transitions").isPositive();
        ((com.fasterxml.jackson.databind.node.ObjectNode) sampling).remove("rows");
        ((com.fasterxml.jackson.databind.node.ObjectNode) report).remove("history");
        System.out.println("FCM_MYSQL " + report);
    }

    private StandbyWorker realtimeWorker(int mockPort) throws IOException {
        return realtimeWorker(mockPort, false);
    }

    private StandbyWorker realtimeWorker(int mockPort, boolean holdTenthResponse) throws IOException {
        var command = javaCommand(StandbyRealtimeProbe.TIMING
                ? RealtimeAdmissionProcess.class : NotificationLabApplication.class);
        if (holdTenthResponse) command.add(1, "-Dtest.realtime.holdResponseAt=10");
        if (SELECT_PROBE) command.add(1, "-Dtest.realtime.selectProbe=true");
        if (fixedGate() != null) command.add(1, "-Dtest.realtime.fixedGate=" + fixedGate());
        if (SELECT_HISTORY) command.add(1, "-Dtest.realtime.selectHistory=" + directory.resolve("app-history.json"));
        if (OBSERVE_JVM) command.add(1, "-Dtest.realtime.jfr=" + directory.resolve("realtime.jfr"));
        if (OBSERVE_MYSQL) {
            command.add(1, "-Dtest.realtime.pollWaits=" + pollRealtimeWaits);
            command.add(1, "-Dtest.realtime.mysqlPort=" + mysql.getMappedPort(3306));
            command.add(1, "-Dtest.realtime.report=" + directory.resolve("realtime-db.json"));
        }
        command.addAll(List.of("--server.port=0", "--server.address=127.0.0.1",
                "--spring.datasource.url=" + mysql.getJdbcUrl(), "--spring.datasource.username=" + mysql.getUsername(),
                "--spring.kafka.bootstrap-servers=" + kafka.getBootstrapServers(),
                "--app.traffic.lane=REALTIME", "--app.traffic.split-enabled=true",
                "--app.rate-limit.client-enabled=true", "--app.rate-limit.port=" + redis.getFirstMappedPort(),
                "--app.provider.mode=HTTP", "--app.provider.http.base-url=http://127.0.0.1:" + mockPort,
                "--logging.level.root=WARN", "--spring.main.banner-mode=off",
                "--logging.level.org.springframework.boot.web.embedded.tomcat.TomcatWebServer=INFO"));
        return new StandbyWorker(launchApplication(command, "realtime.log"), directory, directory.resolve("realtime.log"));
    }

    private Process launchApplication(List<String> command, String logName) throws IOException {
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
        return applicationArguments(provider, fakePort, storage, kafka.getBootstrapServers());
    }

    private List<String> applicationArguments(String provider, int fakePort, Path storage, String bootstrap)
            throws IOException {
        boolean local = provider.equals("LOCAL_FCM");
        var args = new ArrayList<>(List.of("--server.port=0", "--server.address=127.0.0.1",
                "--spring.datasource.url=" + mysql.getJdbcUrl(), "--spring.datasource.username=" + mysql.getUsername(),
                "--spring.kafka.bootstrap-servers=" + bootstrap,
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
