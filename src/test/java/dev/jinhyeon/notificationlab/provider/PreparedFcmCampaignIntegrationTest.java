package dev.jinhyeon.notificationlab.provider;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.github.dockerjava.api.model.PortBinding;
import com.github.dockerjava.api.model.Ports;
import com.sun.net.httpserver.HttpServer;
import dev.jinhyeon.notificationlab.NotificationLabApplication;
import dev.jinhyeon.notificationlab.config.FcmLabProperties;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.web.servlet.context.ServletWebServerApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Primary;
import org.springframework.jdbc.core.JdbcTemplate;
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
    private static final Duration TIMEOUT = Duration.ofSeconds(20);
    private static final ObjectMapper JSON = new ObjectMapper();

    @Container
    static final MySQLContainer<?> MYSQL = loopback(new MySQLContainer<>("mysql:8.4.8")
            .withDatabaseName("notification_lab").withUsername("notification_test")
            .withPassword(UUID.randomUUID().toString()).withCommand("--default-time-zone=+00:00"));
    @Container
    static final KafkaContainer KAFKA = loopback(new KafkaContainer("apache/kafka:4.0.2")
            .withEnv("KAFKA_HEAP_OPTS", "-Xms256m -Xmx512m"));
    @Container
    static final GenericContainer<?> REDIS = loopback(new GenericContainer<>("redis:7.4.11-alpine").withExposedPorts(6379));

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
             var admin = Admin.create(Map.of("bootstrap.servers", KAFKA.getBootstrapServers()))) {
            UUID mockCampaign;
            UUID queuedMockCampaign;
            try (var mockApp = start("HTTP", fake.getAddress().getPort())) {
                mockCampaign = create(http, mockApp, 1, "same-key");
                queuedMockCampaign = create(http, mockApp, 1, "queued-mock");
                assertThat(post(http, mockApp, "/campaigns/" + queuedMockCampaign + "/start", null, null).statusCode())
                        .isEqualTo(202);
            }
            try (var app = start("FCM", fake.getAddress().getPort())) {
                var db = app.getBean(JdbcTemplate.class);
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
                var stored = db.queryForMap("""
                        SELECT provider_kind, accepted_at, receipt FROM prepared_campaign_batch WHERE campaign_id=?
                        """, id.toString());
                assertThat(stored.get("provider_kind")).isEqualTo("FCM");
                assertThat(stored.get("accepted_at")).isNotNull();
                assertThat(JSON.readTree((byte[]) stored.get("receipt"))).isEqualTo(
                        JSON.valueToTree(Map.of("notificationId", id.toString(), "providerMessageId", MESSAGE)));
                assertThat(db.queryForObject("""
                        SELECT COUNT(*) FROM prepared_campaign_batch WHERE campaign_id=? AND published_at IS NULL
                        """, Integer.class, queuedMockCampaign.toString())).isEqualTo(1);

                assertThat(post(http, app, "/campaigns/" + id + "/start", null, null).statusCode()).isEqualTo(200);
                try (var producer = new KafkaProducer<>(Map.of("bootstrap.servers", KAFKA.getBootstrapServers()),
                        new StringSerializer(), new StringSerializer())) {
                    producer.send(new ProducerRecord<>(TOPIC, 0, id.toString(), "0")).get(5, TimeUnit.SECONDS);
                }
                await().atMost(TIMEOUT).until(() -> committed(admin) == 2);
                assertThat(attempts.get()).isEqualTo(1);

                UUID blocked = create(http, app, 1, "fcm-second");
                assertThat(post(http, app, "/campaigns/" + blocked + "/start", null, null).statusCode()).isEqualTo(202);
                var listeners = app.getBean(KafkaListenerEndpointRegistry.class);
                await().atMost(TIMEOUT).until(() -> !listeners.getListenerContainer(GROUP).isRunning());
                assertThat(committed(admin)).isEqualTo(2);
                assertThat(attempts.get()).isEqualTo(1);
                assertThat(db.queryForObject("""
                        SELECT COUNT(*) FROM prepared_campaign_batch WHERE campaign_id=? AND receipt IS NULL
                        """, Integer.class, blocked.toString())).isEqualTo(1);
            }
        } finally {
            fake.stop(0);
        }
    }

    private ServletWebServerApplicationContext start(String provider, int fakePort) throws Exception {
        var args = new ArrayList<>(List.of("--server.port=0", "--server.address=127.0.0.1",
                "--spring.datasource.url=" + MYSQL.getJdbcUrl(), "--spring.datasource.username=" + MYSQL.getUsername(),
                "--spring.datasource.password=" + MYSQL.getPassword(), "--spring.kafka.bootstrap-servers=" + KAFKA.getBootstrapServers(),
                "--app.traffic.lane=CAMPAIGN", "--app.traffic.split-enabled=true", "--app.campaign.prepared.enabled=true",
                "--app.rate-limit.client-enabled=true", "--app.rate-limit.port=" + REDIS.getFirstMappedPort(),
                "--app.provider.mode=" + provider, "--logging.level.root=WARN", "--spring.main.banner-mode=off"));
        var builder = new SpringApplicationBuilder(NotificationLabApplication.class);
        if (provider.equals("FCM")) {
            args.addAll(List.of("--app.delivery.max-attempts=1", "--app.provider.fcm.project-id=" + PROJECT,
                    "--app.provider.fcm.device-token-file=" + Files.writeString(directory.resolve("device"), "synthetic_emulator_registration_token"),
                    "--app.provider.fcm.access-token-file=" + Files.writeString(directory.resolve("access"), "synthetic.oauth.access.token"),
                    "--app.provider.fcm.send-marker=" + directory.resolve("sent"),
                    "--test.fcm.endpoint=http://127.0.0.1:" + fakePort + "/send"));
            builder.sources(FakeEndpoint.class);
        } else {
            args.addAll(List.of("--app.async.worker-enabled=false", "--app.async.relay-enabled=false"));
        }
        return (ServletWebServerApplicationContext) builder.run(args.toArray(String[]::new));
    }

    @TestConfiguration(proxyBeanMethods = false)
    static class FakeEndpoint {
        @Bean
        @Primary
        FcmPushProvider testFcmPushProvider(FcmLabProperties settings, ObjectMapper mapper,
                                           @Value("${test.fcm.endpoint}") URI endpoint) {
            return new FcmPushProvider(settings, mapper, endpoint);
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
        var offset = offsets.get(new TopicPartition(TOPIC, 0));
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
