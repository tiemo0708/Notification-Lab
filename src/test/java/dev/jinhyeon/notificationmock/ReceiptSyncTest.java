package dev.jinhyeon.notificationmock;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Path;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.support.AbstractBeanDefinition;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.web.servlet.context.ServletWebServerApplicationContext;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

class ReceiptSyncTest {
    @TempDir Path directory;

    @ParameterizedTest
    @ValueSource(ints = {1, 5})
    void originalAndReplayWaitForTheCompletedCheckpoint(int size) throws Exception {
        var entered = new CountDownLatch(1);
        var allowSync = new CountDownLatch(1);
        var synced = new CountDownLatch(1);
        var allowReturn = new CountDownLatch(1);
        try (var app = start(size, realCheckpoint -> {
            entered.countDown();
            assertThat(allowSync.await(10, TimeUnit.SECONDS)).isTrue();
            realCheckpoint.run();
            synced.countDown();
            assertThat(allowReturn.await(10, TimeUnit.SECONDS)).isTrue();
        }); var http = HttpClient.newHttpClient()) {
            var endpoint = app.getBean(MockPushEndpoint.class);
            var requests = new ArrayList<HttpRequest>();
            var originals = new ArrayList<CompletableFuture<HttpResponse<String>>>();
            var firstHeaders = new CountDownLatch(1);
            HttpResponse.BodyHandler<String> observeHeaders = response -> {
                firstHeaders.countDown();
                return HttpResponse.BodyHandlers.ofString().apply(response);
            };
            try {
                var warmup = HttpRequest.newBuilder(uri(app, "/mock/stats")).GET().build();
                var connections = new ArrayList<CompletableFuture<HttpResponse<Void>>>();
                for (int i = 0; i < size + 1; i++) connections.add(http.sendAsync(warmup, HttpResponse.BodyHandlers.discarding()));
                CompletableFuture.allOf(connections.toArray(CompletableFuture[]::new)).get(5, TimeUnit.SECONDS);
                for (int i = 0; i < size; i++) {
                    requests.add(request(app));
                    originals.add(http.sendAsync(requests.get(i), observeHeaders));
                }
                assertThat(entered.await(5, TimeUnit.SECONDS)).isTrue();
                var replay = http.sendAsync(requests.getFirst(), observeHeaders);
                await().atMost(Duration.ofSeconds(5)).until(() -> endpoint.stats().requests() == size + 1);
                assertThat(firstHeaders.await(150, TimeUnit.MILLISECONDS)).isFalse();
                assertThat(originals).noneMatch(CompletableFuture::isDone);
                assertThat(replay).isNotDone();
                assertThat(endpoint.stats().accepted()).isZero();
                allowSync.countDown();
                assertThat(synced.await(5, TimeUnit.SECONDS)).isTrue();
                assertThat(firstHeaders.await(150, TimeUnit.MILLISECONDS)).isFalse();
                assertThat(originals).noneMatch(CompletableFuture::isDone);
                assertThat(replay).isNotDone();
                allowReturn.countDown();
                for (var original : originals) assertThat(original.get(5, TimeUnit.SECONDS).statusCode()).isEqualTo(202);
                var repeated = replay.get(5, TimeUnit.SECONDS);
                assertThat(repeated.statusCode()).isEqualTo(202);
                assertThat(repeated.body()).isEqualTo(originals.getFirst().join().body());
                assertThat(endpoint.receiptSyncs().get(size)).isEqualTo(1L);
                assertThat(endpoint.stats().storedAcceptances()).isEqualTo(size);
                assertThat(endpoint.stats().idempotencyReplays()).isEqualTo(1);
            } finally {
                allowSync.countDown();
                allowReturn.countDown();
            }
        }
    }

    @Test
    void oneRemainingPlaceAdmitsOneKeyAndReplaysItAfterAPartialGroup() throws Exception {
        try (var app = start(5, SqlAction::run, "--mock.http.idempotency-capacity=1");
             var http = HttpClient.newHttpClient()) {
            var keys = List.of(request(app), request(app));
            var calls = keys.stream().map(key -> http.sendAsync(key, HttpResponse.BodyHandlers.ofString())).toList();
            int acceptedIndex = calls.getFirst().get(5, TimeUnit.SECONDS).statusCode() == 202 ? 0 : 1;
            var accepted = calls.get(acceptedIndex).get(5, TimeUnit.SECONDS);
            var rejected = calls.get(1 - acceptedIndex).get(5, TimeUnit.SECONDS);
            assertThat(accepted.statusCode()).isEqualTo(202);
            assertThat(rejected.statusCode()).isEqualTo(503);
            assertThat(rejected.body()).contains("MOCK_IDEMPOTENCY_CAPACITY");
            assertThat(http.send(keys.get(acceptedIndex), HttpResponse.BodyHandlers.ofString()).body()).isEqualTo(accepted.body());
            assertThat(app.getBean(MockPushEndpoint.class).receiptSyncs()).containsEntry(1, 1L).containsEntry(5, 0L);
        }
    }

    @Test
    void failedGroupReturnsUnavailableAndNeverReplaysUnconfirmedRows() throws Exception {
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        try (var app = start(5, realCheckpoint -> {
            entered.countDown();
            assertThat(release.await(10, TimeUnit.SECONDS)).isTrue();
            throw new SQLException("Injected checkpoint failure");
        }); var http = HttpClient.newHttpClient()) {
            var endpoint = app.getBean(MockPushEndpoint.class);
            var first = request(app);
            var calls = new ArrayList<CompletableFuture<HttpResponse<String>>>();
            try {
                for (int i = 0; i < 5; i++) calls.add(http.sendAsync(i == 0 ? first : request(app), HttpResponse.BodyHandlers.ofString()));
                assertThat(entered.await(5, TimeUnit.SECONDS)).isTrue();
                calls.add(http.sendAsync(first, HttpResponse.BodyHandlers.ofString()));
                await().atMost(Duration.ofSeconds(5)).until(() -> endpoint.stats().requests() == 6);
            } finally {
                release.countDown();
            }
            for (var call : calls) {
                var result = call.get(5, TimeUnit.SECONDS);
                assertThat(result.statusCode()).isEqualTo(503);
                assertThat(result.body()).contains("MOCK_IDEMPOTENCY_STORAGE_UNAVAILABLE");
            }
            assertThat(http.send(request(app), HttpResponse.BodyHandlers.ofString()).statusCode()).isEqualTo(503);
            assertThat(endpoint.stats().accepted()).isZero();
            assertThat(endpoint.stats().storedAcceptances()).isZero();
            assertThat(endpoint.receiptSyncs().values()).containsOnly(0L);
        }
    }

    @FunctionalInterface
    private interface SqlAction { void run() throws SQLException; }

    @FunctionalInterface
    private interface Checkpoint { void run(SqlAction realCheckpoint) throws Exception; }

    private ServletWebServerApplicationContext start(int size, Checkpoint checkpoint, String... overrides) {
        var spring = new SpringApplication(MockServerApplication.class);
        spring.setDefaultProperties(Map.of("spring.config.name", "mock-server"));
        spring.addInitializers(ctx -> ctx.addBeanFactoryPostProcessor(factory -> {
            var definition = (AbstractBeanDefinition) factory.getBeanDefinition("mockAcceptanceStore");
            definition.setInstanceSupplier(() -> {
                try {
                    return new MockAcceptanceStore(factory.getBean(HttpMockProperties.class)) {
                        @Override void checkpoint() throws SQLException {
                            try {
                                checkpoint.run(super::checkpoint);
                            } catch (SQLException ex) {
                                throw ex;
                            } catch (Exception ex) {
                                throw new SQLException(ex);
                            }
                        }
                    };
                } catch (java.io.IOException | SQLException ex) {
                    throw new IllegalStateException(ex);
                }
            });
        }));
        var args = new ArrayList<>(List.of("--server.port=0", "--mock.http.response-delay-ms=0",
                "--mock.http.max-in-flight=8", "--mock.http.receipt-sync-batch-size=" + size,
                "--mock.http.receipt-sync-wait-ms=100", "--mock.http.idempotency-file=" + directory.resolve("receipts"),
                "--logging.level.root=WARN", "--spring.main.banner-mode=off"));
        args.addAll(List.of(overrides));
        return (ServletWebServerApplicationContext) spring.run(args.toArray(String[]::new));
    }

    private static URI uri(ServletWebServerApplicationContext app, String path) {
        return URI.create("http://127.0.0.1:" + app.getWebServer().getPort() + path);
    }

    private static HttpRequest request(ServletWebServerApplicationContext app) {
        var key = UUID.randomUUID().toString();
        var body = """
                {"notificationId":"%s","recipientId":"synthetic","title":"test","body":"test"}
                """.formatted(key);
        return HttpRequest.newBuilder(uri(app, "/pushes")).timeout(Duration.ofSeconds(15))
                .header("Content-Type", "application/json").header("Idempotency-Key", key)
                .POST(HttpRequest.BodyPublishers.ofString(body)).build();
    }
}
