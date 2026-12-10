package dev.jinhyeon.notificationmock;

import static org.assertj.core.api.Assertions.assertThat;

import dev.jinhyeon.notificationprotocol.PreparedPushBatch;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.boot.web.servlet.context.ServletWebServerApplicationContext;

class PreparedPushEndpointTest {
    @TempDir
    Path journal;

    @Test
    void reopensTheSameRecipientReceiptsAndRejectsAConflictingBatch() throws Exception {
        var plan = new PreparedPushBatch.Plan(UUID.randomUUID(), 1001, 1000);
        byte[] body = PreparedPushBatch.request(plan, 0, "synthetic message");
        byte[] saved;
        try (var first = start(plan); var client = HttpClient.newHttpClient()) {
            var response = post(client, first, body);
            assertThat(response.statusCode()).isEqualTo(202);
            assertThat(response.headers().firstValue("X-Idempotent-Replay")).contains("false");
            saved = response.body();
            assertThat(PreparedPushBatch.validReceipt(plan, 0, PreparedPushBatch.hash(body), saved)).isTrue();
            assertThat(Files.readAllBytes(journal.resolve(plan.campaign().toString()).resolve("0.receipt")))
                    .isEqualTo(saved);
        }
        try (var recovered = start(plan); var client = HttpClient.newHttpClient()) {
            var replay = post(client, recovered, body);
            assertThat(replay.statusCode()).isEqualTo(202);
            assertThat(replay.headers().firstValue("X-Idempotent-Replay")).contains("true");
            assertThat(replay.body()).isEqualTo(saved);
            assertThat(post(client, recovered, PreparedPushBatch.request(plan, 0, "different message")).statusCode())
                    .isEqualTo(409);
            byte[] invalid = PreparedPushBatch.request(plan, 1, "synthetic message");
            invalid[invalid.length - 1] ^= 1;
            assertThat(post(client, recovered, invalid).statusCode()).isEqualTo(400);
            assertThat(journal.resolve(plan.campaign().toString()).resolve("1.receipt")).doesNotExist();
        }
    }

    private ServletWebServerApplicationContext start(PreparedPushBatch.Plan plan) {
        return MockServerApplication.start("--server.port=0", "--mock.http.idempotency-file=:memory:",
                "--mock.prepared.enabled=true", "--mock.prepared.campaign=" + plan.campaign(),
                "--mock.prepared.targets=" + plan.targets(), "--mock.prepared.page-size=" + plan.pageSize(),
                "--mock.prepared.journal=" + journal, "--logging.level.root=WARN");
    }

    private static HttpResponse<byte[]> post(HttpClient client, ServletWebServerApplicationContext app, byte[] body)
            throws Exception {
        URI uri = URI.create("http://127.0.0.1:" + app.getWebServer().getPort() + PreparedPushBatch.PATH);
        var request = HttpRequest.newBuilder(uri).timeout(Duration.ofSeconds(5))
                .header("Content-Type", "application/octet-stream")
                .POST(HttpRequest.BodyPublishers.ofByteArray(body)).build();
        return client.send(request, HttpResponse.BodyHandlers.ofByteArray());
    }
}
