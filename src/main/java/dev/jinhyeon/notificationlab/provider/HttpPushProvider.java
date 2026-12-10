package dev.jinhyeon.notificationlab.provider;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import dev.jinhyeon.notificationlab.config.ProviderProperties;
import dev.jinhyeon.notificationprotocol.PreparedPushBatch;
import java.io.IOException;
import java.net.SocketTimeoutException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;
import org.apache.hc.client5.http.classic.methods.HttpPost;
import org.apache.hc.client5.http.config.ConnectionConfig;
import org.apache.hc.client5.http.config.RequestConfig;
import org.apache.hc.client5.http.impl.classic.CloseableHttpClient;
import org.apache.hc.client5.http.impl.classic.HttpClients;
import org.apache.hc.client5.http.impl.io.PoolingHttpClientConnectionManager;
import org.apache.hc.client5.http.impl.io.PoolingHttpClientConnectionManagerBuilder;
import org.apache.hc.core5.http.ClassicHttpResponse;
import org.apache.hc.core5.http.ConnectionRequestTimeoutException;
import org.apache.hc.core5.http.ContentType;
import org.apache.hc.core5.http.io.entity.ByteArrayEntity;
import org.apache.hc.core5.io.CloseMode;
import org.apache.hc.core5.pool.PoolConcurrencyPolicy;
import org.apache.hc.core5.pool.PoolStats;
import org.apache.hc.core5.util.Timeout;

/** Local simulator adapter. One invocation makes at most one HTTP attempt. */
public final class HttpPushProvider implements PushProvider, AutoCloseable {
    public static final int MAX_BATCH_ITEMS = 5;
    private static final int MAX_RESPONSE_BYTES = 8192;
    private final ProviderProperties.Http settings;
    private final ObjectMapper mapper;
    private final PoolingHttpClientConnectionManager pool;
    private final CloseableHttpClient client;
    private final Semaphore admission;
    private final ScheduledThreadPoolExecutor deadlines;
    private final Set<HttpPost> active = ConcurrentHashMap.newKeySet();
    private final AtomicBoolean closed = new AtomicBoolean();

    public HttpPushProvider(ProviderProperties.Http settings, ObjectMapper mapper) {
        this.settings = settings;
        this.mapper = mapper;
        this.admission = new Semaphore(settings.maxConnections() + settings.maxPending());
        this.pool = PoolingHttpClientConnectionManagerBuilder.create()
                .setPoolConcurrencyPolicy(PoolConcurrencyPolicy.STRICT)
                .setMaxConnTotal(settings.maxConnections()).setMaxConnPerRoute(settings.maxConnections())
                .setDefaultConnectionConfig(ConnectionConfig.custom()
                        .setConnectTimeout(Timeout.ofMilliseconds(settings.connectTimeoutMs()))
                        .setSocketTimeout(Timeout.ofMilliseconds(settings.responseTimeoutMs())).build()).build();
        this.client = HttpClients.custom().setConnectionManager(pool)
                .setDefaultRequestConfig(RequestConfig.custom()
                        .setConnectionRequestTimeout(Timeout.ofMilliseconds(settings.acquireTimeoutMs()))
                        .setResponseTimeout(Timeout.ofMilliseconds(settings.responseTimeoutMs())).build())
                .disableAutomaticRetries().disableRedirectHandling().disableCookieManagement()
                .disableContentCompression().build();
        this.deadlines = new ScheduledThreadPoolExecutor(1, runnable -> {
            var thread = new Thread(runnable, "http-mock-deadline");
            thread.setDaemon(true);
            return thread;
        });
        deadlines.setRemoveOnCancelPolicy(true);
    }

    @Override
    public PushResult send(PushRequest request) {
        return exchange("/pushes", request.notificationId().toString(), request,
                HttpPushProvider::readAcceptance, Function.identity());
    }

    public List<PushResult> sendBatch(List<PushRequest> requests) {
        if (requests.isEmpty() || requests.size() > MAX_BATCH_ITEMS) throw new IllegalArgumentException("Invalid Mock batch size");
        var items = new ArrayList<BatchItem>(requests.size());
        var keys = new HashSet<UUID>();
        for (var request : requests) {
            UUID key = request.notificationId();
            if (key == null || !keys.add(key)) throw new IllegalArgumentException("Expected distinct Mock idempotency keys");
            items.add(new BatchItem(key, request));
        }
        return exchange("/pushes/batch", null, new BatchRequest(items), json -> readBatch(json, items),
                error -> Collections.nCopies(items.size(), retry(error.errorCode())));
    }

    public record PreparedAcceptance(byte[] receipt, boolean replayed) { }

    public PreparedAcceptance sendPrepared(byte[] payload, int targets) {
        return exchange(PreparedPushBatch.PATH, post -> {
            post.setHeader(PreparedPushBatch.TARGET_COUNT_HEADER, Integer.toString(targets));
            post.setEntity(new ByteArrayEntity(payload, ContentType.APPLICATION_OCTET_STREAM));
        }, PreparedPushBatch.MAX_RESPONSE_BYTES, (response, body) -> {
            var header = response.getFirstHeader(PreparedPushBatch.REPLAY_HEADER);
            if (header == null || !Set.of("true", "false").contains(header.getValue())) {
                throw new IllegalStateException("Prepared Mock response has no valid replay status");
            }
            return new PreparedAcceptance(body, Boolean.parseBoolean(header.getValue()));
        }, failure -> { throw new IllegalStateException("Prepared Mock delivery failed: " + failure.errorCode()); });
    }

    @FunctionalInterface
    private interface RequestBody {
        void write(HttpPost post) throws IOException;
    }

    private <T> T exchange(String path, String key, Object payload, Function<JsonNode, T> readAccepted,
                           Function<PushResult, T> failed) {
        return exchange(path, post -> {
            if (key != null) post.setHeader("Idempotency-Key", key);
            post.setEntity(new ByteArrayEntity(mapper.writeValueAsBytes(payload), ContentType.APPLICATION_JSON));
        }, MAX_RESPONSE_BYTES, (response, bytes) -> readAccepted.apply(
                mapper.reader().with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS).readTree(bytes)), failed);
    }

    @FunctionalInterface
    private interface Acceptance<T> {
        T read(ClassicHttpResponse response, byte[] body) throws IOException;
    }

    private <T> T exchange(String path, RequestBody requestBody, int limit, Acceptance<T> readAccepted,
                           Function<PushResult, T> failed) {
        if (Thread.currentThread().isInterrupted()) return failed.apply(retry("HTTP_INTERRUPTED"));
        if (closed.get()) return failed.apply(retry("HTTP_CLIENT_CLOSED"));
        if (!admission.tryAcquire()) return failed.apply(retry("HTTP_CLIENT_BUSY"));
        var post = new HttpPost(settings.baseUrl().resolve(path));
        var expired = new AtomicBoolean();
        java.util.concurrent.ScheduledFuture<?> deadline = null;
        ClassicHttpResponse response = null;
        active.add(post);
        try {
            if (closed.get()) return failed.apply(retry("HTTP_CLIENT_CLOSED"));
            requestBody.write(post);
            // At most maxConnections + maxPending scheduled tasks; cancellation removes completed tasks.
            deadline = deadlines.schedule(() -> {
                expired.set(true);
                post.cancel();
            }, settings.deadlineMs(), TimeUnit.MILLISECONDS);
            response = client.executeOpen(null, post, null);
            int status = response.getCode();
            if (status != 202) {
                post.cancel(); // Never drain an arbitrary error/redirect body or follow a Location.
                return failed.apply(readFailure(status));
            }
            if (response.getEntity() == null) return failed.apply(retry("HTTP_UNKNOWN_RESPONSE"));
            byte[] body = response.getEntity().getContent().readNBytes(limit + 1);
            if (body.length > limit) {
                post.cancel();
                return failed.apply(retry("HTTP_UNKNOWN_RESPONSE"));
            }
            T decoded = readAccepted.read(response, body);
            return expired.get() ? failed.apply(retry("HTTP_UNKNOWN_DEADLINE")) : decoded;
        } catch (ConnectionRequestTimeoutException failure) {
            return failed.apply(retry("HTTP_POOL_TIMEOUT"));
        } catch (SocketTimeoutException failure) {
            return failed.apply(retry("HTTP_UNKNOWN_TIMEOUT"));
        } catch (IOException failure) {
            return failed.apply(retry(expired.get() ? "HTTP_UNKNOWN_DEADLINE" : "HTTP_UNKNOWN_IO"));
        } catch (java.util.concurrent.RejectedExecutionException failure) {
            return failed.apply(retry("HTTP_CLIENT_CLOSED"));
        } finally {
            if (response != null) {
                try { response.close(); } catch (IOException ignored) { /* No exception payload logging. */ }
            }
            if (deadline != null) deadline.cancel(false);
            active.remove(post);
            admission.release();
        }
    }

    private static List<PushResult> readBatch(JsonNode json, List<BatchItem> expected) {
        var rows = json == null ? null : json.get("results");
        var invalid = Collections.nCopies(expected.size(), retry("HTTP_UNKNOWN_RESPONSE"));
        if (rows == null || !rows.isArray() || rows.size() != expected.size()) return invalid;
        var results = new ArrayList<PushResult>(expected.size());
        var receipts = new HashSet<String>();
        for (int i = 0; i < expected.size(); i++) {
            var row = rows.get(i);
            if (!row.path("notificationId").asText().equals(expected.get(i).idempotencyKey().toString())) return invalid;
            var status = row.path("status");
            if (!status.isIntegralNumber() || !status.canConvertToInt()) return invalid;
            int code = status.intValue();
            if (code != 202 && (code < 400 || code > 599)) return invalid;
            var result = code == 202 ? readAcceptance(row) : readFailure(code);
            if (result.providerMessageId() != null && !receipts.add(result.providerMessageId())) return invalid;
            results.add(result);
        }
        return results;
    }

    private static PushResult readAcceptance(JsonNode json) {
        var id = json == null ? null : json.get("providerMessageId");
        // Accept only the local mock's generated identifier, never arbitrary response contents.
        if (id == null || !id.isTextual() || !id.asText().matches("http-mock-[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}")) {
            return retry("HTTP_UNKNOWN_RESPONSE");
        }
        return new PushResult(PushResult.Outcome.ACCEPTED, id.asText(), null);
    }

    private static PushResult readFailure(int status) {
        if (status == 429 || status >= 500 && status <= 599) return retry("HTTP_STATUS_" + status);
        if (status >= 400 && status <= 499 && status != 408) {
            return new PushResult(PushResult.Outcome.PERMANENT_FAILURE, null, "HTTP_STATUS_" + status);
        }
        return retry("HTTP_UNKNOWN_STATUS");
    }

    private record BatchItem(UUID idempotencyKey, PushRequest notification) { }
    private record BatchRequest(List<BatchItem> items) { }

    private static PushResult retry(String code) {
        return new PushResult(PushResult.Outcome.RETRYABLE_FAILURE, null, code);
    }

    PoolStats poolStats() { return pool.getTotalStats(); }
    int pendingDeadlines() { return deadlines.getQueue().size(); }

    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) return;
        active.forEach(HttpPost::cancel);
        client.close(CloseMode.IMMEDIATE);
        deadlines.shutdownNow();
    }
}
