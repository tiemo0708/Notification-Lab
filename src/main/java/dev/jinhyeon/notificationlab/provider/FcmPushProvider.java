package dev.jinhyeon.notificationlab.provider;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import dev.jinhyeon.notificationlab.config.FcmLabProperties;
import java.io.IOException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;
import org.apache.hc.client5.http.classic.methods.HttpPost;
import org.apache.hc.client5.http.config.ConnectionConfig;
import org.apache.hc.client5.http.config.RequestConfig;
import org.apache.hc.client5.http.impl.classic.CloseableHttpClient;
import org.apache.hc.client5.http.impl.classic.HttpClients;
import org.apache.hc.client5.http.impl.io.PoolingHttpClientConnectionManagerBuilder;
import org.apache.hc.core5.http.ClassicHttpResponse;
import org.apache.hc.core5.http.ContentType;
import org.apache.hc.core5.http.io.entity.ByteArrayEntity;
import org.apache.hc.core5.io.CloseMode;
import org.apache.hc.core5.util.Timeout;

/** One live FCM HTTP v1 send. Only the loopback mock permits retried attempts. */
public final class FcmPushProvider implements PushProvider, AutoCloseable {
    public static final String LAB_RECIPIENT = "fcm-smoke-emulator";
    private static final String OUTCOME_UNKNOWN = "FCM_OUTCOME_UNKNOWN";
    private static final String SEND_LIMIT_REACHED = "FCM_LAB_SEND_LIMIT_REACHED";
    private static final int MAX_RESPONSE = 8192;
    private final ObjectMapper mapper;
    private final URI endpoint;
    private final String projectId;
    private final String deviceToken;
    private final String accessToken;
    private final Path sendMarker;
    private final boolean loopbackMock;
    private final boolean perNotificationMarkers;
    private final CloseableHttpClient client;
    private final ScheduledThreadPoolExecutor deadlines = new ScheduledThreadPoolExecutor(1, task -> {
        var thread = new Thread(task, "fcm-lab-deadline");
        thread.setDaemon(true);
        return thread;
    });

    public FcmPushProvider(FcmLabProperties settings, ObjectMapper mapper) {
        this(settings, mapper, settings.mockPort() == null
                ? URI.create("https://fcm.googleapis.com/v1/projects/" + settings.projectId() + "/messages:send")
                : URI.create("http://127.0.0.1:" + settings.mockPort() + "/send"), settings.mockPort() != null);
    }

    FcmPushProvider(FcmLabProperties settings, ObjectMapper mapper, URI endpoint) {
        this(settings, mapper, endpoint, false);
    }

    FcmPushProvider(FcmLabProperties settings, ObjectMapper mapper, URI endpoint, boolean perNotificationMarkers) {
        this.mapper = mapper;
        this.endpoint = endpoint;
        this.loopbackMock = "http".equals(endpoint.getScheme()) && "127.0.0.1".equals(endpoint.getHost());
        if (perNotificationMarkers && !loopbackMock) {
            throw new IllegalArgumentException("Separate FCM markers require the loopback mock");
        }
        this.perNotificationMarkers = perNotificationMarkers;
        this.projectId = settings.projectId();
        this.deviceToken = settings.mockPort() == null
                ? readToken(settings.deviceTokenFile(), Pattern.compile("[A-Za-z0-9:_-]{32,4096}"), 4096)
                : "synthetic_emulator_registration_token";
        this.accessToken = settings.mockPort() == null
                ? readToken(settings.accessTokenFile(), Pattern.compile("[A-Za-z0-9._~+/=-]{20,8192}"), 8192)
                : "synthetic.oauth.access.token";
        this.sendMarker = settings.sendMarker();
        var connections = PoolingHttpClientConnectionManagerBuilder.create()
                .setMaxConnTotal(1).setMaxConnPerRoute(1)
                .setDefaultConnectionConfig(ConnectionConfig.custom().setConnectTimeout(Timeout.ofSeconds(3))
                        .setSocketTimeout(Timeout.ofSeconds(5)).build()).build();
        this.client = HttpClients.custom().setConnectionManager(connections)
                .setDefaultRequestConfig(RequestConfig.custom().setConnectionRequestTimeout(Timeout.ofSeconds(1))
                        .setResponseTimeout(Timeout.ofSeconds(5)).build())
                .disableAutomaticRetries().disableRedirectHandling().disableCookieManagement()
                .disableContentCompression().build();
        deadlines.setRemoveOnCancelPolicy(true);
    }

    @Override
    public PushResult send(PushRequest request) {
        return sendPrepared(request, 0).result();
    }

    public record Rejection(int httpStatus, Duration retryDelay) { }
    public record Attempt(PushResult result, Rejection rejection) {
        private Attempt(PushResult result) { this(result, null); }
    }

    public Path markerFor(UUID notificationId) {
        return perNotificationMarkers ? sendMarker.resolveSibling(sendMarker.getFileName() + "." + notificationId)
                : sendMarker;
    }

    public boolean exhaustedMockRetries(int rejections) {
        return loopbackMock && rejections == FcmRetryPolicy.MAX_ATTEMPTS;
    }

    public Attempt sendPrepared(PushRequest request, int previousRejections) {
        if (!LAB_RECIPIENT.equals(request.recipientId())) return new Attempt(permanent("FCM_LAB_TARGET_NOT_ALLOWED"));
        if (Thread.currentThread().isInterrupted()) return new Attempt(transientFailure("FCM_INTERRUPTED"));
        Path marker = markerFor(request.notificationId());
        if (previousRejections != 0) {
            if (!loopbackMock || previousRejections < 0 || previousRejections >= FcmRetryPolicy.MAX_ATTEMPTS
                    || !ownsMarker(request.notificationId())) {
                return new Attempt(permanent("FCM_LAB_RETRY_NOT_ALLOWED"));
            }
            marker = marker.resolveSibling(marker.getFileName() + ".retry-" + previousRejections);
        }
        var post = new HttpPost(endpoint);
        try {
            // Only the synthetic correlation ID crosses the lab boundary.
            post.setEntity(new ByteArrayEntity(mapper.writeValueAsBytes(Map.of("message", Map.of(
                    "token", deviceToken, "data", Map.of("smokeId", request.notificationId().toString())))),
                    ContentType.APPLICATION_JSON));
            post.setHeader("Authorization", "Bearer " + accessToken);
            // Retain the marker even if the response is lost or MySQL fails after FCM accepted.
            Files.writeString(marker, request.notificationId().toString(), StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE);
        } catch (FileAlreadyExistsException used) {
            return new Attempt(permanent(SEND_LIMIT_REACHED));
        } catch (IOException unavailable) {
            return new Attempt(permanent("FCM_LAB_PREPARATION_FAILED"));
        }
        return executeOnce(post, previousRejections + 1);
    }

    public boolean isAcceptanceUnknown(UUID notificationId, PushResult result) {
        if (OUTCOME_UNKNOWN.equals(result.errorCode())) return true;
        return SEND_LIMIT_REACHED.equals(result.errorCode()) && ownsMarker(notificationId);
    }

    private boolean ownsMarker(UUID notificationId) {
        // The marker can outlive a worker that could not commit its result.
        String id = notificationId.toString();
        try (var marker = Files.newInputStream(markerFor(notificationId))) {
            return id.equals(new String(marker.readNBytes(id.length() + 1), StandardCharsets.US_ASCII));
        } catch (IOException unavailable) {
            return false;
        }
    }

    private Attempt executeOnce(HttpPost post, int attempt) {
        var deadline = deadlines.schedule(post::cancel, 10, TimeUnit.SECONDS);
        Attempt observed = null;
        try (var response = client.executeOpen(null, post, null)) {
            observed = classify(response, attempt);
            if (observed.result().outcome() != PushResult.Outcome.ACCEPTED) post.cancel();
        } catch (IOException failure) {
            // Closing a cancelled response can try to drain the body on a closed socket.
            // A close failure must not erase a status or a receipt we already validated.
            if (observed == null) return new Attempt(transientFailure(OUTCOME_UNKNOWN));
        } finally {
            deadline.cancel(false);
        }
        return observed;
    }

    private Attempt classify(ClassicHttpResponse response, int attempt) throws IOException {
        int status = response.getCode();
        if (status == 429 || status == 503) {
            var retryAfter = response.getFirstHeader("Retry-After");
            Duration delay = loopbackMock ? FcmRetryPolicy.delay(status, attempt,
                    retryAfter == null ? null : retryAfter.getValue(), Instant.now()) : Duration.ZERO;
            return new Attempt(transientFailure("FCM_HTTP_" + status), new Rejection(status, delay));
        }
        if (status == 408 || status >= 500) return new Attempt(transientFailure("FCM_HTTP_" + status));
        if (status >= 400) return new Attempt(permanent("FCM_HTTP_" + status));
        if (status == 200 && response.getEntity() != null) {
            byte[] body = response.getEntity().getContent().readNBytes(MAX_RESPONSE + 1);
            if (body.length <= MAX_RESPONSE) {
                var json = mapper.reader().with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS).readTree(body);
                var name = json == null ? null : json.get("name");
                String messageId = name != null && name.isTextual() ? name.asText() : null;
                if (FcmMessageName.matchesProject(messageId, projectId)) {
                    return new Attempt(new PushResult(PushResult.Outcome.ACCEPTED, messageId, null));
                }
            }
        }
        return new Attempt(transientFailure(OUTCOME_UNKNOWN));
    }

    private static String readToken(Path path, Pattern format, int limit) {
        try (var source = Files.newInputStream(path)) {
            byte[] bytes = source.readNBytes(limit + 3);
            String token = new String(bytes, StandardCharsets.US_ASCII).strip();
            if (bytes.length <= limit + 2 && format.matcher(token).matches()) return token;
        } catch (IOException unavailable) {
            // Configuration errors never contain credentials or file contents.
        }
        throw new IllegalArgumentException("FCM lab token file is unreadable or invalid");
    }

    private static PushResult permanent(String code) {
        return new PushResult(PushResult.Outcome.PERMANENT_FAILURE, null, code);
    }

    private static PushResult transientFailure(String code) {
        return new PushResult(PushResult.Outcome.RETRYABLE_FAILURE, null, code);
    }

    @Override
    public void close() {
        client.close(CloseMode.IMMEDIATE);
        deadlines.shutdownNow();
    }
}
