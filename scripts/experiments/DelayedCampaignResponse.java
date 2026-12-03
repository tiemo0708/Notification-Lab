package dev.jinhyeon.notificationexperiment;

import dev.jinhyeon.notificationmock.MockPushEndpoint;
import java.time.LocalDateTime;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import org.springframework.core.MethodParameter;
import org.springframework.http.MediaType;
import org.springframework.http.converter.HttpMessageConverter;
import org.springframework.http.server.ServerHttpRequest;
import org.springframework.http.server.ServerHttpResponse;
import org.springframework.web.bind.annotation.ControllerAdvice;
import org.springframework.web.servlet.mvc.method.annotation.ResponseBodyAdvice;

/** Registered only in the diagnostic Mock, after it has persisted the acceptance and before MVC writes the response. */
@ControllerAdvice(assignableTypes = MockPushEndpoint.class)
public final class DelayedCampaignResponse implements ResponseBodyAdvice<Object> {
    public static final int ORDINAL = 1;
    public static final int DELAY_MS = 2000;
    private final String targetKey;
    private String firstReceipt;
    private int replies;
    private boolean allReceiptsMatch = true;
    private long heldMillis;
    private volatile Supplier<LocalDateTime> pendingSchedule;
    private volatile LocalDateTime originalDue;
    private volatile String scheduleReadError = "";

    public DelayedCampaignResponse(UUID notificationId) {
        this.targetKey = notificationId.toString();
    }

    public void observePendingSchedule(Supplier<LocalDateTime> reader) {
        pendingSchedule = reader;
    }

    public LocalDateTime originalDue() {
        return originalDue;
    }

    @Override
    public boolean supports(MethodParameter type, Class<? extends HttpMessageConverter<?>> converter) {
        return type.getMethod() != null && type.getMethod().getName().equals("push");
    }

    @Override
    public Object beforeBodyWrite(Object body, MethodParameter type, MediaType mediaType,
            Class<? extends HttpMessageConverter<?>> converter, ServerHttpRequest request, ServerHttpResponse response) {
        if (!targetKey.equals(request.getHeaders().getFirst("Idempotency-Key")) || !(body instanceof Map<?, ?> result)
                || !(result.get("providerMessageId") instanceof String receipt)) return body;
        synchronized (this) {
            replies++;
            if (firstReceipt != null) {
                allReceiptsMatch &= firstReceipt.equals(receipt);
                return body;
            }
            firstReceipt = receipt;
        }
        // Sleep outside the monitor so the retry can receive the stored receipt immediately.
        long start = System.nanoTime();
        long end = start + TimeUnit.MILLISECONDS.toNanos(DELAY_MS);
        try {
            // Read through the existing hold while the retry is PENDING. A Relay claim replaces available_at.
            while (originalDue == null && scheduleReadError.isEmpty() && System.nanoTime() < end) {
                try {
                    originalDue = pendingSchedule.get();
                } catch (RuntimeException failure) {
                    scheduleReadError = failure.getClass().getSimpleName();
                }
                if (originalDue == null) Thread.sleep(40);
            }
            TimeUnit.NANOSECONDS.sleep(Math.max(0, end - System.nanoTime()));
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        } finally {
            synchronized (this) {
                heldMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
            }
        }
        return body;
    }

    public synchronized boolean matchesDatabaseReceipt(String databaseReceipt) {
        return firstReceipt != null && firstReceipt.equals(databaseReceipt);
    }

    public synchronized Map<String, Object> snapshot() {
        return Map.of("ordinal", ORDINAL, "plannedDelayMs", DELAY_MS, "firstReplyHeldMs", heldMillis,
                "targetAcceptedReplies", replies, "sameReceiptOnReplay", replies >= 2 && allReceiptsMatch,
                "dueObservedWhilePending", originalDue != null, "scheduleReadError", scheduleReadError);
    }
}
