package dev.jinhyeon.notificationlab.campaign.batch;

import com.fasterxml.jackson.databind.ObjectMapper;
import dev.jinhyeon.notificationexperiment.DelayedCampaignResponse;
import dev.jinhyeon.notificationlab.experiments.DirectReceiptWait;
import jakarta.servlet.Filter;
import jakarta.servlet.http.HttpServletRequest;
import java.nio.file.Files;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.web.servlet.FilterRegistrationBean;
import org.springframework.core.Ordered;

/** Short-lived synthetic correlation keys never leave the private trial containers. */
final class DirectHttpWindow {
    static final boolean ENABLED = Boolean.getBoolean("direct.timeoutIo");
    static final int REHEARSAL_ORDINAL = 5001;
    private record Span(Instant entered, long thread, Instant exited, DirectReceiptWait.Member receipt) { }
    record Failure(String startedUtc, String cutoffUtc, long elapsedNs, String code, String key) { }
    private final Map<String, Span> active = new LinkedHashMap<>();
    private final Map<String, Span> recent = new LinkedHashMap<>();
    private final DelayedCampaignResponse delay;
    private final String delayedKey;

    DirectHttpWindow(SpringApplication app, UUID campaign, boolean inject) {
        delayedKey = inject ? CampaignTargetIds.of(campaign, REHEARSAL_ORDINAL).notificationId().toString() : null;
        delay = inject ? new DelayedCampaignResponse(UUID.fromString(delayedKey)) : null;
        app.addInitializers(ctx -> {
            if (inject) ctx.getBeanFactory().registerSingleton("diagnosticDelayedResponse", delay);
            var registration = new FilterRegistrationBean<Filter>();
            registration.setOrder(Ordered.HIGHEST_PRECEDENCE);
            registration.addUrlPatterns("/pushes");
            registration.setFilter((req, res, chain) -> {
                String key = ((HttpServletRequest) req).getHeader("Idempotency-Key");
                var begin = new Span(Instant.now(), Thread.currentThread().threadId(), null,
                        DirectReceiptWait.ENABLED ? DirectReceiptWait.enter() : null);
                synchronized (this) { active.put(key, begin); }
                try {
                    chain.doFilter(req, res);
                } finally {
                    if (begin.receipt != null) DirectReceiptWait.exit();
                    synchronized (this) {
                        active.remove(key);
                        recent.put(key, new Span(begin.entered, begin.thread, Instant.now(), begin.receipt));
                        if (recent.size() > 8192) recent.remove(recent.keySet().iterator().next());
                    }
                }
            });
            ctx.getBeanFactory().registerSingleton("diagnosticHttpWindow", registration);
        });
    }

    static Failure failureAt(Instant cutoff, ObjectMapper mapper) throws Exception {
        try (var files = Files.newDirectoryStream(IsolatedCampaignMock.CONTROL, "direct-http-*.json")) {
            for (var f : files) {
                var failure = mapper.readValue(f.toFile(), Failure.class);
                if (Instant.parse(failure.cutoffUtc).equals(cutoff)) return failure;
            }
        }
        return null;
    }

    synchronized Map<String, Object> describe(Failure f) {
        var out = new LinkedHashMap<String, Object>();
        if (f == null) return out;
        out.put("startedUtc", f.startedUtc);
        out.put("cutoffUtc", f.cutoffUtc);
        out.put("elapsedNs", f.elapsedNs);
        out.put("code", f.code);
        Span span = active.getOrDefault(f.key, recent.get(f.key));
        if (span != null) {
            out.put("serverEnteredUtc", span.entered.toString());
            out.put("serverThread", span.thread);
            out.put("serverExitedUtc", span.exited == null ? null : span.exited.toString());
            if (span.receipt != null) out.put("receiptWait", DirectReceiptWait.describe(span.receipt));
        }
        out.put("matchesDelayedKey", f.key.equals(delayedKey));
        if (delay != null) {
            var snapshot = delay.snapshot();
            for (var field : new String[]{"plannedDelayMs", "firstReplyHeldMs", "targetAcceptedReplies"}) {
                out.put(field, snapshot.get(field));
            }
        }
        return out;
    }
}
