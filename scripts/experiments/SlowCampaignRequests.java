package dev.jinhyeon.notificationlab.experiments;

import jakarta.servlet.Filter;
import jakarta.servlet.http.HttpServletResponse;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.PriorityQueue;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.web.servlet.FilterRegistrationBean;
import org.springframework.core.Ordered;

/** Bounded request evidence from the isolated test Mock. Only the temporary ordinal joins to the audit. */
public final class SlowCampaignRequests {
    public static final boolean ENABLED = Boolean.getBoolean("campaign.delivery.slowReceipts");
    private static final int LIMIT = 10;
    private static final ThreadLocal<Call> current = new ThreadLocal<>();
    private static final Map<Long, Call> active = new HashMap<>();
    private static final Comparator<Sample> order = Comparator.comparingLong(Sample::elapsedNs)
            .thenComparingLong(Sample::completion);
    private static final PriorityQueue<Sample> slowest = new PriorityQueue<>(order);
    private static long campaign, accepted, mixed, unclassified;

    private static final class Call {
        final long thread = Thread.currentThread().threadId();
        final Instant entered = Instant.now();
        final long start = System.nanoTime();
        final DirectReceiptWait.Member receipt;
        volatile int ordinal = -1;
        Call(DirectReceiptWait.Member receipt) { this.receipt = receipt; }
    }

    private record Sample(Call call, Instant exited, long elapsedNs, long completion, int status,
                          Map<String, Object> waitDetail) { }

    public static void install(SpringApplication app) {
        app.addInitializers(ctx -> {
            var registration = new FilterRegistrationBean<Filter>();
            registration.setOrder(Ordered.HIGHEST_PRECEDENCE);
            registration.addUrlPatterns("/pushes");
            registration.setFilter((req, res, chain) -> {
                var receipt = DirectReceiptWait.enter();
                if (receipt == null) {
                    chain.doFilter(req, res);
                    return;
                }
                var call = new Call(receipt);
                current.set(call);
                synchronized (SlowCampaignRequests.class) { active.put(call.thread, call); }
                boolean returned = false;
                try {
                    chain.doFilter(req, res);
                    returned = true;
                } finally {
                    long elapsed = System.nanoTime() - call.start;
                    Instant exited = Instant.now();
                    current.remove();
                    DirectReceiptWait.exit();
                    finish(call, exited, elapsed, returned ? ((HttpServletResponse) res).getStatus() : 0);
                }
            });
            ctx.getBeanFactory().registerSingleton("campaignSlowRequestFilter", registration);
        });
    }

    public static void tag(int ordinal) {
        var call = current.get();
        if (call != null) call.ordinal = ordinal;
    }

    private static synchronized void finish(Call call, Instant exited, long elapsed, int status) {
        active.remove(call.thread);
        if (call.ordinal == 0) { mixed++; return; }
        if (call.ordinal < 0) { unclassified++; return; }
        campaign++;
        if (status == 202) accepted++;
        // Ties prefer the later completion. Measure the servlet before taking a diagnostic snapshot.
        if (slowest.size() == LIMIT) {
            if (elapsed < slowest.element().elapsedNs()) return;
            slowest.remove();
        }
        slowest.add(new Sample(call, exited, elapsed, campaign, status, DirectReceiptWait.describe(call.receipt)));
    }

    private static Map<String, Object> detail(Call call, Instant[] acceptance, Map<String, Object> wait) {
        var out = new LinkedHashMap<String, Object>();
        var stamp = call.ordinal > 0 ? acceptance[call.ordinal] : null;
        out.put("acceptedUtc", stamp == null ? null : stamp.toString());
        out.put("serverEnteredUtc", call.entered.toString());
        out.put("serverThread", call.thread);
        out.put("receiptWait", wait);
        return out;
    }

    public static synchronized Map<String, Object> snapshot(Instant[] acceptance) {
        var rows = new ArrayList<Map<String, Object>>();
        for (var sample : slowest.stream().sorted(order.reversed()).toList()) {
            var row = detail(sample.call(), acceptance, sample.waitDetail());
            row.put("serverExitedUtc", sample.exited().toString());
            row.put("elapsedNs", sample.elapsedNs());
            row.put("status", sample.status());
            rows.add(row);
        }
        List<Map<String, Object>> pending = active.values().stream().map(call -> {
            var row = detail(call, acceptance, DirectReceiptWait.describe(call.receipt));
            row.put("cohort", call.ordinal > 0 ? "campaign" : call.ordinal == 0 ? "mixed" : "unclassified");
            return row;
        }).toList();
        return Map.of("limit", LIMIT, "campaignAttempts", campaign, "campaignHttp202", accepted,
                "mixedAttempts", mixed, "unclassified", unclassified, "slowest", rows, "activeAtSnapshot", pending);
    }
}
