package dev.jinhyeon.notificationmock;

import com.fasterxml.jackson.databind.ObjectMapper;
import dev.jinhyeon.notificationlab.config.ProviderProperties;
import dev.jinhyeon.notificationlab.experiments.DirectReceiptWait;
import dev.jinhyeon.notificationlab.provider.HttpPushProvider;
import dev.jinhyeon.notificationlab.provider.PushRequest;
import dev.jinhyeon.notificationlab.provider.PushResult;
import jakarta.servlet.Filter;
import jakarta.servlet.http.HttpServletRequest;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.SQLException;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.springframework.beans.factory.support.AbstractBeanDefinition;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.web.servlet.FilterRegistrationBean;
import org.springframework.boot.web.servlet.context.ServletWebServerApplicationContext;

/** Isolated HTTP control: hold the two-member checkpoint until the three real clients time out. */
public final class DirectReceiptWaitCheck {
    private static final ObjectMapper JSON = new ObjectMapper();
    private final CountDownLatch pairReady = new CountDownLatch(2);
    private final CountDownLatch inCheckpoint = new CountDownLatch(1);
    private final CountDownLatch release = new CountDownLatch(1);
    private volatile boolean gated;

    private static final class Call {
        final PushRequest request = new PushRequest(UUID.randomUUID(), "synthetic", "control", "control");
        final CountDownLatch entered = new CountDownLatch(1), finished = new CountDownLatch(1);
        volatile long thread;
        volatile DirectReceiptWait.Member member;
        Instant started, cutoff;
        long elapsed;
        String receipt;

        boolean timeout(HttpPushProvider provider) {
            started = Instant.now();
            long begin = System.nanoTime();
            var response = provider.send(request);
            elapsed = System.nanoTime() - begin;
            cutoff = Instant.now();
            return "HTTP_UNKNOWN_TIMEOUT".equals(response.errorCode());
        }
        Map<String, Object> client() {
            return Map.of("startedUtc", started.toString(), "cutoffUtc", cutoff.toString(), "elapsedNs", elapsed,
                    "errorCode", "HTTP_UNKNOWN_TIMEOUT", "serverThread", thread);
        }
    }

    private final Call a = new Call(), b = new Call(), outside = new Call(), warm = new Call();
    private final Map<String, Call> tracked = Map.of(a.request.notificationId().toString(), a,
            b.request.notificationId().toString(), b, outside.request.notificationId().toString(), outside);

    private static void await(CountDownLatch latch) {
        try {
            if (!latch.await(8, TimeUnit.SECONDS)) throw new AssertionError("Control did not reach its barrier");
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(ex);
        }
    }
    private static void require(boolean ok, String reason) { if (!ok) throw new AssertionError(reason); }
    private static Map<?, ?> group(Map<String, Object> member) { return (Map<?, ?>) member.get("ownGroup"); }

    private ServletWebServerApplicationContext start(Path file) {
        var app = new SpringApplication(MockServerApplication.class);
        app.setDefaultProperties(Map.of("spring.config.name", "mock-server"));
        app.addInitializers(ctx -> {
            var filter = new FilterRegistrationBean<Filter>();
            filter.addUrlPatterns("/pushes");
            filter.setFilter((req, res, chain) -> {
                var call = tracked.get(((HttpServletRequest) req).getHeader("Idempotency-Key"));
                if (call == null || call.finished.getCount() == 0) {
                    chain.doFilter(req, res);
                    return;
                }
                call.member = DirectReceiptWait.enter();
                call.thread = Thread.currentThread().threadId();
                call.entered.countDown();
                try {
                    if (call != outside) { pairReady.countDown(); await(pairReady); }
                    chain.doFilter(req, res);
                } finally {
                    DirectReceiptWait.exit();
                    call.finished.countDown();
                }
            });
            ctx.getBeanFactory().registerSingleton("receiptCheckFilter", filter);
            ctx.addBeanFactoryPostProcessor(factory -> {
                var definition = (AbstractBeanDefinition) factory.getBeanDefinition("mockAcceptanceStore");
                definition.setInstanceSupplier(() -> {
                    try {
                        return new MockAcceptanceStore(factory.getBean(HttpMockProperties.class)) {
                            @Override void checkpoint() throws SQLException {
                                if (gated) { inCheckpoint.countDown(); await(release); }
                                super.checkpoint();
                            }
                        };
                    } catch (Exception ex) { throw new IllegalStateException(ex); }
                });
            });
        });
        return (ServletWebServerApplicationContext) app.run("--server.address=127.0.0.1", "--server.port=0",
                "--mock.http.response-delay-ms=0", "--mock.http.idempotency-file=" + file,
                "--mock.http.receipt-sync-batch-size=2", "--mock.http.receipt-sync-wait-ms=100",
                "--logging.level.root=ERROR", "--spring.main.banner-mode=off");
    }

    private void check(Path directory) throws Exception {
        var result = new LinkedHashMap<String, Object>();
        HttpMockProperties settings;
        try (var ctx = start(directory.resolve("receipts").toAbsolutePath());
             var pool = Executors.newFixedThreadPool(3)) {
            settings = ctx.getBean(HttpMockProperties.class);
            URI url = URI.create("http://127.0.0.1:" + ctx.getWebServer().getPort());
            var http = new ProviderProperties.Http(url, 4, 4, 200, 500, 1000, 3000);
            try (var provider = new HttpPushProvider(http, JSON)) {
                warm.receipt = provider.send(warm.request).providerMessageId();
                require(warm.receipt != null, "Warm receipt missing");
                DirectReceiptWait.arm();
                gated = true;
                var first = pool.submit(() -> a.timeout(provider));
                var second = pool.submit(() -> b.timeout(provider));
                Call follower, writer;
                try {
                    await(inCheckpoint);
                    long writerThread = (long) group(DirectReceiptWait.describe(a.member)).get("writerThread");
                    writer = a.thread == writerThread ? a : b;
                    follower = writer == a ? b : a;
                    require(writer.thread == writerThread, "Group writer not among the two callers");
                    var third = pool.submit(() -> outside.timeout(provider));
                    await(outside.entered);
                    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
                    while (DirectReceiptWait.describe(outside.member).get("tryingUtc") == null && System.nanoTime() < deadline) {
                        Thread.sleep(1);
                    }
                    var waiting = DirectReceiptWait.describe(follower.member);
                    var before = DirectReceiptWait.describe(outside.member);
                    require(before.get("tryingUtc") != null && before.get("acquiredUtc") == null, "Outside caller reached store too soon");
                    require(group(waiting).get("durableUtc") == null && group(before) == null, "Expected still-open checkpoint");
                    result.put("gateStartUtc", Instant.now().toString());
                    result.put("duringWait", waiting);
                    result.put("beforeMonitor", before);
                    require(first.get(5, TimeUnit.SECONDS) && second.get(5, TimeUnit.SECONDS) && third.get(5, TimeUnit.SECONDS),
                            "Expected three real one-second response timeouts");
                    result.put("gateReleaseUtc", Instant.now().toString());
                } finally { release.countDown(); }
                var calls = List.of(follower, writer, outside);
                for (Call c : calls) await(c.finished);
                result.put("completedRequests", calls.stream().map(c -> DirectReceiptWait.describe(c.member)).toList());
                result.put("clients", calls.stream().map(Call::client).toList());
                for (Call c : calls) {
                    PushResult retry = provider.send(c.request);
                    require(retry.outcome() == PushResult.Outcome.ACCEPTED, "Retry was not accepted");
                    c.receipt = retry.providerMessageId();
                }
                var stats = ctx.getBean(MockPushEndpoint.class).stats();
                require(stats.idempotencyReplays() == 3 && stats.storedAcceptances() == 4 && stats.accepted() == 4,
                        "Repeated key created a new acceptance");
                result.put("replays", stats.idempotencyReplays());
            }
        }
        var reopened = new MockAcceptanceStore(settings);
        try {
            require(reopened.count() == 4, "Reopened row count mismatch");
            for (Call c : List.of(warm, a, b, outside)) {
                require(c.receipt.equals("http-mock-" + reopened.find(c.request.notificationId()).providerId()),
                        "Returned receipt differs from reopened H2");
            }
            result.put("matchingReopenedReceipts", 3);
            result.put("matchingWarmReceipt", 1);
        } finally { reopened.close(); }
        JSON.writerWithDefaultPrettyPrinter().writeValue(directory.resolve("check.json").toFile(), result);
    }

    public static void main(String[] args) throws Exception {
        new DirectReceiptWaitCheck().check(Files.createDirectory(Path.of(args[0])));
    }
}
