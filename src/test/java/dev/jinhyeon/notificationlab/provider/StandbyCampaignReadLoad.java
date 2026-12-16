package dev.jinhyeon.notificationlab.provider;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.fasterxml.jackson.databind.ObjectMapper;
import dev.jinhyeon.notificationlab.campaign.batch.FixedProbeSchedule;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.ReentrantLock;
import java.util.regex.Pattern;

/** Bounded loopback traffic on the standby JVM, including while FCM delivery is paused. */
final class StandbyCampaignReadLoad implements AutoCloseable {
    private static final int CLIENTS = 8;
    private static final int MAX_PER_CLIENT = 250_000;
    private static final Pattern PORT = Pattern.compile("Tomcat started on port (\\d+) \\(http\\)");
    private final ExecutorService pool = Executors.newFixedThreadPool(CLIENTS);
    private final List<Future<Integer>> readers = new ArrayList<>();
    private final int readRps;
    private final Pacer pacer;
    private final Path fixedGate;
    private final AtomicInteger completed = new AtomicInteger();
    private volatile boolean stopping;
    private Path targetLog;
    private long start;
    private int normal;
    private int beforeStop;
    private long stopStart;
    private int duringStop;
    private long stoppedMs;

    StandbyCampaignReadLoad(int readRps) {
        this(readRps, null);
    }

    StandbyCampaignReadLoad(int readRps, Path fixedGate) {
        if (fixedGate != null && readRps != 400) throw new IllegalArgumentException("Expected 400 GET/s ceiling");
        this.readRps = readRps;
        this.fixedGate = fixedGate;
        this.pacer = readRps == 0 ? null : new Pacer(readRps, fixedGate != null);
    }

    static int rateFor(String plan, int repetition, int repetitions) {
        String[] rates = plan.split(",", -1);
        if (rates.length != repetitions || repetition < 1 || repetition > repetitions) {
            throw new IllegalArgumentException("Expected one campaign GET rate per repetition");
        }
        for (String rate : rates) {
            // Warmup needs 100 reads in ten seconds. Keep headroom for startup and HTTP latency.
            if (!rate.matches("0|[1-9][0-9]{1,3}") || (!rate.equals("0") && Integer.parseInt(rate) < 20)) {
                throw new IllegalArgumentException("Campaign GET rate must be 0 (unpaced) or 20..9999 per second");
            }
        }
        return Integer.parseInt(rates[repetition - 1]);
    }

    // One clock for all eight readers. A delayed wakeup never earns a burst of catch-up permits.
    static final class Pacer {
        private final ReentrantLock gate = new ReentrantLock(true);
        private final long intervalNs;
        private final long[] permits;
        private int issued;
        private boolean started;
        private long last;
        private long minGapNs = Long.MAX_VALUE;

        Pacer(int rate) {
            this(rate, false);
        }

        Pacer(int rate, boolean fixed) {
            permits = fixed ? new long[FixedProbeSchedule.GETS] : null;
            intervalNs = Math.ceilDiv(TimeUnit.SECONDS.toNanos(1), rate);
        }

        boolean acquire(long origin) throws InterruptedException {
            gate.lockInterruptibly();
            try {
                if (permits != null && issued == permits.length) return false;
                for (;;) {
                    long now = System.nanoTime();
                    long delay = permits == null ? 0
                            : FixedProbeSchedule.delay(now, origin, issued, FixedProbeSchedule.GET_STEP_NS);
                    if (delay == 0) delay = delayOrGrant(now);
                    if (delay == 0) {
                        if (permits != null) permits[issued++] = now - origin;
                        return true;
                    }
                    TimeUnit.NANOSECONDS.sleep(delay);
                }
            } finally {
                gate.unlock();
            }
        }

        long delayOrGrant(long now) {
            if (started) {
                long gap = now - last;
                if (gap < intervalNs) return intervalNs - gap;
                minGapNs = Math.min(minGapNs, gap);
            }
            started = true;
            last = now;
            return 0;
        }
    }

    private int verifiedQueries(String role) {
        int n = 0;
        while (n < FixedProbeSchedule.SELECTS && Files.exists(FixedProbeSchedule.signal(fixedGate,
                role, Integer.toString(n + FixedProbeSchedule.CHECKPOINT)))) {
            n += FixedProbeSchedule.CHECKPOINT;
        }
        return n;
    }

    private void awaitProbes(String state) {
        await().atMost(Duration.ofSeconds(5)).until(() ->
                Files.exists(FixedProbeSchedule.signal(fixedGate, "app", state))
                        && Files.exists(FixedProbeSchedule.signal(fixedGate, "test", state)));
    }

    void start(HttpClient http, Path log, UUID campaign) throws Exception {
        targetLog = log;
        var port = PORT.matcher(Files.readString(log));
        assertThat(port.find()).as("loopback Worker HTTP port").isTrue();
        var uri = URI.create("http://127.0.0.1:" + port.group(1) + "/campaigns/" + campaign);
        var request = HttpRequest.newBuilder(uri).timeout(Duration.ofSeconds(3)).GET().build();
        var json = new ObjectMapper();
        if (fixedGate != null) awaitProbes("ready");
        start = System.nanoTime();
        if (fixedGate != null) {
            Files.createFile(fixedGate);
            System.out.println("FCM_FIXED_START");
        }
        for (int i = 0; i < CLIENTS; i++) {
            readers.add(pool.submit(() -> {
                int n = 0;
                for (; !stopping; n++) {
                    if (n >= MAX_PER_CLIENT) throw new AssertionError("Read budget exhausted");
                    if (pacer != null && !pacer.acquire(start)) break;
                    if (stopping) break;
                    var response = http.send(request, HttpResponse.BodyHandlers.ofByteArray());
                    if (response.statusCode() != 200
                            || !campaign.toString().equals(json.readTree(response.body()).path("campaignId").asText())) {
                        throw new AssertionError("Campaign status read failed");
                    }
                    completed.incrementAndGet();
                }
                return n;
            }));
        }
        await().atMost(Duration.ofSeconds(10)).until(() -> completed.get() >= 100);
    }

    void normalComplete() {
        normal = completed.get();
        assertThat(normal).isGreaterThan(100);
    }

    void ownerStopped(Path standbyLog) {
        assertThat(standbyLog).isEqualTo(targetLog);
        beforeStop = completed.get();
        stopStart = System.nanoTime();
    }

    void finishStopWindow() {
        stoppedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - stopStart);
        duringStop = completed.get() - beforeStop;
    }

    @Override
    public void close() throws Exception {
        try {
            finish();
        } finally {
            if (fixedGate != null) {
                System.out.printf("FCM_FIXED_PROGRESS completedGets=%d appAtLeast=%d testAtLeast=%d%n",
                        completed.get(), verifiedQueries("app"), verifiedQueries("test"));
            }
        }
    }

    private void finish() throws Exception {
        long activeMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
        boolean finishSchedule = fixedGate != null && stoppedMs > 0;
        stopping = !finishSchedule;
        pool.shutdown();
        long timeoutMs = finishSchedule ? Math.max(1, (FixedProbeSchedule.SECONDS + 5) * 1000L - activeMs) : 5000;
        try {
            if (!pool.awaitTermination(timeoutMs, TimeUnit.MILLISECONDS)) {
                throw new AssertionError("Campaign readers did not stop");
            }
        } finally {
            if (!pool.isTerminated()) pool.shutdownNow();
        }
        int activeClients = 0;
        for (var reader : readers) if (reader.get() > 0) activeClients++;
        if (stoppedMs == 0) return; // The trial failed before the end of the observation window.
        if (finishSchedule) {
            var timing = FixedProbeSchedule.timing(pacer.permits, FixedProbeSchedule.GET_STEP_NS);
            System.out.printf("FCM_FIXED activeMs=%d timing=%s%n", activeMs, new ObjectMapper().writeValueAsString(timing));
            assertThat(activeMs).isLessThan(FixedProbeSchedule.SECONDS * 1000L);
            assertThat(completed.get()).isEqualTo(FixedProbeSchedule.GETS);
            assertThat(timing.lastStartUs()).isBetween(109_000_000L, 112_000_000L);
            awaitProbes("done");
        }
        assertThat(activeClients).isEqualTo(CLIENTS);
        if (pacer != null) assertThat(pacer.minGapNs).isBetween(pacer.intervalNs, Long.MAX_VALUE - 1);
        assertThat(beforeStop).isGreaterThan(normal);
        assertThat(duringStop).isPositive();
        assertThat(completed.get()).isGreaterThan(beforeStop + duringStop);
        System.out.printf("FCM_LOAD clients=%d normalGets=%d beforeStopGets=%d stoppedGets=%d stoppedMs=%d "
                        + "totalGets=%d totalMs=%d readRps=%d activeClients=%d minPermitGapNs=%d%n",
                CLIENTS, normal, beforeStop, duringStop, stoppedMs, completed.get(),
                TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start), readRps, activeClients,
                pacer == null ? 0 : pacer.minGapNs);
    }
}
