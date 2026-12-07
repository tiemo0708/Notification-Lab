package dev.jinhyeon.notificationlab.campaign.batch;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import dev.jinhyeon.notificationlab.config.ProviderProperties;
import dev.jinhyeon.notificationlab.experiments.WarmHttpTimings;
import dev.jinhyeon.notificationlab.provider.HttpPushProvider;
import dev.jinhyeon.notificationlab.provider.PushRequest;
import dev.jinhyeon.notificationlab.provider.PushResult;
import dev.jinhyeon.notificationmock.HttpMockProperties;
import dev.jinhyeon.notificationmock.MockPushEndpoint;
import dev.jinhyeon.notificationmock.MockServerApplication;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.DriverManager;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.web.servlet.context.ServletWebServerApplicationContext;

/** An isolated direct-HTTP calibration of the instrumented scheduled-campaign Mock. */
public final class DirectMockAcceptance {
    private static final int TARGETS = WarmHttpTimings.TARGETS;
    static final int WARM = 2400;
    static final UUID WARM_ID = UUID.nameUUIDFromBytes(
            "notification-lab-routing-warm-v1-35".getBytes(StandardCharsets.UTF_8));
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final boolean TRACE_TIMEOUT = Boolean.getBoolean("direct.timeoutIo");
    private static final Path STORE = Path.of(".mock-data", "acceptances").toAbsolutePath();

    public static void main(String[] args) throws Exception {
        UUID campaign = UUID.fromString(Files.readString(Path.of("/campaign-id")).strip());
        if (args.length == 2) {
            runClient(Integer.parseInt(args[0]), URI.create(args[1]), campaign);
            return;
        }
        runServer(campaign);
    }

    private static void runServer(UUID campaign) throws Exception {
        var audit = new CampaignDeliveryPilotTest.Audit(campaign, TARGETS, 0);
        var application = new SpringApplication(MockServerApplication.class, CampaignDeliveryPilotTest.AuditConfiguration.class);
        application.setDefaultProperties(Map.of("spring.config.name", "mock-server"));
        application.addInitializers(context -> context.getBeanFactory().registerSingleton("pilotAudit", audit));
        var report = new LinkedHashMap<String, Object>();
        var peers = new ArrayList<Process>();
        var httpResponses = new HashMap<UUID, UUID>();
        var clientTimings = new LinkedHashMap<String, JsonNode>();
        var clientCounts = new ArrayList<Integer>();
        String cpus = Files.readString(Path.of("/sys/fs/cgroup/cpuset.cpus.effective")).strip();
        require("0-3".equals(cpus) && Runtime.getRuntime().availableProcessors() == 4, "Expected four pinned CPUs");
        report.put("effectiveCpuSet", cpus);
        report.put("javaRuntime", System.getProperty("java.runtime.version"));
        try (var server = (ServletWebServerApplicationContext) application.run("--server.port=0",
                "--mock.http.idempotency-file=" + STORE, "--mock.http.mode=SUCCESS", "--mock.http.response-delay-ms=1",
                "--mock.http.max-in-flight=8", "--mock.http.requests-per-window=10000", "--mock.http.window-ms=1000",
                "--logging.level.root=WARN", "--spring.main.banner-mode=off")) {
            var mock = server.getBean(MockPushEndpoint.class);
            var config = mock.config();
            require(config.mode() == HttpMockProperties.Mode.SUCCESS && config.responseDelayMs() == 1
                    && config.requestsPerWindow() == 10000 && config.windowMs() == 1000 && config.maxInFlight() == 8
                    && Path.of(config.idempotencyFile()).equals(STORE), "Unexpected Mock settings");
            report.put("mockConfig", Map.of("mode", config.mode(), "delayMs", config.responseDelayMs(),
                    "requestsPerWindow", config.requestsPerWindow(), "windowMs", config.windowMs(),
                    "maxInFlight", config.maxInFlight(), "idempotencyCapacity", config.idempotencyCapacity()));
            require(mock.stats().storedAcceptances() == 0, "Expected a fresh acceptance store");
            for (int slot = 0; slot < 2; slot++) {
                var command = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                        "-Xms96m", "-Xmx320m", "-XX:ActiveProcessorCount=4", "-cp", System.getProperty("java.class.path"),
                        DirectMockAcceptance.class.getName(), Integer.toString(slot), "http://127.0.0.1:" + server.getWebServer().getPort());
                peers.add(command.inheritIO().start());
            }
            await(() -> markers("ready") && audit.warmCount() == WARM, peers);
            checkStats(mock.stats(), WARM);
            report.put("afterWarmup", mock.stats());
            Instant start = Instant.now();
            Files.createFile(Path.of("start"));
            await(() -> markers("done") && audit.count() == WARM + TARGETS, peers);
            require(audit.summary().equals(Map.of("uniqueCampaign", TARGETS, "uniqueWarm", WARM, "uniqueRealtime", 0,
                    "invalid", 0, "duplicates", 0)), "Mock HTTP audit mismatch");
            report.put("startedUtc", start.toString());
            report.put("acceptanceMs", audit.milestones(start));
            report.put("httpAudit", audit.summary());
            checkStats(mock.stats(), WARM + TARGETS);
            report.put("afterMeasurement", mock.stats());
            // Both client processes defer serializing timing samples until the entire measurement has ended.
            Files.createFile(Path.of("collect"));
            for (int slot = 0; slot < peers.size(); slot++) {
                var peer = peers.get(slot);
                require(peer.waitFor(30, TimeUnit.SECONDS) && peer.exitValue() == 0, "Client did not finish cleanly");
                var output = JSON.readTree(Path.of("client-" + slot + ".json").toFile());
                var replies = output.required("receipts");
                require(replies.size() == (TARGETS + WARM) / 2, "Unexpected per-client receipt count");
                clientCounts.add(output.required("measured").intValue());
                replies.properties().forEach(entry -> {
                    UUID key = UUID.fromString(entry.getKey());
                    UUID acceptance = UUID.fromString(entry.getValue().asText());
                    require(httpResponses.putIfAbsent(key, acceptance) == null, "Repeated request identity");
                });
                clientTimings.put("client-" + slot, output.required("timings"));
            }
            require(clientCounts.equals(List.of(5000, 5000)), "Unbalanced client workload");
            report.put("measuredByClientProcess", clientCounts);
            require(WarmHttpTimings.discardedAt().isEmpty(), "Missing Mock timing samples");
            report.put("httpTiming", WarmHttpTimings.summarize(clientTimings));
        } finally {
            for (var peer : peers) if (peer.isAlive()) peer.destroyForcibly();
        }
        report.put("reopenedStore", verifyStoredReceipts(httpResponses, TARGETS + WARM, STORE));
        report.put("result", "PASS");
        JSON.writerWithDefaultPrettyPrinter().writeValue(Path.of("report.json").toFile(), report);
    }

    record Sender(List<PushRequest> warmup, List<PushRequest> measured, Map<UUID, UUID> receipts) { }

    private static void runClient(int slot, URI url, UUID campaign) throws Exception {
        var settings = new ProviderProperties.Http(url, 4, 4, 200, 500, 1000, 3000);
        try (var provider = new HttpPushProvider(settings, JSON); var executor = Executors.newFixedThreadPool(2)) {
            var senders = new ArrayList<Sender>();
            for (int index = 0; index < 2; index++) {
                int lane = slot * 2 + index;
                senders.add(new Sender(requests(WARM_ID, WARM, "WARMUP", lane), requests(campaign, TARGETS, "CAMPAIGN", lane),
                        new HashMap<>()));
            }
            sendPhase(executor, provider, senders, true, 90);
            Files.createFile(Path.of("ready-" + slot));
            await(() -> Files.exists(Path.of("start")), List.of());
            sendPhase(executor, provider, senders, false, 90);
            Files.createFile(Path.of("done-" + slot));
            await(() -> Files.exists(Path.of("collect")), List.of());

            var replies = new HashMap<UUID, UUID>();
            for (var sender : senders) {
                require(sender.receipts().size() == (TARGETS + WARM) / 4, "Unexpected sender receipt count");
                replies.putAll(sender.receipts());
            }
            require(replies.size() == (TARGETS + WARM) / 2, "Duplicate receipts between senders");
            require(WarmHttpTimings.discardedAt().isEmpty(), "Missing client timing samples");
            var durations = WarmHttpTimings.samples();
            int measured = durations.get(WarmHttpTimings.Stage.CLIENT_TOTAL).length;
            require(measured == TARGETS / 2, "Measured client timing count mismatch");
            JSON.writeValue(Path.of("client-" + slot + ".json").toFile(),
                    Map.of("receipts", replies, "timings", durations, "measured", measured));
        }
    }

    static void sendPhase(ExecutorService executor, HttpPushProvider provider, List<Sender> senders,
                          boolean warmup, int timeoutSeconds) throws Exception {
        sendPhase(executor, provider, senders, warmup, timeoutSeconds, List.of());
    }

    static void sendPhase(ExecutorService executor, HttpPushProvider provider, List<Sender> senders,
                          boolean warmup, int timeoutSeconds, List<Consumer<UUID>> onReceipt) throws Exception {
        require(onReceipt.isEmpty() || onReceipt.size() == senders.size(), "Receipt observer count mismatch");
        var jobs = new ArrayList<Callable<Void>>();
        for (var sender : senders) {
            var observer = onReceipt.isEmpty() ? null : onReceipt.get(jobs.size());
            jobs.add(() -> {
                send(provider, warmup ? sender.warmup() : sender.measured(), sender.receipts(), observer);
                return null;
            });
        }
        for (var future : executor.invokeAll(jobs, timeoutSeconds, TimeUnit.SECONDS)) future.get();
    }

    static List<PushRequest> requests(UUID campaign, int count, String title, int sender) {
        var result = new ArrayList<PushRequest>(count / 4);
        for (int ordinal = sender + 1; ordinal <= count; ordinal += 4) {
            var id = CampaignTargetIds.of(campaign, ordinal).notificationId();
            result.add(new PushRequest(id, "synthetic-v1-" + ordinal, title, "synthetic body"));
        }
        return result;
    }

    private static void send(HttpPushProvider client, List<PushRequest> requests, Map<UUID, UUID> receipts,
                             Consumer<UUID> observer) {
        for (var request : requests) {
            Instant began = TRACE_TIMEOUT ? Instant.now() : null;
            long tick = TRACE_TIMEOUT ? System.nanoTime() : 0;
            var result = client.send(request);
            if (result.outcome() != PushResult.Outcome.ACCEPTED) {
                var cutoff = Instant.now();
                long elapsed = TRACE_TIMEOUT ? System.nanoTime() - tick : 0;
                var failure = new IllegalStateException("Direct HTTP request failed: " + result.errorCode());
                String slot = System.getProperty("direct.failureSlot");
                if (slot != null) {
                    try {
                        var control = Path.of("/lab/shared");
                        var suffix = slot + "-" + Thread.currentThread().threadId();
                        var file = control.resolve("direct-send-failure-" + suffix);
                        if (TRACE_TIMEOUT) {
                            // The key is used only inside the disposable control volume to match the servlet request.
                            try {
                                var detail = Files.createTempFile(control, "http-window-", ".tmp");
                                JSON.writeValue(detail.toFile(), Map.of("startedUtc", began.toString(),
                                        "cutoffUtc", cutoff.toString(), "elapsedNs", elapsed,
                                        "code", result.errorCode(), "key", request.notificationId().toString()));
                                Files.move(detail, control.resolve("direct-http-" + suffix + ".json"),
                                        java.nio.file.StandardCopyOption.ATOMIC_MOVE);
                            } catch (java.io.IOException diagnostics) { failure.addSuppressed(diagnostics); }
                        }
                        var temporary = Files.createTempFile(control, "cutoff-", ".tmp");
                        Files.writeString(temporary, cutoff.toString());
                        Files.move(temporary, file, java.nio.file.StandardCopyOption.ATOMIC_MOVE);
                        Files.writeString(control.resolve("mock-failed"), "Direct sender stopped");
                    } catch (java.io.IOException error) {
                        failure.addSuppressed(error);
                    }
                }
                throw failure;
            }
            var receipt = UUID.fromString(result.providerMessageId().substring("http-mock-".length()));
            require(receipts.putIfAbsent(request.notificationId(), receipt) == null, "Repeated synthetic identity");
            if (observer != null) observer.accept(receipt);
        }
    }

    static void checkStats(MockPushEndpoint.Stats s, int expected) {
        require(s.requests() == expected && s.accepted() == expected && s.storedAcceptances() == expected
                && s.rateLimited() == 0 && s.busy() == 0 && s.serverErrors() == 0 && s.permanentFailures() == 0
                && s.idempotencyReplays() == 0 && s.active() == 0 && s.maxActive() <= 4, "Mock counters mismatch");
    }

    static Map<String, Integer> verifyStoredReceipts(Map<UUID, UUID> responses, int expected, Path store) throws Exception {
        require(responses.size() == expected && new HashSet<>(responses.values()).size() == expected,
                "HTTP receipt IDs must be unique across both cohorts");
        int matched = 0;
        try (var db = DriverManager.getConnection("jdbc:h2:file:" + store + ";IFEXISTS=TRUE;ACCESS_MODE_DATA=r", "sa", "");
             var select = db.createStatement();
             var rows = select.executeQuery("SELECT notification_id, provider_id FROM mock_acceptance")) {
            while (rows.next()) {
                var fromHttp = responses.remove(rows.getObject(1, UUID.class));
                require(rows.getObject(2, UUID.class).equals(fromHttp), "Unexpected stored key or mismatched receipt");
                matched++;
            }
        }
        require(responses.isEmpty() && matched == expected, "Missing stored receipts");
        return Map.of("httpResponses", expected, "rows", matched, "matchingKeyAndReceipt", matched,
                "missing", responses.size(), "duplicateAcceptances", 0);
    }

    private static boolean markers(String prefix) {
        return Files.exists(Path.of(prefix + "-0")) && Files.exists(Path.of(prefix + "-1"));
    }

    private static void await(BooleanSupplier ready, List<Process> peers) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(90);
        while (!ready.getAsBoolean()) {
            require(peers.stream().allMatch(Process::isAlive), "A load client exited before completing the phase");
            require(System.nanoTime() < deadline, "Timed out waiting for the experiment phase");
            Thread.sleep(5);
        }
    }

    private static void require(boolean condition, String message) {
        if (!condition) throw new IllegalStateException(message);
    }
}
