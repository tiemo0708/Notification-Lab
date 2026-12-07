package dev.jinhyeon.notificationlab.campaign.batch;

import com.fasterxml.jackson.databind.ObjectMapper;
import dev.jinhyeon.notificationlab.config.ProviderProperties;
import dev.jinhyeon.notificationlab.experiments.DirectReceiptWait;
import dev.jinhyeon.notificationlab.experiments.ReceiptGroupTiming;
import dev.jinhyeon.notificationlab.provider.HttpPushProvider;
import dev.jinhyeon.notificationmock.HttpMockProperties;
import dev.jinhyeon.notificationmock.MockPushEndpoint;
import dev.jinhyeon.notificationmock.MockServerApplication;
import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import org.springframework.boot.SpringApplication;

/** Direct campaign senders share only loopback, a start barrier and temporary receipt files with the Mock. */
public final class DirectMockReceiptTrial {
    private static final int TARGETS = 100_000;
    private static final int WARM = DirectMockAcceptance.WARM;
    private static final boolean MYSQL_LOAD = Boolean.getBoolean("direct.workerMysqlLoad");
    private static final Duration LIMIT = Duration.ofMinutes(10);
    private static final Path CONTROL = IsolatedCampaignMock.CONTROL;
    private static final Path STORE = Path.of(".mock-data", "acceptances").toAbsolutePath();
    private static final ObjectMapper JSON = new ObjectMapper();

    public static void main(String[] args) throws Exception {
        try {
            var campaign = UUID.fromString(Files.readString(Path.of("/campaign-id")).strip());
            if ("mock".equals(args[0])) {
                runMock(campaign);
            } else {
                int slot = Integer.parseInt(args[0]);
                require(slot == 0 || slot == 1, "Unexpected load client");
                runClient(slot, campaign);
            }
        } catch (Exception | Error failure) {
            Files.writeString(CONTROL.resolve("mock-failed"), "Direct trial failed");
            throw failure;
        }
    }

    private static void runMock(UUID campaign) throws Exception {
        var audit = new CampaignDeliveryPilotTest.Audit(campaign, TARGETS, 0);
        var app = new SpringApplication(MockServerApplication.class, CampaignDeliveryPilotTest.AuditConfiguration.class);
        var httpWindow = DirectHttpWindow.ENABLED
                ? new DirectHttpWindow(app, campaign, Boolean.getBoolean("direct.injectTimeout")) : null;
        app.setDefaultProperties(Map.of("spring.config.name", "mock-server"));
        app.addInitializers(ctx -> ctx.getBeanFactory().registerSingleton("pilotAudit", audit));
        var report = new LinkedHashMap<String, Object>();
        var cgroup = CampaignFileIo.ENABLED ? SharedCpuSystem.group("app") : Path.of("/sys/fs/cgroup");
        String cpus = Files.readString(cgroup.resolve("cpuset.cpus.effective")).strip();
        long memory = Long.parseLong(Files.readString(cgroup.resolve("memory.max")).strip());
        long swap = Long.parseLong(Files.readString(cgroup.resolve("memory.swap.max")).strip());
        long heap = Runtime.getRuntime().maxMemory();
        require(cpus.equals("0-3") && Runtime.getRuntime().availableProcessors() == 4, "CPU limit mismatch");
        require(memory == 768L << 20 && swap == 384L << 20 && heap > 0 && heap <= (128L << 20), "Mock memory mismatch");
        report.put("limits", Map.of("cpus", cpus, "memoryBytes", memory, "swapBytes", swap, "heapBytes", heap));
        report.put("java", System.getProperty("java.runtime.version"));
        try (var ctx = app.run("--server.address=127.0.0.1", "--server.port=18081",
                "--mock.http.idempotency-file=" + STORE, "--mock.http.receipt-sync-batch-size=5",
                "--mock.http.receipt-sync-wait-ms=1", "--mock.http.mode=SUCCESS", "--mock.http.response-delay-ms=1",
                "--mock.http.max-in-flight=8", "--mock.http.requests-per-window=10000", "--mock.http.window-ms=1000",
                "--logging.level.root=WARN", "--spring.main.banner-mode=off")) {
            var endpoint = ctx.getBean(MockPushEndpoint.class);
            var config = endpoint.config();
            require(ReceiptGroupTiming.ENABLED && config.receiptSyncBatchSize() == 5 && config.receiptSyncWaitMs() == 1
                    && Path.of(config.idempotencyFile()).equals(STORE) && config.idempotencyCapacity() >= TARGETS + WARM
                    && config.mode() == HttpMockProperties.Mode.SUCCESS && config.responseDelayMs() == 1
                    && config.maxInFlight() == 8 && config.windowMs() == 1000 && config.requestsPerWindow() == 10000,
                    "Mock settings mismatch");
            DirectMockAcceptance.checkStats(endpoint.stats(), 0);
            signal("server-ready");
            awaitBoth("warm");
            if (MYSQL_LOAD) for (int lane = 0; lane < 4; lane++) await("db-warm-" + lane);
            awaitAudit(audit, WARM);
            DirectMockAcceptance.checkStats(endpoint.stats(), WARM);
            var before = endpoint.receiptSyncs();
            report.put("before", endpoint.stats());
            ReceiptGroupTiming.arm(TARGETS, CampaignDeliveryBounds.forRun(true, TARGETS).maxRealtimeProbes());
            if (DirectReceiptWait.ENABLED) DirectReceiptWait.arm();
            Instant start;
            var groups = new LinkedHashMap<String, Path>();
            groups.put("mock", cgroup);
            if (CampaignFileIo.ENABLED && MYSQL_LOAD) {
                String line = Files.readString(CONTROL.resolve("mysql-cgroup")).strip();
                require(line.startsWith("0::/") && line.length() > 4, "Missing private DB cgroup");
                var root = Path.of("/sys/fs/cgroup");
                var dbGroup = root.resolve(line.substring(4)).normalize();
                require(dbGroup.startsWith(root) && !dbGroup.equals(cgroup) && !dbGroup.equals(root), "Invalid DB cgroup");
                groups.put("mysql", dbGroup);
            }
            try (var observer = CampaignFileIo.openDirect(groups);
                 var tail = httpWindow == null ? null : new DirectTimeoutIo(groups)) {
                // The frozen HTTP audit counts boundaries only when its CPU window is armed.
                if (observer != null) audit.startCpuWindow(new CampaignCpuWindow(groups));
                start = Instant.now();
                if (observer != null) CampaignFileIo.boundary(0, start);
                signal("send");
                try {
                    awaitBoth("sent");
                    awaitAudit(audit, WARM + TARGETS);
                } catch (Exception failure) {
                    try {
                        var cutoff = Instant.now();
                        try (var files = Files.newDirectoryStream(CONTROL, "direct-send-failure-*")) {
                            for (Path file : files) {
                                var observed = Instant.parse(Files.readString(file));
                                if (observed.isBefore(cutoff)) cutoff = observed;
                            }
                        }
                        var checkpoint = CampaignAcceptanceCheckpoint.at(cutoff, audit.campaignAcceptanceTimes());
                        try { checkpoint.save(JSON, Path.of(".")); }
                        catch (Exception error) { failure.addSuppressed(error); }
                        if (tail != null) tail.save(Path.of("."), start, cutoff, "interrupted", httpWindow,
                                observer, Path.of(STORE + ".mv.db"), JSON);
                    } catch (Exception checkpointError) {
                        failure.addSuppressed(checkpointError);
                    }
                    throw failure;
                }
                if (tail != null) {
                    var last = CampaignAcceptanceCheckpoint.at(Instant.now(), audit.campaignAcceptanceTimes()).lastAcceptedAtUtc();
                    tail.saveOnCompletion(Path.of("."), start, Instant.parse(last), httpWindow,
                            observer, Path.of(STORE + ".mv.db"), JSON, report);
                }
                if (observer != null) observer.finish(Path.of("."));
            }
            var after = endpoint.stats();
            DirectMockAcceptance.checkStats(after, WARM + TARGETS);
            require(after.maxActive() == 4, "Four concurrent HTTP calls were not observed");
            require(audit.summary().equals(Map.of("uniqueCampaign", TARGETS, "uniqueWarm", WARM, "uniqueRealtime", 0,
                    "invalid", 0, "duplicates", 0)), "Unexpected HTTP audit");
            var counts = endpoint.receiptSyncs();
            ReceiptGroupTiming.export(Path.of("receipt-groups.bin"), audit.campaignAcceptanceTimes());
            report.put("sync", Map.of("sizeLimit", config.receiptSyncBatchSize(), "waitMs", config.receiptSyncWaitMs(),
                    "before", before, "after", counts));
            report.put("after", after);
            report.put("httpAudit", audit.summary());
            report.put("startedUtc", start.toString());
            report.put("acceptanceMs", audit.milestones(start));
            signal("collect");
            awaitBoth("receipts");
        }
        var responses = new HashMap<UUID, UUID>();
        for (int slot = 0; slot < 2; slot++) {
            try (var input = new DataInputStream(new BufferedInputStream(Files.newInputStream(replies(slot))))) {
                for (int i = 0; i < (WARM + TARGETS) / 2; i++) {
                    var id = new UUID(input.readLong(), input.readLong());
                    var receipt = new UUID(input.readLong(), input.readLong());
                    require(responses.putIfAbsent(id, receipt) == null, "Duplicate HTTP request identity");
                }
                require(input.read() == -1, "Extra client receipt");
            }
        }
        report.put("reopenedStore", DirectMockAcceptance.verifyStoredReceipts(responses, WARM + TARGETS, STORE));
        JSON.writerWithDefaultPrettyPrinter().writeValue(Path.of("report.json").toFile(), report);
    }

    private static void runClient(int slot, UUID campaign) throws Exception {
        await("server-ready");
        if (MYSQL_LOAD) await("db-ready");
        var settings = new ProviderProperties.Http(URI.create(IsolatedCampaignMock.URL), 4, 4, 200, 500, 1000, 3000);
        try (var provider = new HttpPushProvider(settings, JSON); var pool = Executors.newFixedThreadPool(2)) {
            var senders = new ArrayList<DirectMockAcceptance.Sender>();
            var onReceipt = new ArrayList<Consumer<UUID>>();
            for (int lane = 2 * slot; lane < 2 * slot + 2; lane++) {
                if (MYSQL_LOAD) onReceipt.add(DirectReceiptFeed.open(lane, false)::publish);
                senders.add(new DirectMockAcceptance.Sender(DirectMockAcceptance.requests(DirectMockAcceptance.WARM_ID,
                        WARM, "WARMUP", lane), DirectMockAcceptance.requests(campaign, TARGETS, "CAMPAIGN", lane),
                        new HashMap<>()));
            }
            DirectMockAcceptance.sendPhase(pool, provider, senders, true, 90, onReceipt);
            signal("warm-" + slot);
            await("send");
            DirectMockAcceptance.sendPhase(pool, provider, senders, false, (int) LIMIT.toSeconds(), onReceipt);
            signal("sent-" + slot);
            await("collect");
            try (var output = new DataOutputStream(new BufferedOutputStream(Files.newOutputStream(replies(slot))))) {
                for (var sender : senders) {
                    require(sender.receipts().size() == (WARM + TARGETS) / 4, "Sender receipt count mismatch");
                    for (var entry : sender.receipts().entrySet()) {
                        output.writeLong(entry.getKey().getMostSignificantBits());
                        output.writeLong(entry.getKey().getLeastSignificantBits());
                        output.writeLong(entry.getValue().getMostSignificantBits());
                        output.writeLong(entry.getValue().getLeastSignificantBits());
                    }
                }
            }
            signal("receipts-" + slot);
        }
    }

    private static Path replies(int slot) { return CONTROL.resolve("client-" + slot + ".bin"); }
    private static void signal(String name) throws Exception { IsolatedCampaignMock.post(name, true); }
    private static void await(String name) throws Exception {
        require(IsolatedCampaignMock.receive(name, Boolean.class, LIMIT), "Incorrect direct-trial signal");
    }
    private static void awaitBoth(String phase) throws Exception {
        await(phase + "-0");
        await(phase + "-1");
    }
    private static void awaitAudit(CampaignDeliveryPilotTest.Audit audit, int count) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (audit.count() < count && System.nanoTime() < deadline) Thread.sleep(2);
        require(audit.count() == count, "Incomplete server HTTP audit");
    }
    private static void require(boolean ok, String message) {
        if (!ok) throw new IllegalStateException(message);
    }
}
