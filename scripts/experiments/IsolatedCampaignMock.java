package dev.jinhyeon.notificationlab.campaign.batch;

import com.fasterxml.jackson.databind.ObjectMapper;
import dev.jinhyeon.notificationexperiment.DelayedCampaignResponse;
import dev.jinhyeon.notificationlab.experiments.WarmHttpTimings;
import dev.jinhyeon.notificationmock.MockPushEndpoint;
import dev.jinhyeon.notificationmock.MockServerApplication;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardWatchEventKinds;
import java.time.Duration;
import java.time.Instant;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.springframework.boot.SpringApplication;

/** Private control volume for one disposable campaign. Only the existing /pushes path carries traffic. */
final class IsolatedCampaignMock {
    static final Path CONTROL = Path.of("/lab/shared");
    static final String URL = "http://127.0.0.1:18081";
    private static final ObjectMapper JSON = new ObjectMapper();
    record Ready(String mode, long delayMs, int delayedResponses) { }
    record Arm(String scheduledAt, long coordinator, long workerA, long workerB) { }
    record Snapshot(Map<String, Integer> audit, MockPushEndpoint.Stats stats, Map<String, Object> milestones,
                    List<String> realtimeIds, Map<String, String> receipts,
                    Map<WarmHttpTimings.Stage, long[]> durations, Map<WarmHttpTimings.Stage, Long> discarded,
                    Map<String, CampaignCpuWindow.Sample> cpu) { }

    static boolean enabled() {
        return Boolean.getBoolean("campaign.delivery.isolatedRoles");
    }

    static void post(String name, Object payload) throws IOException {
        Path tmp = CONTROL.resolve(name + ".tmp");
        JSON.writeValue(tmp.toFile(), payload);
        Files.move(tmp, CONTROL.resolve(name), StandardCopyOption.ATOMIC_MOVE);
    }

    static <T> T receive(String name, Class<T> type, Duration timeout) throws IOException, InterruptedException {
        return JSON.readValue(awaitControl(name, timeout, false).toFile(), type);
    }

    private static Path awaitControl(String name, Duration timeout, boolean allowTimeoutCutoff) throws IOException, InterruptedException {
        var file = CONTROL.resolve(name);
        var cutoff = CONTROL.resolve("timeout-cutoff");
        long deadline = System.nanoTime() + timeout.toNanos();
        try (var events = file.getFileSystem().newWatchService()) {
            CONTROL.register(events, StandardWatchEventKinds.ENTRY_CREATE);
            while (true) {
                if (allowTimeoutCutoff && Files.exists(cutoff)) return cutoff;
                if (Files.exists(file)) return file;
                if (Files.exists(CONTROL.resolve("mock-failed"))) throw new IOException("Mock failed before " + name);
                long left = deadline - System.nanoTime();
                var key = left > 0 ? events.poll(left, TimeUnit.NANOSECONDS) : null;
                if (key == null) throw new IOException("Timed out waiting for " + name);
                key.pollEvents();
                if (!key.reset()) throw new IOException("Control directory closed");
            }
        }
    }

    private static boolean receivedControl(String name, Duration timeout, CampaignDeliveryPilotTest.Audit audit,
                                           MockPushEndpoint endpoint, UUID campaignId) throws Exception {
        var file = awaitControl(name, timeout, true);
        if (file.equals(CONTROL.resolve(name))) return true;
        var cutoff = Instant.parse(JSON.readValue(file.toFile(), String.class));
        var observations = audit.campaignAcceptanceTimes();
        post("timeout-acceptance", CampaignAcceptanceCheckpoint.at(cutoff, observations));
        if (System.getProperty(CampaignTimeoutRehearsal.PROPERTY) != null) {
            CampaignTimeoutRehearsal.writeWitness(CONTROL, endpoint, campaignId, observations);
            post("timeout-witness-ready", true);
        }
        return false;
    }

    static String cgroupOf(long pid) throws IOException {
        String group = Files.readString(Path.of("/proc", Long.toString(pid), "cgroup")).strip();
        if (!group.startsWith("0::/") || group.length() <= 4) throw new IOException("Expected a leaf cgroup");
        return group;
    }

    static void startWorker(String name, int port, int perProcess, String url, String quota) throws IOException {
        if (!URL.equals(url) || perProcess != 2 || !quota.matches("test:delivery-pilot:[0-9a-f-]{36}")) {
            throw new IOException("Unexpected isolated worker configuration");
        }
        Path tmp = CONTROL.resolve(name + ".tmp");
        Files.write(tmp, List.of(Integer.toString(port), quota));
        Files.move(tmp, CONTROL.resolve(name + ".start"), StandardCopyOption.ATOMIC_MOVE);
    }

    public static void main(String[] args) throws Exception {
        try {
            runMock();
        } catch (Exception | Error failure) {
            post("mock-failed", failure.getClass().getSimpleName());
            throw failure;
        }
    }

    private static void runMock() throws Exception {
        int targets = Integer.getInteger("campaign.delivery.targets");
        var campaignId = UUID.fromString(System.getenv("CAMPAIGN_EXPERIMENT_FIXED_ID"));
        var audit = new CampaignDeliveryPilotTest.Audit(campaignId, targets,
                CampaignDeliveryBounds.forRun(Boolean.getBoolean("campaign.delivery.load"), targets).maxRealtimeProbes());
        var spring = new SpringApplication(MockServerApplication.class, CampaignDeliveryPilotTest.AuditConfiguration.class);
        spring.setDefaultProperties(Map.of("spring.config.name", "mock-server"));
        spring.addInitializers(ctx -> ctx.getBeanFactory().registerSingleton("pilotAudit", audit));
        try (var ctx = spring.run("--server.address=127.0.0.1", "--server.port=18081",
                "--mock.http.idempotency-file=" + Path.of(".mock-data", UUID.randomUUID().toString()).toAbsolutePath(),
                "--mock.http.mode=SUCCESS", "--mock.http.response-delay-ms=1", "--mock.http.max-in-flight=8",
                "--mock.http.requests-per-window=10000", "--mock.http.window-ms=1000",
                "--logging.level.root=WARN", "--spring.main.banner-mode=off")) {
            var endpoint = ctx.getBean(MockPushEndpoint.class);
            post("mock-ready", new Ready(endpoint.config().mode().name(), endpoint.config().responseDelayMs(),
                    ctx.getBeansOfType(DelayedCampaignResponse.class).size()));
            receive("warm-check", Boolean.class, Duration.ofMinutes(4));
            post("warm-count", audit.warmCount());
            if (!receivedControl("arm", Duration.ofMinutes(3), audit, endpoint, campaignId)) return;
            var arm = JSON.readValue(CONTROL.resolve("arm").toFile(), Arm.class);
            var pids = Map.of("app", arm.coordinator(), "mock", ProcessHandle.current().pid(),
                    "campaign-a", arm.workerA(), "campaign-b", arm.workerB());
            var groups = new LinkedHashMap<String, Path>();
            var topology = new LinkedHashMap<String, Object>();
            for (var entry : pids.entrySet()) {
                Path group = Path.of("/sys/fs/cgroup").resolve(cgroupOf(entry.getValue()).substring(4));
                groups.put(entry.getKey(), group);
            }
            groups.put("mysql", SharedCpuSystem.group("mysql"));
            if (new HashSet<>(groups.values()).size() != groups.size()) throw new IOException("Overlapping cgroups");
            for (var entry : groups.entrySet()) {
                Path path = entry.getValue();
                topology.put(entry.getKey(), Map.of(
                        "inode", Files.getAttribute(path, "unix:ino"), "pid", pids.getOrDefault(entry.getKey(), 0L),
                        "cpus", Files.readString(path.resolve("cpuset.cpus.effective")).strip(),
                        "quota", Files.readString(path.resolve("cpu.max")).strip(),
                        "weight", Files.readString(path.resolve("cpu.weight")).strip(),
                        "memoryMax", Files.readString(path.resolve("memory.max")).strip()));
            }
            var scheduled = Instant.parse(arm.scheduledAt());
            if (audit.summary().get("uniqueCampaign") != 0 || !Instant.now().isBefore(scheduled)) {
                throw new IOException("Campaign already started");
            }
            var window = new CampaignCpuWindow(groups);
            post("armed", topology);
            while (Instant.now().isBefore(scheduled)) Thread.sleep(5);
            audit.startCpuWindow(window);
            if (!receivedControl("checkpoint", Duration.ofMinutes(8), audit, endpoint, campaignId)) return;
            var receipts = Map.<String, String>of();
            if (Boolean.getBoolean("campaign.delivery.precheck100k")) {
                UnforcedCampaignEvidence.exportReceipts(endpoint, CONTROL.resolve("receipts.tsv"));
            } else {
                receipts = UnforcedCampaignEvidence.readReceipts(endpoint);
            }
            post("snapshot", new Snapshot(audit.summary(), endpoint.stats(), audit.milestones(scheduled),
                    audit.realtimeMappings(), receipts,
                    WarmHttpTimings.samples(), WarmHttpTimings.discardedAt(), audit.cpuObservations()));
        }
    }
}
