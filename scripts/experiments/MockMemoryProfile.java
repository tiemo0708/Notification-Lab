package dev.jinhyeon.notificationlab.campaign.batch;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.lang.management.MemoryMXBean;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;

/** Optional cgroup-v2 measurement for the isolated, durable Mock. */
final class MockMemoryProfile {
    static final String PROPERTY = "campaign.delivery.mockMemoryProfile";
    private static final Set<String> STAT = Set.of("anon", "file", "kernel", "sock", "shmem", "file_mapped",
            "file_dirty", "file_writeback", "active_file", "inactive_file", "slab", "pagetables", "kernel_stack",
            "pgscan", "pgsteal", "pgscan_direct", "pgsteal_direct", "pgscan_kswapd", "pgsteal_kswapd",
            "workingset_refault_file", "pgmajfault");
    private static final Set<String> RSS = Set.of("VmRSS", "RssAnon", "RssFile", "RssShmem", "VmSwap");
    private final MemoryMXBean jvm = ManagementFactory.getMemoryMXBean();
    private final Path h2File;
    private final long pageSize;

    MockMemoryProfile() throws IOException {
        try (var files = Files.list(Path.of(".mock-data"))) {
            var databases = files.filter(p -> p.toString().endsWith(".mv.db")).toList();
            if (databases.size() != 1) throw new IOException("Expected one H2 MVStore file");
            h2File = databases.getFirst();
        }
        try (var lines = Files.lines(Path.of("/proc/self/smaps"))) {
            var size = lines.filter(line -> line.startsWith("KernelPageSize:")).findFirst().orElseThrow();
            pageSize = kib(size.split("\\s+"));
        }
    }

    static boolean enabled() {
        return Boolean.getBoolean(PROPERTY);
    }

    private static long kib(String[] row) throws IOException {
        if (row.length != 3 || !row[2].equals("kB")) throw new IOException("Unexpected procfs size unit");
        return Long.parseLong(row[1]) * 1024;
    }

    static Map<String, Long> read(Path group, Path process) throws IOException {
        var numbers = new LinkedHashMap<String, Long>();
        for (String gauge : List.of("memory.current", "memory.peak", "memory.swap.current")) {
            numbers.put(gauge, Long.parseLong(Files.readString(group.resolve(gauge)).strip()));
        }
        for (String line : Files.readAllLines(group.resolve("memory.stat"))) {
            var row = line.split("\\s+");
            if (STAT.contains(row[0])) numbers.put(row[0], Long.parseLong(row[1]));
        }
        for (String line : Files.readAllLines(group.resolve("memory.events"))) {
            var row = line.split("\\s+");
            numbers.put("event." + row[0], Long.parseLong(row[1]));
        }
        for (String line : Files.readAllLines(group.resolve("memory.pressure"))) {
            var row = line.split("\\s+");
            for (String item : row) {
                if (item.startsWith("total=")) numbers.put("psi." + row[0], Long.parseLong(item.substring(6)));
            }
        }
        for (String line : Files.readAllLines(process.resolve("status"))) {
            int colon = line.indexOf(':');
            if (colon > 0 && RSS.contains(line.substring(0, colon))) {
                numbers.put(line.substring(0, colon), kib(line.split("\\s+")));
            }
        }
        if (!numbers.keySet().containsAll(STAT) || !numbers.keySet().containsAll(RSS)
                || !numbers.keySet().containsAll(List.of("event.max", "event.sock_throttled", "event.oom_kill",
                        "psi.some", "psi.full"))) throw new IOException("Incomplete Mock memory sample");
        return numbers;
    }

    Map<String, Long> boundary(Path group) throws IOException {
        var numbers = read(group, Path.of("/proc/self"));
        var heap = jvm.getHeapMemoryUsage();
        numbers.put("heap.used", heap.getUsed());
        numbers.put("heap.committed", heap.getCommitted());
        numbers.put("heap.max", heap.getMax());
        numbers.put("nonheap.used", jvm.getNonHeapMemoryUsage().getUsed());
        numbers.put("h2.fileBytes", Files.size(h2File));
        numbers.put("kernelPageBytes", pageSize);
        return numbers;
    }

    record Tick(String fromUtc, String toUtc, Map<String, Long> values) {}

    /** The coordinator pays for the periodic reads and writes the trace after the drain. */
    static final class Timeline implements AutoCloseable {
        private final Path output;
        private final List<Tick> samples = new ArrayList<>();
        private final ScheduledExecutorService executor = Executors.newSingleThreadScheduledExecutor();
        private ScheduledFuture<?> task;
        private boolean closed;

        Timeline(Path output) {
            this.output = output.resolve("mock-memory-samples.json");
        }

        void start(long pid, Instant scheduledAt) throws IOException {
            Path group = SharedCpuSystem.group("mock");
            if (!Files.isSameFile(group, Path.of("/sys/fs/cgroup").resolve(IsolatedCampaignMock.cgroupOf(pid).substring(4)))) {
                throw new IOException("Mock process and cgroup differ");
            }
            Path process = Path.of("/proc", Long.toString(pid));
            read(group, process);
            long delay = Math.max(0, Duration.between(Instant.now(), scheduledAt.minusMillis(250)).toMillis());
            task = executor.scheduleWithFixedDelay(() -> {
                try {
                    if (samples.size() >= 5000) throw new IOException("Mock memory trace exceeded the time bound");
                    String from = Instant.now().toString();
                    var values = read(group, process);
                    samples.add(new Tick(from, Instant.now().toString(), values));
                } catch (IOException e) {
                    throw new java.io.UncheckedIOException(e);
                }
            }, delay, 100, TimeUnit.MILLISECONDS);
        }

        @Override
        public void close() throws IOException, InterruptedException {
            if (closed) return;
            closed = true;
            executor.shutdown();
            if (!executor.awaitTermination(5, TimeUnit.SECONDS)) {
                executor.shutdownNow();
                throw new IOException("Mock memory sampler did not stop");
            }
            if (task == null) return;
            if (!task.isCancelled()) {
                try {
                    task.get();
                } catch (ExecutionException e) {
                    throw new IOException("Mock memory sampler failed", e.getCause());
                }
            }
            new ObjectMapper().writeValue(output.toFile(), samples);
        }
    }
}
