package dev.jinhyeon.notificationlab.campaign.batch;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Two cgroup reads around the measured campaign, on the coordinator JVM. */
final class CampaignCpuWindow {
    private static final List<String> CPU_FIELDS = List.of(
            "usage_usec", "user_usec", "system_usec", "nr_periods", "nr_throttled", "throttled_usec");

    record Sample(String fromUtc, String toUtc, long fromNanos, long toNanos,
                  Map<String, Map<String, Long>> groups) { }

    private final Path app;
    private final Path mysql;
    private Sample start;
    private Sample end;
    private IOException endFailure;

    CampaignCpuWindow() throws IOException {
        app = SharedCpuSystem.group("app");
        mysql = SharedCpuSystem.group("mysql");
    }

    void start() throws IOException {
        start = sample();
    }

    void finish() {
        try {
            end = sample();
        } catch (IOException failure) {
            // The audit has already recorded the final acceptance. Report a sampling error separately.
            endFailure = failure;
        }
    }

    Map<String, Sample> observations() throws IOException {
        if (endFailure != null) throw endFailure;
        if (start == null || end == null) throw new IOException("Incomplete campaign CPU window");
        return Map.of("start", start, "end", end);
    }

    private Sample sample() throws IOException {
        Instant fromUtc = Instant.now();
        long fromNanos = System.nanoTime();
        var groups = Map.of("app", counters(app), "mysql", counters(mysql));
        long toNanos = System.nanoTime();
        return new Sample(fromUtc.toString(), Instant.now().toString(), fromNanos, toNanos, groups);
    }

    private static Map<String, Long> counters(Path group) throws IOException {
        var result = new LinkedHashMap<String, Long>();
        for (String line : Files.readAllLines(group.resolve("cpu.stat"))) {
            String[] row = line.split("\\s+");
            if (CPU_FIELDS.contains(row[0])) result.put(row[0], Long.parseLong(row[1]));
        }
        if (!result.keySet().containsAll(CPU_FIELDS)) throw new IOException("Missing CPU counters");
        for (String resource : List.of("cpu", "io")) {
            for (String line : Files.readAllLines(group.resolve(resource + ".pressure"))) {
                String[] fields = line.split("\\s+");
                for (String field : fields) {
                    if (field.startsWith("total=")) {
                        result.put(resource + "_" + fields[0] + "_usec", Long.parseLong(field.substring(6)));
                    }
                }
            }
            if (!result.containsKey(resource + "_some_usec") || !result.containsKey(resource + "_full_usec")) {
                throw new IOException("Missing " + resource + " pressure");
            }
        }
        return result;
    }
}
