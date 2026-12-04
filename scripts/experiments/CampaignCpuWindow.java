package dev.jinhyeon.notificationlab.campaign.batch;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Two cgroup reads around the measured campaign, on the JVM that observes Mock acceptances. */
final class CampaignCpuWindow {
    private static final List<String> CPU_FIELDS = List.of(
            "usage_usec", "user_usec", "system_usec", "nr_periods", "nr_throttled", "throttled_usec");

    record Sample(String fromUtc, String toUtc, long fromNanos, long toNanos,
                  Map<String, Map<String, Long>> groups) { }

    private final Map<String, Path> groups;
    private Sample start;
    private Sample end;
    private IOException endFailure;

    CampaignCpuWindow() throws IOException {
        this(Map.of("app", SharedCpuSystem.group("app"), "mysql", SharedCpuSystem.group("mysql")));
    }

    CampaignCpuWindow(Map<String, Path> groups) {
        this.groups = Map.copyOf(groups);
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
        var values = new LinkedHashMap<String, Map<String, Long>>();
        for (var entry : groups.entrySet()) values.put(entry.getKey(), counters(entry.getValue()));
        long toNanos = System.nanoTime();
        return new Sample(fromUtc.toString(), Instant.now().toString(), fromNanos, toNanos, values);
    }

    private static Map<String, Long> counters(Path group) throws IOException {
        var result = new LinkedHashMap<String, Long>();
        for (String line : Files.readAllLines(group.resolve("cpu.stat"))) {
            String[] row = line.split("\\s+");
            if (CPU_FIELDS.contains(row[0])) result.put(row[0], Long.parseLong(row[1]));
        }
        if (!result.keySet().containsAll(CPU_FIELDS)) throw new IOException("Missing CPU counters");
        for (String line : Files.readAllLines(group.resolve("memory.events"))) {
            String[] row = line.split("\\s+");
            result.put("memory_" + row[0], Long.parseLong(row[1]));
        }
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
