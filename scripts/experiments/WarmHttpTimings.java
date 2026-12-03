package dev.jinhyeon.notificationlab.experiments;

import com.fasterxml.jackson.databind.JsonNode;
import java.util.Arrays;
import java.util.EnumMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.stream.LongStream;

/** Bounded, experiment-only duration samples for the measured campaign. Never stores request data. */
public final class WarmHttpTimings {
    private WarmHttpTimings() { }
    public enum Stage {
        CLIENT_TOTAL, CLIENT_LEASE, CLIENT_TO_HEADERS, CLIENT_BODY_AND_CLOSE,
        SERVER_SERVLET, SERVER_LOCK_WAIT, SERVER_LOCK_HELD, SERVER_LOOKUP,
        SERVER_INSERT, SERVER_CHECKPOINT, SERVER_DELAY
    }
    public static final int TARGETS = 10_000;
    private static final ThreadLocal<long[]> ACTIVE = new ThreadLocal<>();
    private static final Map<Stage, long[]> SAMPLES = new EnumMap<>(Stage.class);
    private static final int[] COUNTS = new int[Stage.values().length];
    private static final Map<Stage, Long> DISCARDED = new EnumMap<>(Stage.class);

    public static void begin(String title) {
        if ("CAMPAIGN".equals(title)) {
            var row = new long[Stage.values().length];
            Arrays.fill(row, -1);
            ACTIVE.set(row);
        }
    }

    public static void elapsed(Stage stage, long start) {
        var row = ACTIVE.get();
        if (row != null) row[stage.ordinal()] = System.nanoTime() - start;
    }

    public static synchronized void finish(Stage first, Stage last) {
        var row = ACTIVE.get();
        if (row == null) return;
        ACTIVE.remove();
        for (int i = first.ordinal(); i <= last.ordinal(); i++) {
            Stage stage = Stage.values()[i];
            // A timeout may return before headers. Observing it in finally must preserve the provider result.
            if (row[i] < 0 || COUNTS[i] >= TARGETS) {
                DISCARDED.merge(stage, 1L, Long::sum);
                return;
            }
        }
        for (int i = first.ordinal(); i <= last.ordinal(); i++) {
            Stage stage = Stage.values()[i];
            SAMPLES.computeIfAbsent(stage, unused -> new long[TARGETS])[COUNTS[i]++] = row[i];
        }
    }

    public static synchronized Map<Stage, Long> discardedAt() {
        return Map.copyOf(DISCARDED);
    }

    /** Child processes share durations only through the private control socket, after the drain. */
    public static synchronized Map<Stage, long[]> samples() {
        var copy = new EnumMap<Stage, long[]>(Stage.class);
        SAMPLES.forEach((stage, values) -> copy.put(stage, Arrays.copyOf(values, COUNTS[stage.ordinal()])));
        return copy;
    }

    public static Map<String, Object> summarize(Map<String, JsonNode> workerSamples) {
        var result = new LinkedHashMap<String, Object>();
        var server = samples();
        for (Stage stage : Stage.values()) {
            long[] values = stage.ordinal() < Stage.SERVER_SERVLET.ordinal()
                    ? workerSamples.values().stream().flatMapToLong(worker -> {
                        JsonNode array = worker.required(stage.name());
                        return java.util.stream.StreamSupport.stream(array.spliterator(), false).mapToLong(JsonNode::longValue);
                    }).toArray() : server.get(stage);
            if (values == null || values.length != TARGETS) throw new IllegalStateException("Incomplete " + stage);
            Arrays.sort(values);
            result.put(stage.name(), Map.of("count", values.length,
                    "meanMs", LongStream.of(values).average().orElseThrow() / 1e6,
                    "p50Ms", values[(values.length - 1) / 2] / 1e6,
                    "p95Ms", values[(int) Math.ceil(.95 * values.length) - 1] / 1e6,
                    "p99Ms", values[(int) Math.ceil(.99 * values.length) - 1] / 1e6,
                    "maxMs", values[values.length - 1] / 1e6));
        }
        return result;
    }
}
