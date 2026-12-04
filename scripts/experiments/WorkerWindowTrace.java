package dev.jinhyeon.notificationlab.experiments;

import java.io.BufferedOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

/** Bounded, per-worker intervals from the end of warm-up through the final database flush. */
public final class WorkerWindowTrace {
    private enum Phase { HTTP, INITIAL, ADMITTED, RESULT }
    private enum Part { CALL, ACQUIRE, SQL, COMMIT }
    private static final int LIMIT = 180_000;
    private static final ThreadLocal<Boolean> GROUPED_RESULT = new ThreadLocal<>();
    private static volatile WorkerWindowTrace active;
    private static boolean finished;
    private final byte[] phases = new byte[LIMIT];
    private final byte[] parts = new byte[LIMIT];
    private final byte[] sizes = new byte[LIMIT];
    private final boolean[] failures = new boolean[LIMIT];
    private final long[] starts = new long[LIMIT];
    private final long[] ends = new long[LIMIT];
    private final List<ClockAnchor> clocks = new ArrayList<>();
    private int count;
    private int dropped;

    private WorkerWindowTrace() { clocks.add(ClockAnchor.sample()); }

    // Each JVM's monotonic clock is related to the common Linux wall clock by bracketed samples.
    private record ClockAnchor(long nanoTime, long epochNanos, long bracketNanos) {
        static ClockAnchor sample() {
            ClockAnchor best = null;
            for (int i = 0; i < 7; i++) {
                long before = System.nanoTime();
                Instant wall = Instant.now();
                long after = System.nanoTime();
                var candidate = new ClockAnchor(before + (after - before) / 2,
                        wall.getEpochSecond() * 1_000_000_000L + wall.getNano(), after - before);
                if (best == null || candidate.bracketNanos < best.bracketNanos) best = candidate;
            }
            return best;
        }
    }

    public static boolean inGroupedResult() { return GROUPED_RESULT.get() != null; }

    public static void groupedResult(int targets, Runnable action) {
        var trace = active;
        if (trace == null) {
            action.run();
            return;
        }
        GROUPED_RESULT.set(true);
        long start = System.nanoTime();
        boolean failed = true;
        try {
            action.run();
            failed = false;
        } finally {
            long end = System.nanoTime();
            GROUPED_RESULT.remove();
            trace.add(Phase.RESULT, Part.CALL, targets, failed, start, end);
        }
    }

    public static void http(long start, long end) {
        var trace = active;
        if (trace != null) trace.add(Phase.HTTP, Part.CALL, 0, false, start, end);
    }

    public static void jdbc(String phaseName, String partName, long start, long end, boolean failed) {
        var trace = active;
        if (trace == null) return;
        Phase phase = switch (phaseName) {
            case "WORKER_INITIAL" -> Phase.INITIAL;
            case "WORKER_ADMITTED" -> Phase.ADMITTED;
            case "WORKER_COMPLETE" -> Phase.RESULT;
            default -> null;
        };
        Part part = switch (partName) {
            case "STORE_CALL" -> Part.CALL;
            case "ACQUIRE" -> Part.ACQUIRE;
            case "EXECUTE" -> Part.SQL;
            case "COMMIT" -> Part.COMMIT;
            default -> null;
        };
        if (phase == null || part == null) return;
        // Single-target completions inside one TransactionTemplate share its physical commit.
        if (phase == Phase.RESULT && part == Part.CALL && inGroupedResult()) return;
        int targets = phase == Phase.RESULT && part == Part.CALL ? 1 : 0;
        trace.add(phase, part, targets, failed, start, end);
    }

    private synchronized void add(Phase phase, Part part, int batchSize, boolean failed, long start, long end) {
        if (count == LIMIT) { dropped++; return; }
        if ((count % 4096) == 0) clocks.add(ClockAnchor.sample());
        phases[count] = (byte) phase.ordinal();
        parts[count] = (byte) part.ordinal();
        sizes[count] = (byte) batchSize;
        failures[count] = failed;
        starts[count] = start;
        ends[count] = end;
        count++;
    }

    public static synchronized void checkpoint(Path directory, String worker) throws IOException {
        if (finished) return;
        if (active == null) {
            active = new WorkerWindowTrace();
        } else {
            var trace = active;
            active = null;
            finished = true;
            trace.write(directory.resolve("window-" + worker + ".bin"));
        }
    }

    private synchronized void write(Path file) throws IOException {
        clocks.add(ClockAnchor.sample());
        try (var out = new DataOutputStream(new BufferedOutputStream(Files.newOutputStream(file)))) {
            out.writeInt(0x4e4c5731); // NLW1
            out.writeInt(count);
            out.writeInt(dropped);
            out.writeInt(clocks.size());
            for (var clock : clocks) {
                out.writeLong(clock.nanoTime());
                out.writeLong(clock.epochNanos());
                out.writeLong(clock.bracketNanos());
            }
            for (int i = 0; i < count; i++) {
                out.writeByte(phases[i]);
                out.writeByte(parts[i]);
                out.writeByte(sizes[i]);
                out.writeBoolean(failures[i]);
                out.writeLong(starts[i]);
                out.writeLong(ends[i]);
            }
        }
    }
}
