package dev.jinhyeon.notificationlab.campaign.batch;

import java.nio.file.Path;
import java.util.Arrays;
import java.util.concurrent.TimeUnit;

/** Optional, finite test workload. Use elapsed time locally, never compare nanoTime between JVMs. */
public final class FixedProbeSchedule {
    public static final int SECONDS = 110;
    public static final int GETS = SECONDS * 250;
    public static final int SELECTS = SECONDS * 80;
    public static final long GET_STEP_NS = 4_000_000;
    static final long SELECT_STEP_NS = 12_500_000;

    private FixedProbeSchedule() { }

    public static Path signal(Path gate, String role, String state) {
        return gate.resolveSibling(gate.getFileName() + "." + role + "." + state);
    }

    // Index zero is due immediately. A late wakeup never overrides the caller's minimum gap.
    public static long delay(long now, long origin, int index, long stepNs) {
        return Math.max(0, index * stepNs - (now - origin));
    }

    // An exceptionally slow read consumes its own slot. Never run two queries concurrently.
    static long queryDelay(long now, long origin, int index, long previousStart) {
        long wait = delay(now, origin, index, SELECT_STEP_NS);
        return index == 0 ? wait : Math.max(wait, 10_000_000L - (now - previousStart));
    }

    static void awaitQuery(long origin, int index, long previousStart) throws InterruptedException {
        for (;;) {
            long now = System.nanoTime();
            long wait = queryDelay(now, origin, index, previousStart);
            if (wait == 0) return;
            TimeUnit.NANOSECONDS.sleep(wait);
        }
    }

    public static final int CHECKPOINT = 800;

    public record Timing(int count, long lastStartUs, long p95LateUs, long maxLateUs, int[] startsPerTenSeconds) { }

    public static Timing timing(long[] relativeNs, long stepNs) {
        long[] late = new long[relativeNs.length];
        int[] bins = new int[SECONDS / 10 + 1]; // Last bin includes any overrun.
        for (int i = 0; i < relativeNs.length; i++) {
            if (relativeNs[i] < 0 || (i > 0 && relativeNs[i] <= relativeNs[i - 1])) {
                throw new IllegalArgumentException("Non-increasing read timestamps");
            }
            bins[(int) Math.min(bins.length - 1, relativeNs[i] / 10_000_000_000L)]++;
            late[i] = Math.max(0, relativeNs[i] - i * stepNs) / 1_000;
        }
        Arrays.sort(late);
        return new Timing(late.length, relativeNs[late.length - 1] / 1_000,
                late[Math.ceilDiv(late.length * 95, 100) - 1], late[late.length - 1], bins);
    }
}
