package dev.jinhyeon.notificationlab.experiments;

import java.io.BufferedOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;

/** One timing row per newly persisted synthetic campaign receipt. Write only after the drain. */
public final class CampaignReceiptSegments {
    public static final boolean ENABLED = Boolean.getBoolean("campaign.delivery.segmentTiming");
    private static final ThreadLocal<Attempt> CURRENT = new ThreadLocal<>();
    private static volatile CampaignReceiptSegments active;

    private static final class Attempt {
        final int ordinal;
        long lockWait = -1;
        long insert = -1;

        Attempt(int ordinal) { this.ordinal = ordinal; }
    }

    private final long[] waits;
    private final long[] inserts;
    private final long[] checkpoints;
    private final boolean[] recorded;
    private int count;
    private int duplicates;

    private CampaignReceiptSegments(int targets) {
        waits = new long[targets + 1];
        inserts = new long[targets + 1];
        checkpoints = new long[targets + 1];
        recorded = new boolean[targets + 1];
    }

    public static void arm(int targets) {
        if (targets != 100_000 || active != null) throw new IllegalStateException("Unexpected receipt trace size or lifecycle");
        active = new CampaignReceiptSegments(targets);
    }

    public static void begin(String title, String recipient) {
        if (active == null) return;
        CURRENT.remove();
        String prefix = "synthetic-v1-";
        if (!"CAMPAIGN".equals(title) || !recipient.startsWith(prefix)) return;
        try {
            int ordinal = Integer.parseInt(recipient, prefix.length(), recipient.length(), 10);
            if (ordinal > 0 && ordinal < active.recorded.length) CURRENT.set(new Attempt(ordinal));
        } catch (NumberFormatException ignored) {
            // The existing HTTP audit independently checks the fixture identity and response.
        }
    }

    public static void lockAcquired(long start) {
        long end = System.nanoTime();
        var attempt = CURRENT.get();
        if (attempt != null) attempt.lockWait = end - start;
    }

    public static void inserted(long start) {
        long end = System.nanoTime();
        var attempt = CURRENT.get();
        if (attempt != null) attempt.insert = end - start;
    }

    public static void synced(long start) {
        long end = System.nanoTime();
        var attempt = CURRENT.get();
        if (attempt != null) {
            active.record(attempt, end - start);
            CURRENT.remove();
        }
    }

    private synchronized void record(Attempt attempt, long sync) {
        int i = attempt.ordinal;
        if (recorded[i]) { duplicates++; return; }
        recorded[i] = true;
        waits[i] = attempt.lockWait;
        inserts[i] = attempt.insert;
        checkpoints[i] = sync;
        count++;
    }

    public static void export(Path file, Instant[] acceptances) throws IOException {
        active.write(file, acceptances);
    }

    private synchronized void write(Path file, Instant[] acceptances) throws IOException {
        if (acceptances.length != recorded.length || count != recorded.length - 1 || duplicates != 0) {
            throw new IOException("Incomplete or duplicate durable receipt timings");
        }
        try (var out = new DataOutputStream(new BufferedOutputStream(Files.newOutputStream(file)))) {
            out.writeInt(0x4e4c5331); // NLS1. Row position is the synthetic ordinal; no recipient or notification IDs.
            out.writeInt(count);
            for (int i = 1; i <= count; i++) {
                var stamp = acceptances[i];
                if (!recorded[i] || stamp == null || waits[i] < 0 || inserts[i] < 0 || checkpoints[i] < 0) {
                    throw new IOException("Unmatched acceptance or stage timing");
                }
                out.writeLong(Math.addExact(Math.multiplyExact(stamp.getEpochSecond(), 1_000_000_000L), stamp.getNano()));
                out.writeLong(waits[i]);
                out.writeLong(inserts[i]);
                out.writeLong(checkpoints[i]);
            }
        }
    }
}
