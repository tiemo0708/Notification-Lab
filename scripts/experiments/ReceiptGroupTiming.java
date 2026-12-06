package dev.jinhyeon.notificationlab.experiments;

import java.io.BufferedOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.BitSet;

/** Bounded, in-memory intervals for one disposable Mock. New receipt hooks run under its store monitor. */
public final class ReceiptGroupTiming {
    public static final boolean ENABLED = Boolean.getBoolean("campaign.delivery.receiptGroupTiming");
    private static final ThreadLocal<Request> REQUEST = ThreadLocal.withInitial(Request::new);
    private static volatile ReceiptGroupTiming active;

    private static final class Request {
        int ordinal;
        long lock;
    }

    private final int[] ordinals;
    private final long[] lockWait;
    private final long[] fill;
    private final long[] resume;
    private final byte[] sizes;
    private final long[] insert;
    private final long[] sync;
    private int staged;
    private int flushed;
    private int groups;
    private volatile int released;

    private ReceiptGroupTiming(int limit) {
        ordinals = new int[limit];
        lockWait = new long[limit];
        fill = new long[limit];
        resume = new long[limit];
        sizes = new byte[limit];
        insert = new long[limit];
        sync = new long[limit];
    }

    public static void arm(int targets, int maxProbes) {
        if (active != null || targets != 100_000 || maxProbes != 20_000) throw new IllegalStateException("Unexpected trace bounds");
        active = new ReceiptGroupTiming(targets + maxProbes);
    }

    public static void arriving(String title, String recipient) {
        if (active == null) return;
        var request = REQUEST.get();
        if ("CAMPAIGN".equals(title) && recipient.startsWith("synthetic-v1-")) {
            request.ordinal = Integer.parseInt(recipient, "synthetic-v1-".length(), recipient.length(), 10);
            if (request.ordinal < 1 || request.ordinal > 100_000) throw new IllegalStateException("Invalid campaign ordinal");
        } else if ("MIXED".equals(title) && recipient.startsWith("pilot-realtime-")) {
            request.ordinal = 0;
        } else {
            throw new IllegalStateException("Unexpected measured cohort");
        }
        request.lock = System.nanoTime();
    }

    public static void acquired() {
        if (active != null) {
            long entered = System.nanoTime();
            var request = REQUEST.get();
            request.lock = entered - request.lock;
        }
    }

    public static int staged() {
        var trace = active;
        if (trace == null) return -1;
        int index = trace.staged++;
        if (index >= trace.ordinals.length) throw new IllegalStateException("Receipt trace full");
        var request = REQUEST.get();
        trace.ordinals[index] = request.ordinal;
        trace.lockWait[index] = request.lock;
        trace.fill[index] = System.nanoTime();
        return index;
    }

    public static void durable(int size, long writeStart, long syncStart, long syncEnd) {
        var trace = active;
        if (trace == null) return;
        if (size < 1 || size > 5 || trace.staged - trace.flushed != size) throw new IllegalStateException("Unmatched group");
        int g = trace.groups++;
        trace.sizes[g] = (byte) size;
        trace.insert[g] = syncStart - writeStart;
        trace.sync[g] = syncEnd - syncStart;
        for (int i = trace.flushed; i < trace.staged; i++) {
            trace.fill[i] = writeStart - trace.fill[i];
            trace.resume[i] = syncEnd;
        }
        trace.flushed = trace.staged;
    }

    public static void released(int index) {
        if (index < 0) return;
        var trace = active;
        trace.resume[index] = System.nanoTime() - trace.resume[index];
        trace.released++;
    }

    public static void export(Path file, Instant[] acceptances) throws IOException {
        var trace = active;
        if (trace == null || trace.released != trace.staged || trace.flushed != trace.staged || acceptances.length != 100_001) {
            throw new IOException("Incomplete receipt trace");
        }
        var seen = new BitSet(acceptances.length);
        try (var out = new DataOutputStream(new BufferedOutputStream(Files.newOutputStream(file)))) {
            out.writeInt(0x4e524731); // NRG1. The binary contains no keys, recipient IDs or payloads.
            out.writeInt(trace.groups);
            out.writeInt(trace.staged);
            int index = 0;
            for (int g = 0; g < trace.groups; g++) {
                int size = trace.sizes[g];
                out.writeByte(size);
                out.writeLong(trace.insert[g]);
                out.writeLong(trace.sync[g]);
                for (int member = 0; member < size; member++, index++) {
                    int ordinal = trace.ordinals[index];
                    long stamp = 0;
                    if (ordinal > 0) {
                        if (seen.get(ordinal) || acceptances[ordinal] == null) throw new IOException("Unmatched campaign receipt");
                        seen.set(ordinal);
                        var time = acceptances[ordinal];
                        stamp = time.getEpochSecond() * 1_000_000_000L + time.getNano();
                    }
                    out.writeLong(stamp);
                    out.writeLong(trace.lockWait[index]);
                    out.writeLong(trace.fill[index]);
                    out.writeLong(trace.resume[index]);
                }
            }
            if (index != trace.staged || seen.cardinality() != 100_000) throw new IOException("Missing campaign receipt");
        }
    }
}
