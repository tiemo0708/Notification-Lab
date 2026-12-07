package dev.jinhyeon.notificationlab.experiments;

import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReferenceArray;

/** Test-only hooks for the isolated receipt store in direct HTTP and scheduled campaign trials. */
public final class DirectReceiptWait {
    public static final boolean ENABLED = Boolean.getBoolean("direct.receiptWait");
    private static final int HISTORY = 8192;
    private static final int WAIT_LIMIT = 32;
    private static final ThreadLocal<Member> request = new ThreadLocal<>();
    private static final AtomicReferenceArray<Group> recent = new AtomicReferenceArray<>(HISTORY);
    private static volatile boolean armed;
    private static volatile int newest;
    // Only store-monitor owners change these references or publish write boundaries.
    private static Group open;

    public static final class Member {
        private volatile Instant trying, acquired, joined, released;
        private volatile Group group;
        private final ArrayList<Wait> waits = new ArrayList<>(2);
        private int waitCount;
    }

    private static final class Wait {
        final Instant start = Instant.now();
        Instant returned;
    }

    private static final class Group {
        final int sequence;
        volatile int size;
        volatile long writer;
        volatile Instant write, checkpoint, durable;
        Group(int sequence) { this.sequence = sequence; }
    }

    public static void arm() { armed = true; }

    public static Member enter() {
        if (!armed) return null;
        var member = new Member();
        request.set(member);
        return member;
    }

    public static void exit() { request.remove(); }
    public static void trying() {
        var member = request.get();
        if (member != null) member.trying = Instant.now();
    }

    public static void acquired() {
        var member = request.get();
        if (member != null) member.acquired = Instant.now();
    }

    public static void joined(int size) {
        var member = request.get();
        if (member == null) return;
        if (size == 1) {
            open = new Group(newest + 1);
            recent.set(open.sequence % HISTORY, open);
            newest = open.sequence;
        }
        open.size = size;
        member.group = open;
        member.joined = Instant.now();
    }

    public static void beforeWait() {
        var member = request.get();
        if (member == null) return;
        synchronized (member) {
            if (++member.waitCount <= WAIT_LIMIT) member.waits.add(new Wait());
        }
    }

    public static void afterWait() {
        var member = request.get();
        if (member == null) return;
        synchronized (member) {
            if (member.waitCount <= WAIT_LIMIT) member.waits.getLast().returned = Instant.now();
        }
    }

    public static void writing() {
        if (open == null) return;
        open.writer = Thread.currentThread().threadId();
        open.write = Instant.now();
    }

    public static void checkpointing() { if (open != null) open.checkpoint = Instant.now(); }
    public static void durable() {
        if (open == null) return;
        open.durable = Instant.now();
        open = null;
    }

    public static void released() {
        var member = request.get();
        if (member != null) member.released = Instant.now();
    }

    private static String utc(Instant instant) { return instant == null ? null : instant.toString(); }

    private static Map<String, Object> groupSnapshot(Group g) {
        var out = new LinkedHashMap<String, Object>();
        out.put("sequence", g.sequence);
        out.put("size", g.size);
        out.put("writerThread", g.writer == 0 ? null : g.writer);
        out.put("writeUtc", utc(g.write));
        out.put("checkpointUtc", utc(g.checkpoint));
        out.put("durableUtc", utc(g.durable));
        return out;
    }

    private static boolean overlaps(Instant start, Instant end, Instant left, Instant right, Instant now) {
        return start != null && left != null && start.isBefore(right == null ? now : right)
                && left.isBefore(end == null ? now : end);
    }

    /** Never acquire the store monitor when collecting a timed-out, possibly still active request. */
    public static Map<String, Object> describe(Member member) {
        var out = new LinkedHashMap<String, Object>();
        synchronized (member) {
            Instant now = Instant.now();
            Group own = member.group;
            out.put("snapshotUtc", utc(now));
            out.put("tryingUtc", utc(member.trying));
            out.put("acquiredUtc", utc(member.acquired));
            out.put("joinedUtc", utc(member.joined));
            out.put("releasedUtc", utc(member.released));
            out.put("ownGroup", own == null ? null : groupSnapshot(own));
            out.put("waitCount", member.waitCount);
            out.put("waits", member.waits.stream().map(w -> java.util.Arrays.asList(utc(w.start), utc(w.returned))).toList());
            var foreign = new ArrayList<Map<String, Object>>();
            int last = newest, first = Math.max(1, last - HISTORY + 1);
            boolean historyCovered = first == 1;
            // Writes are serialized by the store monitor. Earlier durable groups cannot overlap this request.
            for (int i = last; i >= first; i--) {
                Group g = recent.get(i % HISTORY);
                if (g == null || g.sequence != i) continue;
                if (g.durable != null && member.trying != null && !g.durable.isAfter(member.trying)) {
                    historyCovered = true;
                    break;
                }
                if (g == own || g.write == null) continue;
                if (overlaps(g.write, g.durable, member.trying, member.acquired, now)
                        || member.waits.stream().anyMatch(w -> overlaps(g.write, g.durable, w.start, w.returned, now))) {
                    foreign.add(groupSnapshot(g));
                }
            }
            java.util.Collections.reverse(foreign);
            out.put("foreignHistoryCovered", historyCovered);
            out.put("foreignWritesDuringWait", foreign);
        }
        return out;
    }
}
