package dev.jinhyeon.notificationlab.campaign.batch;

import dev.jinhyeon.notificationlab.campaign.batch.RealtimeJvmObservation.Kind;
import dev.jinhyeon.notificationlab.campaign.batch.RealtimeJvmObservation.Span;
import dev.jinhyeon.notificationlab.campaign.batch.RealtimeJvmObservation.Window;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.SortedMap;
import java.util.concurrent.TimeUnit;
import jdk.jfr.Event;
import jdk.jfr.Name;

/** Opt-in control. The optional history reader has its own bounded queue and connection. */
public final class RealtimeSelectProbe implements AutoCloseable {
    static final String EVENT = "lab.RealtimeSelect";
    private static final int MAX = 24_000;
    private static final long DELAY_MS = 10;
    private final Thread worker;
    private final Path gate;
    private volatile boolean stopping;
    private boolean completed;

    @Name(EVENT)
    static final class Marker extends Event {
        int position;
    }

    RealtimeSelectProbe(int port) {
        this(port, System.getenv("SPRING_DATASOURCE_PASSWORD"),
                System.getProperty("test.realtime.selectHistory") == null ? null
                        : Path.of(System.getProperty("test.realtime.selectHistory")),
                System.getProperty("test.realtime.fixedGate") == null ? null
                        : Path.of(System.getProperty("test.realtime.fixedGate")), "app");
    }

    public RealtimeSelectProbe(int port, String password) {
        this(port, password, null);
    }

    public RealtimeSelectProbe(int port, String password, Path output) {
        this(port, password, output, null);
    }

    public RealtimeSelectProbe(int port, String password, Path output, Path gate) {
        this(port, password, output, gate, "test");
    }

    private RealtimeSelectProbe(int port, String password, Path output, Path gate, String role) {
        this.gate = gate;
        worker = Thread.ofPlatform().daemon(true).name("realtime-select-probe")
                .start(() -> run(port, password, output, role));
    }

    private void run(int port, String password, Path output, String role) {
        try (var connection = RealtimeDbObservation.connect(port, password);
             var statement = connection.createStatement();
             var history = output == null ? null : new SelectHistory(connection, port, password, role, output)) {
            if (gate != null) {
                Files.createFile(FixedProbeSchedule.signal(gate, role, "ready"));
                long start = System.nanoTime();
                while (!stopping && !Files.exists(gate)) {
                    if (System.nanoTime() - start > TimeUnit.SECONDS.toNanos(90)) return;
                    Thread.sleep(5);
                }
            }
            int count = 0;
            long origin = System.nanoTime();
            long previousStart = origin;
            while (!stopping && count < (gate == null ? MAX : FixedProbeSchedule.SELECTS)) {
                if (gate != null) FixedProbeSchedule.awaitQuery(origin, count, previousStart);
                var event = new Marker();
                event.position = ++count;
                String query = history == null && gate == null ? "SELECT 1" : SelectHistory.tagged(role, count);
                if (gate != null) previousStart = System.nanoTime();
                event.begin();
                try (var result = statement.executeQuery(query)) {
                    if (!result.next() || result.getInt(1) != 1 || result.next()) return;
                }
                event.end();
                event.commit();
                if (history != null) history.completed(count);
                if (gate != null && count % FixedProbeSchedule.CHECKPOINT == 0) {
                    Files.createFile(FixedProbeSchedule.signal(gate, role, Integer.toString(count)));
                }
                if (gate == null) Thread.sleep(DELAY_MS);
            }
            completed = gate == null ? stopping && count > 0 && count < MAX : count == FixedProbeSchedule.SELECTS;
            if (gate != null && completed) Files.createFile(FixedProbeSchedule.signal(gate, role, "done"));
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        } catch (Exception failure) {
            completed = false; // Fail the trial on close without exporting driver messages.
        }
    }

    @Override public void close() throws InterruptedException {
        stopping = true;
        worker.join(5_000);
        if (worker.isAlive() || !completed) throw new IllegalStateException("Incomplete independent MySQL probe");
    }

    record Interval(int position, long start, long end, long thread) { }
    public record Range(long startNs, long endNs) { }
    public record Query(int position, long startNs, long elapsedNs, List<Range> reads) { }
    public record Pair(int ordinal, long startNs, List<Range> reads, int overlapping, long sharedReadNs) { }
    public record Report(List<Query> queries, List<Pair> requests, FixedProbeSchedule.Timing timing) { }

    // Keep only relative times. The probe and POSTs were recorded on the same child JVM clock.
    static Report match(SortedMap<Integer, Window> requests, List<Interval> events, List<Span> spans) {
        if (events.isEmpty()) return null;
        long origin = requests.get(requests.firstKey()).start();
        long last = requests.get(requests.lastKey()).end();
        long thread = events.getFirst().thread();
        var reads = spans.stream().filter(s -> s.kind() == Kind.MYSQL_READ)
                .sorted(Comparator.comparingLong(Span::start)).toList();
        var control = reads.stream().filter(s -> s.thread() == thread).toList();
        var queries = new ArrayList<Query>();
        long previous = Long.MIN_VALUE;
        int position = 0;
        var ordered = events.stream().sorted(Comparator.comparingInt(Interval::position)).toList();
        for (var q : ordered) {
            if (q.position() != ++position || position > MAX || q.thread() != thread
                    || q.start() < previous || q.end() <= q.start()) {
                throw new IllegalStateException("Invalid independent query series");
            }
            previous = q.end();
            if (q.end() > origin && q.start() < last) {
                queries.add(new Query(q.position(), q.start() - origin, q.end() - q.start(),
                        clip(control, thread, q.start(), q.end(), origin)));
            }
        }
        if (queries.isEmpty()) throw new IllegalStateException("No independent queries during the trial");
        var pairs = new ArrayList<Pair>();
        requests.forEach((ordinal, w) -> {
            if (w.thread() == thread) throw new IllegalStateException("Probe reused a request thread");
            var app = clip(reads, w.thread(), w.start(), w.end(), origin);
            int overlapping = 0;
            long shared = 0;
            for (var q : queries) {
                if (q.startNs() >= w.end() - origin) break;
                if (q.startNs() + q.elapsedNs() <= w.start() - origin) continue;
                overlapping++;
                for (var a : app) for (var b : q.reads()) {
                    shared += Math.max(0, Math.min(a.endNs(), b.endNs()) - Math.max(a.startNs(), b.startNs()));
                }
            }
            pairs.add(new Pair(ordinal, w.start() - origin, app, overlapping, shared));
        });
        var timing = Boolean.getBoolean("preparedFcm.fixedReads")
                ? FixedProbeSchedule.timing(ordered.stream().mapToLong(q -> q.start() - ordered.getFirst().start()).toArray(),
                        FixedProbeSchedule.SELECT_STEP_NS) : null;
        return new Report(queries, pairs, timing);
    }

    // Intersect the two unions, not the sum of all nested socket event pairs.
    private static List<Range> clip(List<Span> reads, long thread, long start, long end, long origin) {
        var result = new ArrayList<Range>();
        long until = start;
        for (var span : reads) {
            if (span.start() >= end) break;
            if (span.thread() != thread || span.end() <= until) continue;
            long left = Math.max(until, span.start());
            long right = Math.min(end, span.end());
            if (right > left) result.add(new Range(left - origin, right - origin));
            until = right;
        }
        return result;
    }
}
