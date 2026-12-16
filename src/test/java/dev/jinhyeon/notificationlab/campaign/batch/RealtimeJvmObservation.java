package dev.jinhyeon.notificationlab.campaign.batch;

import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.lang.management.ThreadMXBean;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.TreeMap;
import jdk.jfr.Event;
import jdk.jfr.Name;
import jdk.jfr.Recording;
import jdk.jfr.consumer.RecordingFile;

/** Test-only. Keep raw JFR in the trial directory and export durations by synthetic ordinal only. */
public final class RealtimeJvmObservation {
    private static final String REQUEST = "lab.RealtimeAdmission";
    private static final ThreadMXBean CPU = ManagementFactory.getThreadMXBean();
    private static final List<String> WAITS = List.of("jdk.ThreadPark", "jdk.ThreadSleep",
            "jdk.JavaMonitorEnter", "jdk.JavaMonitorWait", "jdk.SocketRead", "jdk.SocketWrite");

    private RealtimeJvmObservation() { }

    static Recording start(Path destination) throws IOException {
        if (!CPU.isCurrentThreadCpuTimeSupported() || !CPU.isThreadCpuTimeEnabled()) {
            throw new IllegalStateException("Request thread CPU time unavailable");
        }
        var recording = new Recording();
        recording.setMaxSize(32L * 1024 * 1024);
        recording.setDestination(destination);
        recording.setDumpOnExit(true);
        recording.enable(Admission.class).withoutStackTrace().withoutThreshold();
        recording.enable(RealtimeSelectProbe.Marker.class).withoutStackTrace().withoutThreshold();
        recording.enable(RealtimeJdbcReads.Marker.class).withoutStackTrace().withoutThreshold();
        for (var event : List.of("jdk.DataLoss", "jdk.GCPhasePause", "jdk.SafepointBegin", "jdk.SafepointEnd")) {
            recording.enable(event).withoutStackTrace().withoutThreshold();
        }
        for (var event : WAITS) {
            recording.enable(event).withoutStackTrace().withThreshold(Duration.ofMillis(1));
        }
        recording.start();
        return recording;
    }

    @Name(REQUEST)
    static final class Admission extends Event {
        int ordinal;
        long cpuNs;

        Admission(int ordinal) {
            this.ordinal = ordinal;
            cpuNs = CPU.getCurrentThreadCpuTime();
            begin();
        }

        void finish() {
            end();
            long now = CPU.getCurrentThreadCpuTime();
            if (cpuNs < 0 || now < cpuNs) throw new IllegalStateException("Invalid request thread CPU time");
            cpuNs = now - cpuNs;
            commit();
        }
    }

    enum Kind { GC, SAFEPOINT, PARK, SLEEP, MONITOR, MYSQL_READ, MYSQL_WRITE, OTHER_SOCKET }
    record Span(long start, long end, long thread, Kind kind) {
        boolean global() { return kind == Kind.GC || kind == Kind.SAFEPOINT; }
    }
    record Window(long start, long end, long thread, long cpuNs) { }
    public record Sample(int ordinal, long elapsedNs, long cpuNs, long gcNs, long safepointNs,
                         long parkNs, long sleepNs, long monitorNs, long mysqlReadNs, long mysqlWriteNs,
                         long otherSocketNs, long waitUnionNs, long observedUnionNs) { }
    public record Paired(Report application, SeparateJvmSelect.Comparison separate) { }
    public record Report(int gcPauses, int safepoints, List<Sample> samples,
                         List<RealtimeJdbcReads.Sample> jdbc, RealtimeSelectProbe.Report control) { }

    // The JFR file is not ordered across thread buffers. Pair and sort after the child has exited.
    public static Report read(Path file, int mysqlPort, int expected) throws IOException {
        return readBoth(file, mysqlPort, expected, null).application();
    }

    public static Paired readBoth(Path file, int mysqlPort, int expected, Path separate) throws IOException {
        var requests = new TreeMap<Integer, Window>();
        var calls = new HashMap<Integer, List<RealtimeJdbcReads.Interval>>();
        var starts = new HashMap<Long, Long>();
        var ends = new HashMap<Long, Long>();
        var spans = new ArrayList<Span>();
        var selects = new ArrayList<RealtimeSelectProbe.Interval>();
        try (var recording = new RecordingFile(file)) {
            while (recording.hasMoreEvents()) {
                var event = recording.readEvent();
                String name = event.getEventType().getName();
                long start = nanos(event.getStartTime());
                long end = nanos(event.getEndTime());
                switch (name) {
                    case "jdk.DataLoss" -> throw new IllegalStateException("Incomplete JFR recording");
                    case RealtimeSelectProbe.EVENT -> selects.add(new RealtimeSelectProbe.Interval(
                            event.getInt("position"), start, end, event.getThread().getJavaThreadId()));
                    case RealtimeJdbcReads.EVENT -> RealtimeJdbcReads.collect(calls, event, start, end);
                    case REQUEST -> {
                        var request = new Window(start, end, event.getThread().getJavaThreadId(), event.getLong("cpuNs"));
                        if (requests.put(event.getInt("ordinal"), request) != null) {
                            throw new IllegalStateException("Duplicate JFR request");
                        }
                    }
                    case "jdk.GCPhasePause" -> spans.add(new Span(start, end, 0, Kind.GC));
                    case "jdk.SafepointBegin" -> starts.put(event.getLong("safepointId"), start);
                    case "jdk.SafepointEnd" -> ends.put(event.getLong("safepointId"), end);
                    default -> {
                        if (!WAITS.contains(name)) continue;
                        Kind kind = switch (name) {
                            case "jdk.ThreadPark" -> Kind.PARK;
                            case "jdk.ThreadSleep" -> Kind.SLEEP;
                            case "jdk.SocketRead" -> event.getInt("port") == mysqlPort ? Kind.MYSQL_READ : Kind.OTHER_SOCKET;
                            case "jdk.SocketWrite" -> event.getInt("port") == mysqlPort ? Kind.MYSQL_WRITE : Kind.OTHER_SOCKET;
                            default -> Kind.MONITOR;
                        };
                        if (event.getThread() != null) spans.add(new Span(start, end, event.getThread().getJavaThreadId(), kind));
                    }
                }
            }
        }
        if (requests.size() != expected || requests.firstKey() != 1 || requests.lastKey() != expected) {
            throw new IllegalStateException("Missing JFR requests");
        }
        long first = requests.firstEntry().getValue().start();
        long last = requests.lastEntry().getValue().end();
        // A dump may begin or end inside a safepoint outside the measured window.
        for (var entry : starts.entrySet()) {
            long from = entry.getValue();
            Long to = ends.remove(entry.getKey());
            if (to == null && from > last) continue;
            if (to == null || to < from) throw new IllegalStateException("Missing safepoint end");
            spans.add(new Span(from, to, 0, Kind.SAFEPOINT));
        }
        if (ends.values().stream().anyMatch(to -> to >= first)) throw new IllegalStateException("Missing safepoint start");
        var control = RealtimeSelectProbe.match(requests, selects, spans);
        var outside = separate == null ? null : SeparateJvmSelect.read(separate, mysqlPort, requests, spans);
        spans.removeIf(s -> s.end() <= first || s.start() >= last);
        var samples = new ArrayList<Sample>();
        if (!calls.isEmpty() && !calls.keySet().equals(requests.keySet())) {
            throw new IllegalStateException("Missing JDBC request markers");
        }
        var jdbc = new ArrayList<RealtimeJdbcReads.Sample>();
        requests.forEach((index, window) -> {
            var sample = summarize(index, window, spans);
            samples.add(sample);
            if (!calls.isEmpty()) {
                jdbc.add(RealtimeJdbcReads.match(index, window, calls.get(index), spans, sample.mysqlReadNs()));
            }
        });
        var report = new Report((int) spans.stream().filter(s -> s.kind() == Kind.GC).count(),
                (int) spans.stream().filter(s -> s.kind() == Kind.SAFEPOINT).count(), samples, jdbc, control);
        return new Paired(report, outside);
    }

    static long nanos(Instant time) {
        return time.getEpochSecond() * 1_000_000_000L + time.getNano();
    }

    static Sample summarize(int index, Window window, List<Span> spans) {
        var relevant = spans.stream().filter(s -> s.start() < window.end() && s.end() > window.start())
                .filter(s -> s.global() || s.thread() == window.thread())
                .sorted(Comparator.comparingLong(Span::start)).toList();
        var durations = new long[Kind.values().length];
        var until = new long[durations.length];
        long waitEnd = window.start(), allEnd = window.start(), waits = 0, all = 0;
        for (var s : relevant) {
            int i = s.kind().ordinal();
            long start = Math.max(s.start(), window.start());
            long end = Math.min(s.end(), window.end());
            durations[i] += Math.max(0, end - Math.max(start, until[i]));
            until[i] = Math.max(until[i], end);
            if (!s.global()) {
                waits += Math.max(0, end - Math.max(start, waitEnd));
                waitEnd = Math.max(waitEnd, end);
            }
            all += Math.max(0, end - Math.max(start, allEnd));
            allEnd = Math.max(allEnd, end);
        }
        return new Sample(index, window.end() - window.start(), window.cpuNs(),
                durations[Kind.GC.ordinal()], durations[Kind.SAFEPOINT.ordinal()], durations[Kind.PARK.ordinal()],
                durations[Kind.SLEEP.ordinal()], durations[Kind.MONITOR.ordinal()], durations[Kind.MYSQL_READ.ordinal()],
                durations[Kind.MYSQL_WRITE.ordinal()], durations[Kind.OTHER_SOCKET.ordinal()], waits, all);
    }
}
