package dev.jinhyeon.notificationlab.campaign.batch;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.sql.Connection;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import jdk.jfr.consumer.RecordingFile;

/** Wall-time samples continue when no HTTP request completes. Raw evidence is exported only at the end. */
final class DirectTimeoutIo implements AutoCloseable {
    private static final int SAMPLE_MS = 200;
    private static final int RING = 128;
    private static final int LOOKBACK_MS = 4000;
    private static final int FOLLOW_MS = 1400;
    private static final String MARK = "wait/synch/cond/sql/Item_func_sleep::cond";
    private record Disk(String beforeUtc, String afterUtc, Map<String, List<Long>> devices) { }
    private record Anchor(String beforeUtc, String afterUtc, long timerEndPs) { }
    private final ArrayDeque<Disk> disks = new ArrayDeque<>();
    private final ArrayDeque<Anchor> anchors = new ArrayDeque<>();
    private final Map<String, String> errors = new ConcurrentHashMap<>();
    private final Map<String, List<String>> roleDevices = new TreeMap<>();
    private final TreeSet<String> devices = new TreeSet<>();
    private final Connection db;
    private final java.util.concurrent.ScheduledExecutorService executor = Executors.newScheduledThreadPool(
            2, Thread.ofPlatform().daemon(true).name("direct-timeout-io-", 0).factory());

    DirectTimeoutIo(Map<String, Path> roles) throws Exception {
        for (var role : roles.entrySet()) {
            var ids = new TreeSet<String>();
            for (String line : Files.readAllLines(role.getValue().resolve("io.stat"))) {
                var f = line.strip().split("\\s+");
                for (String v : f) {
                    if (v.startsWith("wbytes=") && Long.parseLong(v.substring(7)) > 0) ids.add(f[0]);
                }
            }
            if (ids.isEmpty()) throw new IllegalStateException("No warm writes for " + role.getKey());
            devices.addAll(ids);
            roleDevices.put(role.getKey(), List.copyOf(ids));
        }
        db = CampaignFileIo.connect("127.0.0.1");
        try {
            disk();
            anchor();
            executor.scheduleWithFixedDelay(() -> sample("disk", this::disk), SAMPLE_MS, SAMPLE_MS, TimeUnit.MILLISECONDS);
            executor.scheduleWithFixedDelay(() -> sample("mysql", this::anchor), SAMPLE_MS, SAMPLE_MS, TimeUnit.MILLISECONDS);
        } catch (Exception failure) {
            close();
            throw failure;
        }
    }

    private interface Probe { void run() throws Exception; }
    private void sample(String source, Probe probe) {
        try { probe.run(); }
        catch (Exception error) { errors.put(source, error.getClass().getSimpleName()); }
    }
    private static <T> void add(ArrayDeque<T> ring, T item) {
        synchronized (ring) {
            if (ring.size() == RING) ring.removeFirst();
            ring.addLast(item);
        }
    }
    private static <T> List<T> snapshot(ArrayDeque<T> ring) {
        synchronized (ring) { return List.copyOf(ring); }
    }

    private void disk() throws Exception {
        var values = new TreeMap<String, List<Long>>();
        String begin = Instant.now().toString();
        for (String line : Files.readAllLines(Path.of("/proc/diskstats"))) {
            var f = line.strip().split("\\s+");
            String id = f[0] + ":" + f[1];
            if (!devices.contains(id)) continue;
            var counters = new ArrayList<Long>();
            // Linux diskstats fields 5, 8, 9, 10, 11 and the optional flush fields 16 and 17.
            for (int i : new int[]{7, 10, 11, 12, 13, 18, 19}) {
                counters.add(i < f.length ? Long.parseLong(f[i]) : null);
            }
            values.put(id, counters);
        }
        if (!values.keySet().equals(devices)) throw new IllegalStateException("Missing block device");
        add(disks, new Disk(begin, Instant.now().toString(), values));
    }

    private void anchor() throws Exception {
        try (var q = db.createStatement()) {
            String before = Instant.now().toString();
            try (var r = q.executeQuery("SELECT SLEEP(0.002)")) {
                if (!r.next() || r.getInt(1) != 0) throw new IllegalStateException("Interrupted clock marker");
            }
            String after = Instant.now().toString();
            try (var r = q.executeQuery("SELECT TIMER_END FROM performance_schema.events_waits_history "
                    + "WHERE THREAD_ID=PS_CURRENT_THREAD_ID() AND EVENT_NAME='" + MARK + "' ORDER BY EVENT_ID DESC LIMIT 1")) {
                if (!r.next()) throw new IllegalStateException("Missing MySQL wait clock marker");
                long end = r.getLong(1);
                synchronized (anchors) {
                    if (end <= 0 || (!anchors.isEmpty() && end <= anchors.getLast().timerEndPs)) {
                        throw new IllegalStateException("Stale MySQL wait clock marker");
                    }
                    add(anchors, new Anchor(before, after, end));
                }
            }
        }
    }

    private int retained(long first, long last) throws Exception {
        try (var q = db.prepareStatement("SELECT COUNT(DISTINCT TIMER_END) FROM performance_schema.events_waits_history_long "
                + "WHERE THREAD_ID=PS_CURRENT_THREAD_ID() AND EVENT_NAME=? AND TIMER_END IN (?,?)")) {
            q.setString(1, MARK);
            q.setLong(2, first);
            q.setLong(3, last);
            try (var r = q.executeQuery()) { r.next(); return r.getInt(1); }
        }
    }

    private void mysql(Map<String, Object> out, Instant from) throws Exception {
        var marks = snapshot(anchors);
        int i = 0;
        while (i + 1 < marks.size() && !Instant.parse(marks.get(i + 1).afterUtc).isAfter(from)) i++;
        marks = marks.subList(i, marks.size());
        out.put("mysqlClock", marks);
        if (marks.size() < 2) throw new IllegalStateException("Insufficient MySQL clock markers");
        long first = marks.getFirst().timerEndPs, last = marks.getLast().timerEndPs;
        out.put("mysqlRetainedBefore", retained(first, last));
        var syncs = new TreeMap<String, List<long[]>>();
        syncs.put("innodb_log_file", new ArrayList<>());
        syncs.put("binlog", new ArrayList<>());
        try (var q = db.prepareStatement("""
                SELECT EVENT_NAME,TIMER_START,TIMER_END,TIMER_WAIT FROM performance_schema.events_waits_history_long
                WHERE EVENT_NAME IN ('wait/io/file/innodb/innodb_log_file','wait/io/file/sql/binlog')
                  AND OPERATION='sync' AND TIMER_END>? AND TIMER_END<=? ORDER BY TIMER_END
                """)) {
            q.setLong(1, first);
            q.setLong(2, last);
            try (var r = q.executeQuery()) {
                while (r.next()) {
                    String name = r.getString(1);
                    syncs.get(name.substring(name.lastIndexOf('/') + 1)).add(new long[]{r.getLong(2), r.getLong(3), r.getLong(4)});
                }
            }
        }
        out.put("mysqlSyncs", syncs);
        out.put("mysqlRetainedAfter", retained(first, last));
    }

    private static void h2(Map<String, Object> out, CampaignFileIo observer, Path ledger,
                           Instant from, Instant until) throws Exception {
        var dump = Files.createTempFile(Path.of("/dev/shm"), "timeout-forces-", ".jfr");
        try {
            observer.dumpRunningRecording(dump);
            var events = new ArrayList<List<Object>>();
            long lost = 0;
            try (var file = new RecordingFile(dump)) {
                while (file.hasMoreEvents()) {
                    var e = file.readEvent();
                    var type = e.getEventType().getName();
                    if (type.equals("jdk.DataLoss")) lost += e.getLong("amount");
                    if (!type.equals("jdk.FileForce") || !ledger.toString().equals(e.getString("path"))) continue;
                    if (e.getEndTime().isBefore(from) || e.getStartTime().isAfter(until)) continue;
                    events.add(List.of(e.getStartTime().toString(), e.getEndTime().toString(), e.getThread().getJavaThreadId()));
                }
            }
            out.put("h2FileForces", events);
            out.put("jfrLostBytes", lost);
            out.put("jfrBytes", Files.size(dump));
        } finally { Files.deleteIfExists(dump); }
    }

    void save(Path directory, Instant measuredStart, Instant cutoff, String reason, DirectHttpWindow http,
              CampaignFileIo observer, Path ledger, ObjectMapper mapper) throws Exception {
        Instant from = cutoff.minusMillis(LOOKBACK_MS);
        if (from.isBefore(measuredStart)) from = measuredStart;
        // A sync that was in flight at timeout becomes visible in JFR/MySQL when it ends.
        long follow = Math.min(FOLLOW_MS, Duration.between(Instant.now(), cutoff.plusMillis(FOLLOW_MS)).toMillis());
        if (follow > 0) Thread.sleep(follow);
        executor.shutdown();
        boolean stopped = executor.awaitTermination(9, TimeUnit.SECONDS);
        Instant until = Instant.now();
        var out = new LinkedHashMap<String, Object>();
        out.put("reason", reason);
        out.put("measuredStartUtc", measuredStart.toString());
        out.put("windowStartUtc", from.toString());
        out.put("cutoffUtc", cutoff.toString());
        out.put("observedUntilUtc", until.toString());
        out.put("samplePeriodMs", SAMPLE_MS);
        out.put("roleDevices", roleDevices);
        out.put("diskFields", List.of("writes", "writeMs", "inFlight", "busyMs", "weightedIoMs", "flushes", "flushMs"));
        var rows = snapshot(disks);
        int first = 0;
        while (first + 1 < rows.size() && !Instant.parse(rows.get(first + 1).afterUtc).isAfter(from)) first++;
        out.put("disk", rows.subList(first, rows.size()));
        sample("httpMarker", () -> out.put("request", http.describe(DirectHttpWindow.failureAt(cutoff, mapper))));
        Instant left = from;
        sample("h2", () -> h2(out, observer, ledger, left, until));
        if (stopped) sample("mysqlArchive", () -> mysql(out, left));
        else errors.put("mysqlArchive", "SamplerStillRunning");
        out.put("sourceErrors", Map.copyOf(errors));
        var tmp = Files.createTempFile(directory, "direct-io-tail-", ".tmp");
        try {
            mapper.writeValue(tmp.toFile(), out);
            Files.move(tmp, directory.resolve("direct-io-tail.json"), StandardCopyOption.ATOMIC_MOVE);
        } finally { Files.deleteIfExists(tmp); }
    }

    void saveOnCompletion(Path directory, Instant start, Instant cutoff, DirectHttpWindow http,
                          CampaignFileIo observer, Path ledger, ObjectMapper mapper, Map<String, Object> report) {
        try {
            save(directory, start, cutoff, "completed", http, observer, ledger, mapper);
        } catch (Exception error) {
            // A failed optional export must not skip the HTTP/H2 and worker reconciliations.
            report.put("timeoutIoError", error.getClass().getSimpleName());
        }
    }

    @Override public void close() throws Exception {
        executor.shutdownNow();
        db.close();
        executor.awaitTermination(2, TimeUnit.SECONDS);
    }
}
