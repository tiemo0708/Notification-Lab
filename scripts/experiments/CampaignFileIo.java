package dev.jinhyeon.notificationlab.campaign.batch;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import jdk.jfr.Recording;
import jdk.jfr.consumer.RecordingFile;

/** Test-only observer for the two file stores on the same Linux VM. */
final class CampaignFileIo implements AutoCloseable {
    static final boolean ENABLED = Boolean.getBoolean("campaign.delivery.fileIo");
    private static final int TARGETS = 100_000;
    private static final int STEP = 2_000;
    private static final int CAPACITY = 65_536;
    private static final long JFR_LIMIT = 48L << 20;
    private static final String FILES = """
            ('wait/io/file/innodb/innodb_log_file','wait/io/file/innodb/innodb_data_file','wait/io/file/sql/binlog')
            """.strip();
    private static final String HISTORY = "performance_schema.events_waits_history_long";
    private static volatile CampaignFileIo active;
    private record Mark(int accepted, Instant cutoff) { }
    private final ArrayBlockingQueue<Mark> queue = new ArrayBlockingQueue<>(TARGETS / STEP + 1);
    private final List<Map<String, Object>> samples = new ArrayList<>();
    private final List<Instant> edges = new ArrayList<>();
    private final Map<String, Path> roles;
    private final Connection db;
    private final Recording recording = new Recording();
    private final FutureTask<Void> capture;
    private final Thread thread;

    static CampaignFileIo open(Map<String, Path> groups) throws Exception {
        if (!ENABLED) return null;
        return start(Map.of("mock", groups.get("mock"), "mysql", groups.get("mysql")), "mysql");
    }

    static CampaignFileIo openDirect(Map<String, Path> groups) throws Exception {
        return ENABLED ? start(groups, "127.0.0.1") : null;
    }

    private static CampaignFileIo start(Map<String, Path> groups, String host) throws Exception {
        if (active != null) throw new IllegalStateException("Observer already started");
        Connection db = groups.containsKey("mysql") ? connect(host) : null;
        try {
            var observer = new CampaignFileIo(groups, db);
            active = observer;
            return observer;
        } catch (Exception error) {
            if (db != null) db.close();
            throw error;
        }
    }

    static Connection connect(String host) throws SQLException {
        var password = System.getenv("LAB_IO_PASSWORD");
        if (password == null) throw new IllegalStateException("Missing file observer password");
        return DriverManager.getConnection("jdbc:mysql://" + host
                + ":3306/?sslMode=DISABLED&allowPublicKeyRetrieval=true&connectTimeout=4000&socketTimeout=8000",
                "lab_io_observer", password);
    }

    void dumpRunningRecording(Path destination) throws java.io.IOException {
        recording.dump(destination);
    }

    private CampaignFileIo(Map<String, Path> groups, Connection db) throws Exception {
        this.db = db;
        roles = Map.copyOf(groups);
        if (db != null) try (var s = db.createStatement(); var r = s.executeQuery(
                "SELECT @@performance_schema_events_waits_history_long_size")) {
            if (!r.next() || r.getInt(1) != CAPACITY) throw new SQLException("Unexpected file wait buffer size");
        }
        recording.enable("jdk.FileForce").withThreshold(Duration.ZERO).withoutStackTrace();
        recording.enable("jdk.DataLoss");
        recording.setMaxSize(JFR_LIMIT);
        recording.start();
        capture = new FutureTask<>(() -> { collect(); return null; });
        thread = Thread.ofPlatform().daemon(true).name("campaign-file-io").start(capture);
    }

    static void boundary(int accepted, Instant cutoff) {
        if (accepted % STEP != 0) return;
        var observer = active;
        if (observer != null && !observer.queue.offer(new Mark(accepted, cutoff))) {
            throw new IllegalStateException("File I/O boundary queue exhausted");
        }
    }

    private static Map<String, Long> pressure(Path file) throws Exception {
        var pressure = new LinkedHashMap<String, Long>();
        for (String line : Files.readAllLines(file)) {
            var fields = line.split("\\s+");
            for (String field : fields) {
                if (field.startsWith("total=")) pressure.put(fields[0], Long.parseLong(field.substring(6)));
            }
        }
        if (pressure.size() != 2) throw new IllegalStateException("Missing Linux pressure counters");
        return pressure;
    }

    private static Map<String, Object> linux(Path group) throws Exception {
        var cpu = new TreeMap<String, Long>();
        for (String line : Files.readAllLines(group.resolve("cpu.stat"))) {
            var fields = line.split("\\s+");
            cpu.put(fields[0], Long.parseLong(fields[1]));
        }
        var devices = new TreeMap<String, Map<String, Long>>();
        for (String line : Files.readAllLines(group.resolve("io.stat"))) {
            var fields = line.strip().split("\\s+");
            if (fields.length < 2) continue;
            var counters = new TreeMap<String, Long>();
            for (int i = 1; i < fields.length; i++) {
                var pair = fields[i].split("=", 2);
                counters.put(pair[0], Long.parseLong(pair[1]));
            }
            devices.put(fields[0], counters);
        }
        return Map.of("stallUs", pressure(group.resolve("io.pressure")), "devices", devices,
                "cpuStallUs", pressure(group.resolve("cpu.pressure")), "cpuStat", cpu);
    }

    private Map<String, Long> fileCounts() throws SQLException {
        var counts = new TreeMap<String, Long>();
        try (var q = db.createStatement(); var rows = q.executeQuery(
                "SELECT EVENT_NAME,COUNT_STAR FROM performance_schema.file_summary_by_event_name WHERE EVENT_NAME IN " + FILES)) {
            while (rows.next()) counts.put(rows.getString(1), rows.getLong(2));
        }
        if (counts.size() != 3) throw new SQLException("Missing reference file counters");
        return counts;
    }

    private long latest() throws SQLException {
        try (var q = db.createStatement(); var r = q.executeQuery(
                "SELECT MAX(TIMER_END) FROM " + HISTORY + " WHERE EVENT_NAME IN " + FILES)) {
            if (!r.next() || r.getLong(1) <= 0) throw new SQLException("No timed file events");
            return r.getLong(1);
        }
    }

    private Map<String, Object> between(long previous, long current) throws SQLException {
        String query = """
                SELECT EVENT_NAME, SUM(TIMER_END=?), SUM(TIMER_END>?),
                       SUM(TIMER_END>? AND OPERATION='sync'),
                       SUM(IF(TIMER_END>? AND OPERATION='sync',TIMER_WAIT,0))
                FROM %s WHERE TIMER_END BETWEEN ? AND ? AND EVENT_NAME IN %s GROUP BY EVENT_NAME
                """.formatted(HISTORY, FILES);
        var counts = new TreeMap<String, Object>();
        int retained = 0;
        try (var q = db.prepareStatement(query)) {
            for (int i = 1; i <= 5; i++) q.setLong(i, previous);
            q.setLong(6, current);
            try (var r = q.executeQuery()) {
                while (r.next()) {
                    retained += r.getInt(2);
                    counts.put(r.getString(1), Map.of("events", r.getLong(3), "syncs", r.getLong(4),
                            "syncPicoseconds", r.getLong(5)));
                }
            }
        }
        if (retained == 0) throw new SQLException("File wait history no longer contains the preceding cursor");
        return Map.of("previousCursorRows", retained, "files", counts);
    }

    private void collect() throws Exception {
        long previous = 0;
        for (int expected = 0; expected <= TARGETS; expected += STEP) {
            Mark mark = queue.take();
            if (mark.accepted != expected) throw new IllegalStateException("Missing acceptance boundary " + expected);
            var row = new LinkedHashMap<String, Object>();
            row.put("accepted", expected);
            row.put("cutoffUtc", mark.cutoff.toString());
            row.put("fromUtc", Instant.now().toString());
            if (expected % 10_000 == 0) {
                edges.add(mark.cutoff);
                for (var role : roles.entrySet()) row.put(role.getKey(), linux(role.getValue()));
            }
            row.put("linuxReadToUtc", Instant.now().toString());
            if (db != null) {
                row.put("beforeFileCounts", fileCounts());
                long current = latest();
                row.put("cursor", current);
                row.put("afterFileCounts", fileCounts());
                row.put("toUtc", Instant.now().toString());
                if (previous > 0) row.put("history", between(previous, current));
                previous = current;
            }
            row.put("finishedUtc", Instant.now().toString());
            samples.add(row);
        }
    }

    private static final class Forces {
        long count, nanos, max;
        void add(long duration) { count++; nanos += duration; max = Math.max(max, duration); }
        Map<String, Long> summary() { return Map.of("count", count, "totalNs", nanos, "maxNs", max); }
    }

    private Map<String, Object> forces(Path destination) throws Exception {
        recording.stop();
        recording.dump(destination);
        var groups = new ArrayList<Forces>();
        for (int i = 0; i < edges.size() - 1; i++) groups.add(new Forces());
        var paths = new TreeSet<String>();
        long lost = 0;
        try (var file = new RecordingFile(destination)) {
            while (file.hasMoreEvents()) {
                var e = file.readEvent();
                String type = e.getEventType().getName();
                if (type.equals("jdk.DataLoss")) lost += e.getLong("amount");
                if (!type.equals("jdk.FileForce")) continue;
                String path = e.getString("path");
                if (path == null || !path.endsWith(".mv.db")) continue;
                Instant end = e.getEndTime();
                if (!end.isAfter(edges.getFirst()) || end.isAfter(edges.getLast())) continue;
                paths.add(path);
                int i = 0;
                while (end.isAfter(edges.get(i + 1))) i++;
                groups.get(i).add(e.getDuration().toNanos());
            }
        }
        return Map.of("beginUtc", recording.getStartTime().toString(), "endUtc", recording.getStopTime().toString(),
                "bytes", Files.size(destination), "limitBytes", JFR_LIMIT, "lostBytes", lost,
                "ledgerFiles", paths.size(), "windows", groups.stream().map(Forces::summary).toList());
    }

    void finish(Path directory) throws Exception {
        var evidence = new LinkedHashMap<String, Object>();
        if (db != null) evidence.put("historyCapacity", CAPACITY);
        try {
            capture.get(25, TimeUnit.SECONDS);
            evidence.put("samples", samples);
            var file = Files.createTempFile(Path.of("/dev/shm"), "campaign-forces-", ".jfr");
            try {
                evidence.put("fileForces", forces(file));
            } finally {
                Files.deleteIfExists(file);
            }
        } catch (Exception failure) {
            // Keep final delivery reconciliation available if the diagnostic itself fails.
            capture.cancel(true);
            thread.join(9000);
            var cause = failure.getCause() == null ? failure : failure.getCause();
            evidence.put("measurementError", cause.getClass().getSimpleName() + ": " + cause.getMessage());
            if (!thread.isAlive()) evidence.put("samples", samples);
        }
        new ObjectMapper().writeValue(directory.resolve("file-io.json").toFile(), evidence);
    }

    @Override public void close() throws Exception {
        active = null;
        capture.cancel(true);
        recording.close();
        if (db != null) db.close();
        thread.join(2000);
    }
}
