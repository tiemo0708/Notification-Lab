package dev.jinhyeon.notificationlab.campaign.batch;

import com.mysql.cj.jdbc.JdbcConnection;
import java.io.BufferedOutputStream;
import java.io.DataOutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;

/** Test-only observer. The API thread records the existing timer and reads a driver-local session ID. */
final class CampaignCommitSync {
    static final boolean ENABLED = Boolean.getBoolean("campaign.delivery.commitFileOverlap");
    private static final String MARK = "wait/synch/cond/sql/Item_func_sleep::cond";
    private static final String FILES = "('wait/io/file/innodb/innodb_log_file','wait/io/file/sql/binlog')";
    private static final String HISTORY = "performance_schema.events_waits_history_long";
    private static final long ARCHIVE_NS = TimeUnit.MILLISECONDS.toNanos(1500);
    private static final int MAX_MARKS = 80_000;
    private static final int MAX_SYNCS = 1_000_000;
    private static volatile CampaignCommitSync active;

    private final Path output;
    private final long scheduledNanos;
    private final List<long[]> spans = new ArrayList<>();
    private final CompletableFuture<Void> ready = new CompletableFuture<>();
    private final Thread thread;
    private volatile boolean stop;
    private volatile long openSession;
    private volatile long lastCommitEnd;
    private volatile String error;
    private int marks, syncs, batches;
    private long lastMark, lastCommitFence, fencedEnd;
    private int pendingAtFence = -1;

    private CampaignCommitSync(Path output, long scheduledNanos) {
        this.output = output;
        this.scheduledNanos = scheduledNanos;
        thread = Thread.ofPlatform().daemon(true).name("campaign-commit-file-observer").unstarted(this::run);
    }

    static CampaignCommitSync arm(Path output, long scheduledNanos) throws Exception {
        var trace = new CampaignCommitSync(output, scheduledNanos);
        trace.thread.start();
        try {
            trace.ready.get(12, TimeUnit.SECONDS);
        } catch (Exception e) {
            trace.stop = true;
            LockSupport.unpark(trace.thread);
            throw e;
        }
        active = trace;
        return trace;
    }

    static void entering(Connection connection) throws SQLException {
        var trace = active;
        if (trace == null) return;
        // Connector/J already holds this ID; this call sends no SQL on the measured connection.
        trace.openSession = connection.unwrap(JdbcConnection.class).getId();
        LockSupport.unpark(trace.thread);
    }

    static void completed(long start, long end, boolean failed) {
        var trace = active;
        if (trace == null) return;
        synchronized (trace.spans) {
            if (trace.spans.size() >= 6000 || trace.openSession <= 0) trace.error = "InvalidCommitCapture";
            else trace.spans.add(new long[]{start, end, trace.openSession, failed ? 1 : 0});
        }
        trace.lastCommitEnd = end;
        trace.openSession = 0;
        LockSupport.unpark(trace.thread);
    }

    private java.sql.Connection connect() throws SQLException {
        return DriverManager.getConnection(
                "jdbc:mysql://mysql:3306/performance_schema?sslMode=DISABLED&allowPublicKeyRetrieval=true&connectTimeout=3000&socketTimeout=5000",
                "lab_io_observer", System.getenv("LAB_IO_PASSWORD"));
    }

    private long mark(Connection db, DataOutputStream data) throws Exception {
        try (var query = db.createStatement()) {
            long before = System.nanoTime();
            try (var row = query.executeQuery("SELECT SLEEP(0.001)")) {
                if (!row.next() || row.getInt(1) != 0) throw new IllegalStateException("Clock marker interrupted");
            }
            long after = System.nanoTime();
            try (var row = query.executeQuery("SELECT TIMER_END FROM performance_schema.events_waits_history "
                    + "WHERE THREAD_ID=PS_CURRENT_THREAD_ID() AND EVENT_NAME='" + MARK + "' ORDER BY EVENT_ID DESC LIMIT 1")) {
                if (!row.next()) throw new IllegalStateException("Missing clock marker");
                long timer = row.getLong(1);
                if (timer <= lastMark || ++marks > MAX_MARKS) throw new IllegalStateException("Clock marker sequence");
                data.writeByte('A');
                data.writeLong(before);
                data.writeLong(after);
                data.writeLong(timer);
                lastMark = timer;
                long end = lastCommitEnd;
                if (end > fencedEnd && end <= before) {
                    fencedEnd = end;
                    lastCommitFence = timer;
                }
                return timer;
            }
        }
    }

    private void archive(Connection db, DataOutputStream data, long lower, long upper) throws Exception {
        String sql = "SELECT w.EVENT_NAME,w.TIMER_START,w.TIMER_END,"
                + "CASE WHEN t.TYPE='BACKGROUND' THEN 0 ELSE COALESCE(t.PROCESSLIST_ID,-1) END "
                + "FROM " + HISTORY + " w LEFT JOIN performance_schema.threads t ON t.THREAD_ID=w.THREAD_ID "
                + "WHERE w.OPERATION='sync' AND w.EVENT_NAME IN " + FILES + " AND w.TIMER_END>? AND w.TIMER_END<=?";
        try (var query = db.prepareStatement(sql)) {
            query.setLong(1, lower);
            query.setLong(2, upper);
            try (var rows = query.executeQuery()) {
                while (rows.next()) {
                    long start = rows.getLong(2), end = rows.getLong(3);
                    if (++syncs > MAX_SYNCS || start <= 0 || end < start) throw new IllegalStateException("File event bound");
                    data.writeByte(rows.getString(1).endsWith("/binlog") ? 'B' : 'R');
                    data.writeLong(start);
                    data.writeLong(end);
                    data.writeLong(rows.getLong(4));
                }
            }
        }
        // A shared ring overwrites old completed events. Reject a batch unless both fences still exist after the scan.
        try (var q = db.prepareStatement("SELECT COUNT(DISTINCT TIMER_END) FROM " + HISTORY
                + " WHERE THREAD_ID=PS_CURRENT_THREAD_ID() AND EVENT_NAME=? AND TIMER_END IN (?,?)")) {
            q.setString(1, MARK);
            q.setLong(2, lower);
            q.setLong(3, upper);
            try (var row = q.executeQuery()) {
                row.next();
                if (row.getInt(1) != 2) throw new IllegalStateException("HistoryFenceLost");
            }
        }
        data.writeByte('W');
        data.writeLong(lower);
        data.writeLong(upper);
        data.writeLong(++batches);
    }

    private int pending(Connection db) throws SQLException {
        try (var q = db.prepareStatement("SELECT COUNT(*) FROM performance_schema.events_waits_current "
                + "WHERE END_EVENT_ID IS NULL AND OPERATION='sync' AND EVENT_NAME IN " + FILES + " AND TIMER_START<=?")) {
            q.setLong(1, lastCommitFence);
            try (var row = q.executeQuery()) { row.next(); return row.getInt(1); }
        }
    }

    private void sample(Connection db, DataOutputStream data) throws Exception {
        long archived = mark(db, data);
        long previous = archived;
        long next = System.nanoTime() + ARCHIVE_NS;
        ready.complete(null);
        while (!stop) {
            LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(openSession == 0 ? 80 : 5));
            long current = mark(db, data);
            if (System.nanoTime() >= next && previous > archived) {
                archive(db, data, archived, previous);
                archived = previous;
                next = System.nanoTime() + ARCHIVE_NS;
            }
            previous = current;
        }
        mark(db, data);
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
        while ((pendingAtFence = pending(db)) > 0 && System.nanoTime() < deadline) Thread.sleep(20);
        long end = mark(db, data);
        Thread.sleep(20);
        archive(db, data, archived, end);
    }

    private void run() {
        Path scratch = null;
        try {
            scratch = Files.createTempFile(Path.of("/dev/shm"), "commit-sync-", ".bin");
            try (var db = connect(); var data = new DataOutputStream(new BufferedOutputStream(Files.newOutputStream(scratch)))) {
                sample(db, data);
            }
            Files.createDirectories(output);
            Files.copy(scratch, output.resolve("commit-file-overlap.bin"));
        } catch (Exception failure) {
            error = failure instanceof IllegalStateException ? failure.getMessage() : failure.getClass().getSimpleName();
            ready.completeExceptionally(new IllegalStateException(error));
        } finally {
            if (scratch != null) {
                try { Files.deleteIfExists(scratch); } catch (Exception ignored) { /* private container tmpfs */ }
            }
        }
    }

    Map<String, Object> finish() throws InterruptedException {
        active = null;
        stop = true;
        LockSupport.unpark(thread);
        thread.join(20_000);
        var result = new LinkedHashMap<String, Object>();
        if (error != null) result.put("error", error);
        result.put("stopped", !thread.isAlive());
        result.put("scheduledNanos", scheduledNanos);
        result.put("marks", marks);
        result.put("syncs", syncs);
        result.put("retainedBatches", batches);
        result.put("pendingAtLastCommitFence", pendingAtFence);
        synchronized (spans) { result.put("commitSpans", List.copyOf(spans)); }
        return result;
    }
}
