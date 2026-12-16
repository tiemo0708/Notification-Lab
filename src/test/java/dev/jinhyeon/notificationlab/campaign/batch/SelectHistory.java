package dev.jinhyeon.notificationlab.campaign.batch;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.mysql.cj.jdbc.JdbcConnection;
import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.lang.management.ThreadMXBean;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

/** Disposable MySQL only. Read another connection's 16-row ring in batches of eight. */
public final class SelectHistory implements AutoCloseable {
    static final int BATCH = 8;
    static final String SQL = """
            SELECT t.THREAD_ID, h.EVENT_ID, h.SQL_TEXT, h.TIMER_WAIT
            FROM performance_schema.threads t
            JOIN performance_schema.events_statements_history h ON h.THREAD_ID = t.THREAD_ID
            WHERE t.PROCESSLIST_ID = ? AND h.EVENT_NAME = 'statement/sql/select'
              AND h.END_EVENT_ID IS NOT NULL AND h.SQL_TEXT LIKE 'SELECT 1 /*nl-%'
            ORDER BY h.EVENT_ID
            """;
    private final ThreadPoolExecutor reader = new ThreadPoolExecutor(1, 1, 0L, TimeUnit.MILLISECONDS,
            new ArrayBlockingQueue<>(2), Thread.ofPlatform().daemon(true).factory());
    private final Connection observer;
    private final Connection target;
    private final Snapshot before;
    private long rowsReturned;
    private final long session;
    private final long thread;
    private final String role;
    private final Path output;
    private final List<Long> serverPs = new ArrayList<>();
    private final List<Poll> polls = new ArrayList<>();
    private final ReaderCpu readerCpu = new ReaderCpu();
    private int completed;
    private long previousEvent;
    private volatile boolean invalid;

    // queryNs ends after reading the rows. workNs and cpuNs also include matching and JDBC cleanup.
    public record Poll(int through, long queuedNs, long queryNs, long workNs, long cpuNs, long cumulativeCpuNs) { }

    // Sample only on the observer's platform thread. No enabling CPU accounting or changing JVM settings.
    static final class ReaderCpu {
        private static final ThreadMXBean CPU = ManagementFactory.getThreadMXBean();
        private Thread owner;
        private long initial;
        private long last;

        long read() {
            return sample(CPU.getCurrentThreadCpuTime());
        }

        long sample(long now) {
            if (now < last) throw new IllegalStateException("Unavailable or decreasing reader CPU counter");
            if (owner == null) {
                owner = Thread.currentThread();
                initial = now;
            } else if (owner != Thread.currentThread()) {
                throw new IllegalStateException("History reader changed threads");
            }
            last = now;
            return now - initial;
        }
    }

    // These counters belong to the history reader, not to the SELECT 1 statements it observes.
    public record Totals(long selects, long timerPs, long examined, long sent, long errors) {
        public Totals {
            if (selects < 0 || timerPs < 0 || examined < 0 || sent < 0 || errors < 0) {
                throw new IllegalStateException("Invalid or reset history reader counters");
            }
        }

        Totals minus(Totals before) {
            return new Totals(selects - before.selects, timerPs - before.timerPs,
                    examined - before.examined, sent - before.sent, errors - before.errors);
        }
    }

    // Never serialize the session or thread ID.
    record Snapshot(long thread, Totals totals) {
        void verify(Snapshot after, int polls, long rows) {
            if (thread != after.thread) throw new IllegalStateException("History reader thread changed");
            Totals delta = after.totals.minus(totals);
            if (delta.selects != polls || delta.sent != rows || delta.errors != 0
                    || (polls > 0 && delta.timerPs == 0)) {
                throw new IllegalStateException("History reader totals do not match completed queries");
            }
        }
    }

    private Snapshot snapshot() throws SQLException {
        // The target is idle before the first probe and after the queue drains. Reading from
        // that connection keeps both snapshots out of the reader's own statement totals.
        try (var statement = target.prepareStatement("""
                SELECT t.THREAD_ID, s.COUNT_STAR, s.SUM_TIMER_WAIT,
                       s.SUM_ROWS_EXAMINED, s.SUM_ROWS_SENT, s.SUM_ERRORS
                FROM performance_schema.threads t
                JOIN performance_schema.events_statements_summary_by_thread_by_event_name s
                  ON s.THREAD_ID = t.THREAD_ID
                JOIN performance_schema.setup_instruments i ON i.NAME = s.EVENT_NAME
                WHERE t.PROCESSLIST_ID = ? AND t.PROCESSLIST_ID <> CONNECTION_ID()
                  AND t.INSTRUMENTED = 'YES' AND s.EVENT_NAME = 'statement/sql/select'
                  AND i.ENABLED = 'YES' AND i.TIMED = 'YES'
                """)) {
            statement.setLong(1, observer.unwrap(JdbcConnection.class).getId());
            try (var row = statement.executeQuery()) {
                if (!row.next()) throw new IllegalStateException("Missing history reader counters");
                var snapshot = new Snapshot(row.getLong(1), new Totals(row.getLong(2), row.getLong(3),
                        row.getLong(4), row.getLong(5), row.getLong(6)));
                if (row.next()) throw new IllegalStateException("Ambiguous history reader counters");
                return snapshot;
            }
        }
    }

    public record Report(String role, List<Long> serverPs, List<Poll> polls,
                         Totals readerBefore, Totals readerAfter, long rowsReturned) { }
    record Row(long thread, long event, String sql, Long duration) { }

    SelectHistory(Connection target, int port, String password, String role, Path output) throws SQLException {
        this.target = target;
        this.role = role;
        this.output = output;
        session = target.unwrap(JdbcConnection.class).getId();
        observer = RealtimeDbObservation.connect(port, password);
        try (var statement = observer.prepareStatement("""
                SELECT THREAD_ID FROM performance_schema.threads
                WHERE PROCESSLIST_ID = ? AND PROCESSLIST_ID <> CONNECTION_ID()
                AND INSTRUMENTED = 'YES' AND HISTORY = 'YES'
                """)) {
            statement.setLong(1, session);
            try (var result = statement.executeQuery()) {
                if (!result.next()) throw new IllegalStateException("Probe thread unavailable");
                thread = result.getLong(1);
                if (result.next()) throw new IllegalStateException("Ambiguous probe thread");
            }
            before = snapshot();
        } catch (SQLException | RuntimeException error) {
            observer.close();
            throw error;
        }
    }

    static String tagged(String role, int ordinal) {
        return "SELECT 1 /*nl-" + role + "-" + ordinal + "*/";
    }

    String query(int ordinal) { return tagged(role, ordinal); }

    void completed(int ordinal) {
        if (ordinal != completed + 1 || ordinal > 24_000) throw new IllegalStateException("Probe ordinal gap");
        completed = ordinal;
        if (ordinal % BATCH == 0) submit(ordinal);
    }

    private void submit(int through) {
        long queued = System.nanoTime();
        reader.execute(() -> {
            if (invalid) return;
            long started = System.nanoTime();
            try {
                long cpuBefore = readerCpu.read();
                long queryNs;
                try (var statement = observer.prepareStatement(SQL)) {
                    statement.setLong(1, session);
                    var rows = new ArrayList<Row>();
                    try (var result = statement.executeQuery()) {
                        while (result.next()) {
                            rows.add(new Row(result.getLong(1), result.getLong(2), result.getString(3),
                                    result.getObject(4, Long.class)));
                        }
                    }
                    queryNs = System.nanoTime() - started;
                    rowsReturned += rows.size();
                    while (serverPs.size() < through) {
                        var row = find(rows, thread, query(serverPs.size() + 1), previousEvent);
                        serverPs.add(row == null ? null : row.duration());
                        if (row != null) previousEvent = row.event();
                    }
                }
                long cpuAfter = readerCpu.read();
                polls.add(new Poll(through, started - queued, queryNs, System.nanoTime() - started,
                        cpuAfter - cpuBefore, cpuAfter));
            } catch (SQLException | RuntimeException error) {
                invalid = true; // Never export server error text or raw SQL.
            }
        });
    }

    static Row find(List<Row> rows, long thread, String sql, long previous) {
        Row match = null;
        for (var row : rows) {
            if (!sql.equals(row.sql())) continue;
            if (match != null || row.thread() != thread || row.event() <= previous
                    || row.duration() == null || row.duration() <= 0) {
                throw new IllegalStateException("Invalid or ambiguous probe statement");
            }
            match = row;
        }
        return match; // A missing event must never borrow the next query's duration.
    }

    @Override public void close() throws Exception {
        Snapshot after;
        try (observer) {
            try {
                if (completed % BATCH != 0) submit(completed);
                reader.shutdown();
                if (!reader.awaitTermination(4, TimeUnit.SECONDS) || invalid || serverPs.size() != completed) {
                    throw new IllegalStateException("Incomplete MySQL probe history");
                }
            } finally {
                reader.shutdownNow();
            }
            after = snapshot();
            before.verify(after, polls.size(), rowsReturned);
        }
        new ObjectMapper().writeValue(output.toFile(),
                new Report(role, serverPs, polls, before.totals(), after.totals(), rowsReturned));
    }

    public static Report read(Path path, String role) throws IOException {
        var report = new ObjectMapper().readValue(path.toFile(), Report.class);
        if (!role.equals(report.role()) || report.serverPs().isEmpty() || report.serverPs().size() > 24_000
                || report.polls().getLast().through() != report.serverPs().size()) {
            throw new IllegalStateException("History does not belong to the requested probe");
        }
        return report;
    }
}
