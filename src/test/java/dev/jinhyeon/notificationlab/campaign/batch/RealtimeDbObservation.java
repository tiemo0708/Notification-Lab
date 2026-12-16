package dev.jinhyeon.notificationlab.campaign.batch;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.mysql.cj.jdbc.JdbcConnection;
import dev.jinhyeon.notificationlab.campaign.batch.DeliveryTiming.Part;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.function.IntSupplier;
import org.springframework.context.ApplicationListener;
import org.springframework.context.event.ContextClosedEvent;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.SingleConnectionDataSource;

/** Testcontainers only. Neither observer borrows the application's connection or executes SQL on it. */
final class RealtimeDbObservation implements DeliveryTiming.ApiIoObserver, ApplicationListener<ContextClosedEvent> {
    private static final int LIMIT = 168;
    private static final int WAIT_CAPACITY = 64;
    private static final List<String> SEQUENCE = List.of("insert", "update", "insert", "insert", "commit");
    private final IntSupplier ordinal;
    private final ThreadLocal<RealtimeJdbcReads.Trace> trace =
            System.getProperty("test.realtime.jfr") == null ? null : new ThreadLocal<>();
    private final ApiDbObservation current;
    private final RealtimeSelectProbe control;
    private final Connection reader;
    private final JdbcTemplate db;
    private final ThreadPoolExecutor executor = new ThreadPoolExecutor(1, 1, 0, TimeUnit.MILLISECONDS,
            new ArrayBlockingQueue<>(LIMIT), Thread.ofPlatform().daemon(true).factory());
    private final List<Map<String, Object>> history = new ArrayList<>();
    private final Map<Long, Long> lastCommit = new HashMap<>();
    private final Map<String, Object> settings;
    private final Map<String, Long> before;
    private volatile int started;
    private long session;

    RealtimeDbObservation(int port, IntSupplier ordinal, DeliveryTiming.ApiObserver delegate) throws Exception {
        this.ordinal = ordinal;
        reader = connect(port);
        try {
            db = new JdbcTemplate(new SingleConnectionDataSource(reader, true));
            db.setQueryTimeout(2);
            settings = db.queryForMap("""
                    SELECT @@version AS version, @@log_bin AS logBin, @@sync_binlog AS syncBinlog,
                      @@innodb_flush_log_at_trx_commit AS flushAtCommit,
                      @@performance_schema_events_waits_history_size AS waitCapacity,
                      @@performance_schema_events_statements_history_size AS statementCapacity
                    """);
            if (db.queryForObject("""
                    SELECT COUNT(*) FROM performance_schema.setup_consumers
                    WHERE NAME IN ('events_statements_current','events_statements_history',
                      'events_waits_current','events_waits_history') AND ENABLED='YES'
                    """, Integer.class) != 4 || db.queryForObject("""
                    SELECT COUNT(*) FROM performance_schema.setup_instruments
                    WHERE NAME IN ('statement/sql/insert','statement/sql/update','statement/sql/commit',
                      'statement/sql/set_option','wait/io/file/sql/binlog','wait/io/file/innodb/innodb_log_file',
                      'wait/io/file/innodb/innodb_data_file')
                      AND ENABLED='YES' AND TIMED='YES'
                    """, Integer.class) != 7
                    || ((Number) settings.get("waitCapacity")).intValue() != WAIT_CAPACITY) {
                throw new IllegalStateException("Incomplete disposable MySQL instrumentation");
            }
            before = rowLocks();
            boolean poll = Boolean.parseBoolean(System.getProperty("test.realtime.pollWaits", "true"));
            current = ApiDbObservation.connect(connect(port), delegate, () -> "MIXED", poll, 0, LIMIT, true);
            control = Boolean.getBoolean("test.realtime.selectProbe") ? new RealtimeSelectProbe(port) : null;
        } catch (Exception failure) {
            reader.close();
            throw failure;
        }
    }

    static Connection connect(int port) throws SQLException {
        return connect(port, System.getenv("SPRING_DATASOURCE_PASSWORD"));
    }

    static Connection connect(int port, String password) throws SQLException {
        return DriverManager.getConnection("jdbc:mysql://127.0.0.1:" + port
                + "/notification_lab?connectTimeout=3000&socketTimeout=3000", "root", password);
    }

    private Map<String, Long> rowLocks() {
        Map<String, Long> values = new LinkedHashMap<>();
        db.query("""
                SELECT LOWER(VARIABLE_NAME), VARIABLE_VALUE FROM performance_schema.global_status
                WHERE VARIABLE_NAME IN ('Innodb_row_lock_waits','Innodb_row_lock_time')
                """, rs -> { values.put(rs.getString(1), rs.getLong(2)); });
        if (values.size() != 2) throw new IllegalStateException("InnoDB row counters unavailable");
        return values;
    }

    @Override public void starting(Part part) {
        if (part == Part.STORE_CALL) {
            int n = ordinal.getAsInt();
            if (n != started + 1 || n > LIMIT) throw new IllegalStateException("Unexpected POST sequence");
            started = n;
            current.campaignProgress(n - 1, LIMIT);
        }
        current.starting(part);
        if (trace != null) {
            if (part == Part.STORE_CALL) trace.set(new RealtimeJdbcReads.Trace(started));
            else trace.get().begin(part);
        }
    }

    // The synthetic POST ordinal is bounded by LIMIT. Never retain SQL or set connection-scoped state.
    private static String marker(int n) { return "/*lab-rt-" + n + "*/ "; }

    @Override public String statementPrefix() { return marker(started); }

    @Override public boolean connectionCallsEnabled() { return trace != null; }

    @Override public void connectionCall(ApiConnectionTiming.Method method, ApiConnectionTiming.Boundary boundary,
                                         long nanos, boolean failed) {
        trace.get().connectionCall(method);
    }

    @Override public void connection(Connection connection) throws SQLException {
        current.connection(connection);
        session = connection.unwrap(JdbcConnection.class).getId();
    }

    @Override public void record(Part part, long nanos, boolean failed) {
        if (trace != null) {
            if (part == Part.STORE_CALL) trace.remove();
            else trace.get().finish(failed);
        }
        current.record(part, nanos, failed);
        // The submission scope encloses Spring's transaction cleanup, including setAutoCommit(true).
        if (part == Part.STORE_CALL && !failed) {
            long heldSession = session;
            int n = started;
            long queued = System.nanoTime();
            executor.execute(() -> capture(n, heldSession, queued));
        }
    }

    record Statement(long thread, long id, long end, String kind, long ps, boolean tagged) {
        boolean includes(long start, long finish) { return start > id && finish >= start && finish <= end; }
    }

    // Multiple requests can still be in the same thread's ring. Require this request's tag
    // on all four writes and an adjacent JDBC commit, which carries no SQL comment.
    static List<Statement> admission(List<Statement> rows, long previous) {
        List<Statement> found = List.of();
        for (int i = 0; i + SEQUENCE.size() <= rows.size(); i++) {
            var candidate = rows.subList(i, i + SEQUENCE.size());
            long end = previous;
            boolean matches = true;
            for (int j = 0; j < candidate.size(); j++) {
                var s = candidate.get(j);
                if (!SEQUENCE.get(j).equals(s.kind()) || s.tagged() != (j < SEQUENCE.size() - 1)
                        || s.thread() != candidate.getFirst().thread()
                        || s.id() <= end || s.end() < s.id() || s.ps() <= 0) {
                    matches = false;
                    break;
                }
                end = s.end();
            }
            if (matches) {
                if (!found.isEmpty()) return List.of();
                found = List.copyOf(candidate);
            }
        }
        return found;
    }

    record AutoCommit(Long disablePs, Long restorePs) { }

    // SET statements do not carry an ordinal. Only the two immediate neighbours of
    // the already matched writes and COMMIT can belong to this request.
    static AutoCommit autoCommit(List<Statement> rows, List<Statement> matched, long previous) {
        if (matched.isEmpty()) return new AutoCommit(null, null);
        var first = matched.getFirst();
        int start = rows.indexOf(first);
        int after = start + matched.size();
        return new AutoCommit(
                transition(rows, start - 1, "auto_off", first.thread(), previous, first.id()),
                transition(rows, after, "auto_on", first.thread(), matched.getLast().end(), Long.MAX_VALUE));
    }

    private static Long transition(List<Statement> rows, int index, String kind, long thread, long lower, long upper) {
        if (index < 0 || index >= rows.size()) return null;
        var s = rows.get(index);
        if (!kind.equals(s.kind()) || s.thread() != thread || s.tagged() || s.id() <= lower
                || s.end() < s.id() || s.end() >= upper || s.ps() <= 0) return null;
        return s.ps();
    }

    private void capture(int n, long connectionId, long queued) {
        long dequeued = System.nanoTime();
        var row = new LinkedHashMap<String, Object>();
        row.put("n", n);
        row.put("queueUs", TimeUnit.NANOSECONDS.toMicros(dequeued - queued));
        row.put("advancedBefore", started > n);
        history.add(row);
        try {
            long queryStart = System.nanoTime();
            var rows = db.query("""
                    SELECT h.THREAD_ID, h.EVENT_ID, h.END_EVENT_ID,
                           CASE WHEN h.ERRORS <> 0 THEN 'error'
                                WHEN h.EVENT_NAME='statement/sql/set_option' AND h.SQL_TEXT='SET autocommit=0' THEN 'auto_off'
                                WHEN h.EVENT_NAME='statement/sql/set_option' AND h.SQL_TEXT='SET autocommit=1' THEN 'auto_on'
                                ELSE SUBSTRING_INDEX(h.EVENT_NAME,'/',-1) END,
                           h.TIMER_WAIT, LOCATE(?, h.SQL_TEXT)=1
                    FROM performance_schema.threads t JOIN performance_schema.events_statements_history h
                      ON h.THREAD_ID=t.THREAD_ID
                    WHERE t.PROCESSLIST_ID=? ORDER BY h.EVENT_ID
                    """, (rs, i) -> new Statement(rs.getLong(1), rs.getLong(2), rs.getLong(3),
                    rs.getString(4), rs.getLong(5), rs.getBoolean(6)), marker(n), connectionId);
            row.put("advanced", started > n);
            row.put("historyQueryUs", TimeUnit.NANOSECONDS.toMicros(System.nanoTime() - queryStart));
            row.put("historyRows", rows.size());
            row.put("taggedRows", rows.stream().filter(Statement::tagged).count());
            if (rows.isEmpty()) {
                row.put("status", "EMPTY");
                return;
            }
            long thread = rows.getFirst().thread();
            long previous = lastCommit.getOrDefault(thread, 0L);
            var statements = admission(rows, previous);
            if (statements.isEmpty()) {
                // Missing rows do not prove that any later transaction has already been sampled.
                row.put("status", "UNMATCHED");
                return;
            }
            row.put("autoCommit", autoCommit(rows, statements, previous));
            lastCommit.put(thread, statements.getLast().end());
            var files = new ArrayList<Map<String, Object>>();
            var retained = db.query("""
                    SELECT EVENT_ID, END_EVENT_ID, EVENT_NAME, OPERATION, TIMER_WAIT
                    FROM performance_schema.events_waits_history WHERE THREAD_ID=? ORDER BY EVENT_ID
                    """, (rs, index) -> {
                long id = rs.getLong(1);
                long end = rs.getLong(2);
                var event = rs.getString(3);
                if (event.startsWith("wait/io/file/")) {
                    for (int i = 0; i < statements.size(); i++) {
                        if (!statements.get(i).includes(id, end)) continue;
                        var file = ApiDbObservation.classifyFileWait(event, rs.getString(4), null);
                        long ps = rs.getLong(5);
                        if (rs.wasNull()) throw new IllegalStateException("Missing file wait timer");
                        files.add(Map.of("statement", i + 1, "kind", file.kind(), "operation", file.operation(), "ps", ps));
                    }
                }
                return id;
            }, thread);
            row.put("status", retained.size() >= WAIT_CAPACITY && retained.getFirst() > statements.getFirst().id()
                    ? "PARTIAL" : "MATCHED");
            row.put("statementPs", statements.stream().map(Statement::ps).toList());
            row.put("files", files);
        } catch (RuntimeException unavailable) {
            row.put("status", "ERROR"); // Do not export JDBC error text.
        }
    }

    @Override public void onApplicationEvent(ContextClosedEvent event) {
        executor.shutdown();
        try (reader) {
            try (current; control) {
                if (!executor.awaitTermination(4, TimeUnit.SECONDS)) {
                    executor.shutdownNow();
                    throw new IllegalStateException("History reader did not drain");
                }
            }
            var after = rowLocks();
            after.replaceAll((key, value) -> value - before.get(key));
            var output = Map.of("settings", settings, "rowLockDelta", after, "sampling", current.snapshot(), "history", history);
            new ObjectMapper().writeValue(Path.of(System.getProperty("test.realtime.report")).toFile(), output);
        } catch (Exception failure) {
            throw new IllegalStateException("Could not finalize disposable MySQL observations", failure);
        }
    }
}
