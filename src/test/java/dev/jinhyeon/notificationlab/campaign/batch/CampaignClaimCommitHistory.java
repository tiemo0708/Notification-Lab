package dev.jinhyeon.notificationlab.campaign.batch;

import com.mysql.cj.jdbc.JdbcConnection;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.EnumMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicInteger;

/** Bounded, opt-in observation of completed admitted claims on a disposable MySQL 8.4 instance. */
final class CampaignClaimCommitHistory implements AutoCloseable {
    private static final int EVERY = 50;
    private static final int LIMIT = 200;
    private static final int WAIT_CAPACITY = 64;
    private static final int STAGE_CAPACITY = 32;
    private static final String STATEMENTS = """
            SELECT h.THREAD_ID, h.EVENT_ID, h.END_EVENT_ID, h.EVENT_NAME, h.TIMER_WAIT,
                   UPPER(LTRIM(h.SQL_TEXT)) LIKE 'INSERT INTO DELIVERY_ATTEMPT%' AS inserted
            FROM performance_schema.threads t JOIN performance_schema.events_statements_history h
              ON h.THREAD_ID=t.THREAD_ID WHERE t.PROCESSLIST_ID=?
            ORDER BY h.EVENT_ID DESC LIMIT 2
            """;
    private final Connection observer;
    private final AtomicInteger completed = new AtomicInteger();
    private final Map<String, DurationCounts> waits = new TreeMap<>(), stages = new TreeMap<>();
    private final Map<Miss, Integer> misses = new EnumMap<>(Miss.class);
    private int matched, errors, partialWaits, partialStages;
    private long jdbcNanos, statementPicos, probeNanos;
    private String firstError;

    sealed interface Observation permits Miss, Commit { }
    record Commit(long thread, long start, long end, long picos) implements Observation { }
    enum Miss implements Observation {
        NO_STATEMENT, LATEST_NOT_COMMIT, INVALID_COMMIT_RANGE, MISSING_TIMER, NO_PREDECESSOR, PREDECESSOR_NOT_ATTEMPT_INSERT
    }

    CampaignClaimCommitHistory(Connection observer) throws SQLException {
        this.observer = observer;
        try (var setup = observer.createStatement()) {
            setup.setQueryTimeout(3);
            setup.executeUpdate("""
                    UPDATE performance_schema.setup_consumers SET ENABLED='YES'
                    WHERE NAME IN ('events_statements_current','events_statements_history','events_waits_current',
                    'events_waits_history','events_stages_current','events_stages_history')
                    """);
            setup.executeUpdate("""
                    UPDATE performance_schema.setup_instruments SET ENABLED='YES', TIMED='YES'
                    WHERE NAME IN ('wait/io/file/sql/binlog','wait/io/file/innodb/innodb_log_file',
                    'statement/sql/commit','statement/sql/insert') OR NAME LIKE 'stage/sql/%commit%'
                    OR (NAME LIKE 'wait/synch/cond/sql/%' AND
                    (NAME LIKE '%commit%' OR NAME LIKE '%BIN_LOG%' OR NAME LIKE '%COND_done%'))
                    """);
            try (var capacities = setup.executeQuery("""
                    SELECT @@performance_schema_events_waits_history_size, @@performance_schema_events_stages_history_size
                    """)) {
                if (!capacities.next() || capacities.getInt(1) != WAIT_CAPACITY || capacities.getInt(2) != STAGE_CAPACITY)
                    throw new SQLException("Unexpected per-thread history capacity");
            }
        } catch (SQLException failure) {
            try { observer.close(); } catch (SQLException closeFailure) { failure.addSuppressed(closeFailure); }
            throw failure;
        }
    }

    void completed(Connection worker, long nanos) {
        int ordinal = completed.incrementAndGet();
        if (ordinal % EVERY != 0 || ordinal > EVERY * LIMIT) return;
        long start = System.nanoTime();
        synchronized (this) {
            try {
                observe(worker.unwrap(JdbcConnection.class).getId(), nanos);
            } catch (SQLException | RuntimeException failure) {
                errors++;
                if (firstError == null) firstError = failure instanceof SQLException sql
                        ? "SQLState " + sql.getSQLState() + " error " + sql.getErrorCode() : failure.getClass().getSimpleName();
            } finally { probeNanos += System.nanoTime() - start; }
        }
    }

    private void observe(long session, long nanos) throws SQLException {
        try (var statement = observer.prepareStatement(STATEMENTS)) {
            statement.setQueryTimeout(3);
            statement.setLong(1, session);
            try (var rows = statement.executeQuery()) {
                var observation = readCommit(rows);
                if (observation instanceof Miss miss) {
                    misses.merge(miss, 1, Integer::sum);
                    return;
                }
                var commit = (Commit) observation;
                if (events(commit.thread(), commit.start(), commit.end(), true)) partialWaits++;
                if (events(commit.thread(), commit.start(), commit.end(), false)) partialStages++;
                matched++;
                jdbcNanos += nanos;
                statementPicos += commit.picos();
            }
        }
    }

    static Observation readCommit(ResultSet rows) throws SQLException {
        if (!rows.next()) return Miss.NO_STATEMENT;
        if (!"statement/sql/commit".equals(rows.getString(4))) return Miss.LATEST_NOT_COMMIT;
        long thread = rows.getLong(1), start = rows.getLong(2), end = rows.getLong(3);
        if (rows.wasNull() || end < start) return Miss.INVALID_COMMIT_RANGE;
        long picos = rows.getLong(5);
        if (rows.wasNull()) return Miss.MISSING_TIMER;
        if (!rows.next()) return Miss.NO_PREDECESSOR;
        if (!rows.getBoolean(6)) return Miss.PREDECESSOR_NOT_ATTEMPT_INSERT;
        return new Commit(thread, start, end, picos);
    }

    private boolean events(long thread, long start, long end, boolean waiting) throws SQLException {
        String sql = waiting
                ? "SELECT EVENT_ID,END_EVENT_ID,EVENT_NAME,OPERATION,TIMER_WAIT FROM performance_schema.events_waits_history WHERE THREAD_ID=?"
                : "SELECT EVENT_ID,END_EVENT_ID,EVENT_NAME,'' AS OPERATION,TIMER_WAIT FROM performance_schema.events_stages_history WHERE THREAD_ID=?";
        int count = 0;
        long oldest = Long.MAX_VALUE;
        var perSample = new TreeMap<String, DurationCounts>();
        try (var query = observer.prepareStatement(sql)) {
            query.setQueryTimeout(3);
            query.setLong(1, thread);
            try (var rows = query.executeQuery()) {
                while (rows.next()) {
                    long id = rows.getLong(1);
                    oldest = Math.min(id, oldest);
                    count++;
                    if (id <= start || rows.getLong(2) > end || rows.wasNull()) continue;
                    String name = rows.getString(3) + (waiting ? "/" + rows.getString(4) : "");
                    long elapsed = rows.getLong(5);
                    if (rows.wasNull()) continue;
                    var group = perSample.computeIfAbsent(name, ignored -> new DurationCounts());
                    group.events++;
                    group.picos += elapsed;
                }
            }
        }
        var totals = waiting ? waits : stages;
        perSample.forEach((name, sample) -> {
            var total = totals.computeIfAbsent(name, ignored -> new DurationCounts());
            total.samples++;
            total.events += sample.events;
            total.picos += sample.picos;
        });
        return count == (waiting ? WAIT_CAPACITY : STAGE_CAPACITY) && oldest > start;
    }

    synchronized Map<String, Object> snapshot() {
        var out = new LinkedHashMap<String, Object>();
        out.put("successfulJdbcCommits", completed.get());
        out.put("sampleEvery", EVERY);
        out.put("sampleCap", LIMIT);
        out.put("matched", matched);
        out.put("unmatched", misses.values().stream().mapToInt(Integer::intValue).sum());
        out.put("unmatchedByReason", Map.copyOf(misses));
        out.put("errors", errors);
        if (firstError != null) out.put("firstError", firstError);
        out.put("possiblyTruncatedWaitSamples", partialWaits);
        out.put("possiblyTruncatedStageSamples", partialStages);
        out.put("matchedJdbcMillis", jdbcNanos / 1e6);
        out.put("matchedServerCommitMillis", statementPicos / 1e9);
        out.put("observerMillisIncludingQueue", probeNanos / 1e6);
        out.put("waits", summary(waits));
        out.put("stages", summary(stages));
        return out;
    }

    private static Map<String, Object> summary(Map<String, DurationCounts> totals) {
        var out = new TreeMap<String, Object>();
        totals.forEach((name, t) -> out.put(name, Map.of("samples", t.samples, "events", t.events, "millis", t.picos / 1e9)));
        return out;
    }

    private static final class DurationCounts { int samples, events; long picos; }
    @Override public void close() throws SQLException { observer.close(); }
}
