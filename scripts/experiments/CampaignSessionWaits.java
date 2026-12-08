package dev.jinhyeon.notificationlab.campaign.batch;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/** Read one in-flight server COMMIT, then its completed events on the same Performance Schema thread. */
final class CampaignSessionWaits {
    private static final long LOOK_AFTER = TimeUnit.MILLISECONDS.toNanos(8);
    private static final long KEEP_AFTER = TimeUnit.MILLISECONDS.toNanos(25);
    private static final String LIVE = """
            SELECT s.THREAD_ID,s.EVENT_ID FROM performance_schema.threads t
            JOIN performance_schema.events_statements_current s ON s.THREAD_ID=t.THREAD_ID
            WHERE t.PROCESSLIST_ID=? AND s.EVENT_NAME='statement/sql/commit' AND s.END_EVENT_ID IS NULL
            """;
    private static final String FINISHED = """
            SELECT END_EVENT_ID,TIMER_WAIT FROM performance_schema.events_statements_history
            WHERE THREAD_ID=? AND EVENT_ID=? AND EVENT_NAME='statement/sql/commit'
            """;

    // The pilot sends sequential probes. Only the API thread publishes or closes a Call.
    private static final class Call {
        final int ordinal;
        final long connectionId;
        final long opened = System.nanoTime();
        volatile long duration = -1;

        Call(int ordinal, long connectionId) {
            this.ordinal = ordinal;
            this.connectionId = connectionId;
        }
    }

    private record Live(Call call, long threadId, long statement, long before, long after) {}

    private volatile Call open;
    private int started;
    // All remaining state is owned by the existing file observer and is read only after it joins.
    private Live pending;
    private int lookups, crossed, liveMatches, shortMatches, nestedEvents;
    private String error;
    private final List<Map<String, Object>> rows = new ArrayList<>();

    void entering(long connectionId) {
        open = new Call(++started, connectionId);
    }

    void completed(long start, long end) {
        Call call = open;
        if (call != null) call.duration = end - start;
        open = null;
    }

    void observe(Connection db) {
        if (error != null) return;
        try {
            if (pending != null && pending.call() != open) {
                if (pending.call().duration >= KEEP_AFTER) captureHistory(db, pending);
                else shortMatches++;
                pending = null;
            }
            Call call = open;
            if (pending != null || call == null || System.nanoTime() - call.opened < LOOK_AFTER) return;
            lookups++;
            try (var query = db.prepareStatement(LIVE)) {
                query.setLong(1, call.connectionId);
                long before = System.nanoTime();
                try (var result = query.executeQuery()) {
                    long after = System.nanoTime();
                    // A connection may already have been returned to its pool and leased by another caller.
                    if (open != call) crossed++;
                    else if (result.next()) {
                        pending = new Live(call, result.getLong(1), result.getLong(2), before, after);
                        liveMatches++;
                    }
                }
            }
        } catch (SQLException failure) {
            error = "SQLState-" + failure.getSQLState() + "-" + failure.getErrorCode();
        } catch (RuntimeException failure) {
            error = failure.getClass().getSimpleName();
        }
    }

    private void captureHistory(Connection db, Live live) throws SQLException {
        if (rows.size() >= 6000) throw new IllegalStateException("Session history bound");
        var row = new LinkedHashMap<String, Object>();
        row.put("probe", live.call().ordinal);
        row.put("connectionId", live.call().connectionId);
        row.put("threadId", live.threadId());
        row.put("statementId", live.statement());
        row.put("lookupNs", List.of(live.before(), live.after()));
        rows.add(row);
        long end;
        try (var query = db.prepareStatement(FINISHED)) {
            query.setLong(1, live.threadId());
            query.setLong(2, live.statement());
            try (var result = query.executeQuery()) {
                if (!result.next()) return; // Report as missing, never substitute a more recent statement.
                end = result.getLong(1);
                row.put("endEventId", end);
                row.put("statementPs", result.getLong(2));
            }
        }
        row.put("stages", history(db, live, end, true));
        row.put("waits", history(db, live, end, false));
    }

    private Map<String, Object> history(Connection db, Live live, long end, boolean stages) throws SQLException {
        String table = stages ? "events_stages_history" : "events_waits_history";
        String operation = stages ? "''" : "OPERATION";
        String sql = "SELECT EVENT_ID,NESTING_EVENT_ID,NESTING_EVENT_TYPE,EVENT_NAME,"
                + operation + ",TIMER_WAIT FROM performance_schema." + table + " WHERE THREAD_ID=?";
        int seen = 0;
        long oldest = Long.MAX_VALUE;
        var events = new ArrayList<List<?>>();
        try (var query = db.prepareStatement(sql)) {
            query.setLong(1, live.threadId());
            try (var result = query.executeQuery()) {
                while (result.next()) {
                    long id = result.getLong(1);
                    oldest = Math.min(oldest, id);
                    seen++;
                    if (live.statement() < id && id <= end) {
                        if (++nestedEvents > 100_000) throw new IllegalStateException("Nested event bound");
                        events.add(List.of(id, result.getLong(2), result.getString(3), result.getString(4),
                                result.getString(5), result.getLong(6)));
                    }
                }
            }
        }
        return Map.of("retained", seen, "oldestId", seen == 0 ? 0 : oldest, "events", events);
    }

    Map<String, Object> report() {
        var report = new LinkedHashMap<String, Object>();
        report.put("started", started);
        report.put("lookups", lookups);
        report.put("crossedBoundaries", crossed);
        report.put("liveMatches", liveMatches);
        report.put("under25ms", shortMatches);
        report.put("pending", pending != null);
        report.put("rows", rows);
        if (error != null) report.put("error", error);
        return report;
    }
}
