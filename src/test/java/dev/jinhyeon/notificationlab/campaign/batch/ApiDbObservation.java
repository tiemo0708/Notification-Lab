package dev.jinhyeon.notificationlab.campaign.batch;

import com.mysql.cj.jdbc.JdbcConnection;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;
import java.util.function.Supplier;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.SingleConnectionDataSource;

import static dev.jinhyeon.notificationlab.campaign.batch.DeliveryTiming.Part;

/** Observe only the held physical connection during one synchronous native call; never export IDs or SQL. */
final class ApiDbObservation implements DeliveryTiming.ApiIoObserver, AutoCloseable {
    static final int MAX_QUERIES = 512;
    static final int MAX_SAMPLES_PER_REQUEST = 8;
    private static final int PROGRESS_BANDS = 8;
    enum Kind { INSERT, UPDATE, COMMIT, SET_OPTION, OTHER, NONE }
    enum WaitKind { FILE_IO, SOCKET_IO, LOCK, SYNCHRONIZATION, IDLE, OTHER, NONE }
    enum FileKind { BINLOG, BINLOG_INDEX, REDO_LOG, DATA_FILE, DOUBLEWRITE, OTHER }
    enum FileOperation { SYNC, FLUSH, READ, WRITE, OTHER }
    record FileWait(FileKind kind, FileOperation operation, Double elapsedMillis) { }
    record Observation(boolean sessionPresent, boolean statementActive, Kind kind, int rowWaitEdges, WaitKind waitKind, FileWait fileWait) {
        Observation(boolean sessionPresent, boolean statementActive, Kind kind, int rowWaitEdges) {
            this(sessionPresent, statementActive, kind, rowWaitEdges, WaitKind.NONE, null);
        }
    }
    @FunctionalInterface interface Reader extends AutoCloseable {
        Observation read(long session) throws Exception;
        @Override default void close() throws Exception { }
    }
    private static final class Request {
        final String window;
        final List<Map<String, Object>> samples = new ArrayList<>();
        long session;
        int executions;
        int connectionCalls;
        int overflow;
        int eligibleCalls;
        int observedEligibleCalls;
        int longCalls;
        int observedLongCalls;
        boolean failed;
        Request(String window) { this.window = window; }
    }
    static final class Candidate {
        final Request request;
        final Part part;
        final int ordinal;
        final long startedNanos;
        boolean sampled;
        Candidate(Request request, Part part, int ordinal, long startedNanos) {
            this.request = request; this.part = part; this.ordinal = ordinal; this.startedNanos = startedNanos;
        }
    }
    private final Object lock = new Object();
    private final Reader reader;
    private final DeliveryTiming.ApiObserver delegate;
    private final Supplier<String> window;
    private final boolean enabled;
    private final long minimumCallNanos;
    private final LongSupplier clock;
    private final int maxRequests;
    private final int maxQueries;
    private final boolean observeConnectionCalls;
    private final int[] queriesByProgress = new int[PROGRESS_BANDS];
    private final int[] samplesByProgress = new int[PROGRESS_BANDS];
    private int progressBand;
    private int fullRequestPollsSkipped;
    private int fullProgressBandPollsSkipped;
    private int youngPollsSkipped;
    private final ThreadLocal<Request> current = new ThreadLocal<>();
    private final List<Request> requests = new ArrayList<>();
    private Candidate active;
    private int queries;
    private int errors;
    private int stale;
    private int lockSamples;
    private int openRequests;
    private long queryNanos;
    private long maxQueryNanos;
    private boolean closed;
    private ScheduledThreadPoolExecutor executor;
    private ScheduledFuture<?> periodic;

    ApiDbObservation(Reader reader, DeliveryTiming.ApiObserver delegate, Supplier<String> window, boolean enabled) {
        this(reader, delegate, window, enabled, 0, System::nanoTime);
    }

    ApiDbObservation(Reader reader, DeliveryTiming.ApiObserver delegate, Supplier<String> window,
                     boolean enabled, long minimumCallMillis, LongSupplier clock) {
        this(reader, delegate, window, enabled, minimumCallMillis, clock, 5000, false);
    }

    ApiDbObservation(Reader reader, DeliveryTiming.ApiObserver delegate, Supplier<String> window,
                     boolean enabled, long minimumCallMillis, LongSupplier clock, int maxRequests, boolean observeConnectionCalls) {
        if (minimumCallMillis != 0 && minimumCallMillis != 20) throw new IllegalArgumentException("Minimum call age must be 0 or 20 ms");
        if (maxRequests < 1 || maxRequests > CampaignDeliveryBounds.MAX_LOAD_PROBES) throw new IllegalArgumentException("Invalid observation request bound");
        this.reader = reader; this.delegate = delegate; this.window = window; this.enabled = enabled;
        this.minimumCallNanos = TimeUnit.MILLISECONDS.toNanos(minimumCallMillis); this.clock = clock;
        this.maxRequests = maxRequests;
        this.maxQueries = observeConnectionCalls ? 2048 : MAX_QUERIES;
        this.observeConnectionCalls = observeConnectionCalls;
    }

    static ApiDbObservation connect(Connection connection, DeliveryTiming.ApiObserver delegate,
                                    Supplier<String> window, boolean enabled, long minimumCallMillis) throws Exception {
        return connect(connection, delegate, window, enabled, minimumCallMillis, 5000, false);
    }

    static ApiDbObservation connect(Connection connection, DeliveryTiming.ApiObserver delegate,
                                    Supplier<String> window, boolean enabled, long minimumCallMillis,
                                    int maxRequests, boolean observeConnectionCalls) throws Exception {
        try {
            connection.setNetworkTimeout(Runnable::run, 2000);
            var jdbc = new JdbcTemplate(new SingleConnectionDataSource(connection, true));
            jdbc.setQueryTimeout(1);
            var consumers = jdbc.queryForList("SELECT NAME FROM performance_schema.setup_consumers WHERE NAME IN ('events_statements_current','events_waits_current') AND ENABLED='YES'", String.class);
            Integer instruments = jdbc.queryForObject("SELECT COUNT(*) FROM performance_schema.setup_instruments WHERE NAME IN ('statement/sql/insert','statement/sql/update','statement/sql/commit') AND ENABLED='YES'", Integer.class);
            if (!consumers.contains("events_statements_current") || instruments == null || instruments != 3) throw new IllegalStateException("Statement observation unavailable");
            if (observeConnectionCalls && !consumers.contains("events_waits_current")) throw new IllegalStateException("Wait observation unavailable");
            var reader = new Reader() {
                @Override public Observation read(long session) {
                    var rows = jdbc.query("""
                            SELECT e.EVENT_NAME, e.END_EVENT_ID,
                              (SELECT COUNT(*) FROM performance_schema.data_lock_waits w WHERE w.REQUESTING_THREAD_ID=t.THREAD_ID) AS edge_count,
                              active_wait.EVENT_NAME, active_wait.OPERATION,
                              active_wait.TIMER_WAIT / 1000000000.0 AS wait_ms
                            FROM performance_schema.threads t
                            LEFT JOIN performance_schema.events_statements_current e ON e.THREAD_ID=t.THREAD_ID
                            LEFT JOIN LATERAL (
                                SELECT EVENT_NAME, OPERATION, TIMER_WAIT
                                FROM performance_schema.events_waits_current
                                WHERE THREAD_ID=t.THREAD_ID AND END_EVENT_ID IS NULL
                                ORDER BY EVENT_ID DESC LIMIT 1
                            ) active_wait ON TRUE
                            WHERE t.PROCESSLIST_ID=?
                            """, (rs, row) -> {
                        String name = rs.getString(1);
                        Kind kind = name == null ? Kind.NONE : switch (name) {
                            case "statement/sql/insert" -> Kind.INSERT;
                            case "statement/sql/update" -> Kind.UPDATE;
                            case "statement/sql/commit" -> Kind.COMMIT;
                            case "statement/sql/set_option" -> Kind.SET_OPTION;
                            default -> Kind.OTHER;
                        };
                        String waitName = rs.getString(4);
                        WaitKind wait = waitKind(waitName);
                        FileWait file = wait == WaitKind.FILE_IO
                                ? classifyFileWait(waitName, rs.getString(5), rs.getObject(6, Double.class)) : null;
                        return new Observation(true, name != null && rs.getObject(2) == null, kind, rs.getInt(3), wait, file);
                    }, session);
                    if (rows.size() > 1) throw new IllegalStateException("Ambiguous physical session");
                    return rows.isEmpty() ? new Observation(false, false, Kind.NONE, 0) : rows.getFirst();
                }
                @Override public void close() throws SQLException { connection.close(); }
            };
            var observation = new ApiDbObservation(reader, delegate, window, enabled, minimumCallMillis,
                    System::nanoTime, maxRequests, observeConnectionCalls);
            if (enabled) observation.start();
            return observation;
        } catch (Exception failure) { connection.close(); throw failure; }
    }

    static FileWait classifyFileWait(String instrument, String operation, Double elapsedMillis) {
        FileKind kind = switch (instrument) {
            case "wait/io/file/sql/binlog" -> FileKind.BINLOG;
            case "wait/io/file/sql/binlog_index" -> FileKind.BINLOG_INDEX;
            case "wait/io/file/innodb/innodb_log_file" -> FileKind.REDO_LOG;
            case "wait/io/file/innodb/innodb_data_file" -> FileKind.DATA_FILE;
            case "wait/io/file/innodb/innodb_dblwr_file" -> FileKind.DOUBLEWRITE;
            default -> FileKind.OTHER;
        };
        FileOperation action = switch (operation) {
            case "sync" -> FileOperation.SYNC;
            case "flush" -> FileOperation.FLUSH;
            case "read" -> FileOperation.READ;
            case "write" -> FileOperation.WRITE;
            case null, default -> FileOperation.OTHER;
        };
        return new FileWait(kind, action, elapsedMillis);
    }

    private static WaitKind waitKind(String name) {
        if (name == null) return WaitKind.NONE;
        if (name.startsWith("wait/io/file/")) return WaitKind.FILE_IO;
        if (name.startsWith("wait/io/socket/")) return WaitKind.SOCKET_IO;
        if (name.startsWith("wait/lock/")) return WaitKind.LOCK;
        if (name.startsWith("wait/synch/")) return WaitKind.SYNCHRONIZATION;
        return name.equals("idle") ? WaitKind.IDLE : WaitKind.OTHER;
    }

    private boolean observes(Part part) {
        return part == Part.EXECUTE || part == Part.COMMIT || (observeConnectionCalls && part == Part.AUTOCOMMIT_STATE);
    }

    private void start() {
        executor = new ScheduledThreadPoolExecutor(1, Thread.ofPlatform().daemon(true).factory());
        executor.setRemoveOnCancelPolicy(true);
        periodic = executor.scheduleWithFixedDelay(this::pollOnce, 20, 20, TimeUnit.MILLISECONDS);
    }

    @Override public void starting(Part part) {
        synchronized (lock) {
            if (closed) throw new IllegalStateException("Observation already closed");
            if (part == Part.STORE_CALL) {
                if (current.get() != null || openRequests != 0 || requests.size() >= maxRequests) throw new IllegalStateException("Observation request bound exceeded");
                String label = window.get();
                if (!List.of("BASELINE", "MIXED", "CONTROL").contains(label)) throw new IllegalArgumentException("Unknown observation window");
                current.set(new Request(label)); openRequests++;
            } else if (observes(part)) {
                Request request = requireRequest();
                if (active != null || request.session <= 0) throw new IllegalStateException("Native call observation overlap");
                int ordinal = switch (part) {
                    case EXECUTE -> ++request.executions;
                    case AUTOCOMMIT_STATE -> ++request.connectionCalls;
                    default -> 0;
                };
                if (request.executions > 4 || request.connectionCalls > 8) throw new IllegalStateException("Unexpected admission JDBC call count");
                active = new Candidate(request, part, ordinal, clock.getAsLong());
            }
        }
    }

    @Override public void connection(Connection connection) throws SQLException {
        long session = connection.unwrap(JdbcConnection.class).getId(); // Driver's cached ID; no SELECT on the application connection.
        synchronized (lock) {
            var request = requireRequest();
            if (request.session != 0 || session <= 0) throw new IllegalStateException("Invalid physical connection boundary");
            request.session = session;
        }
    }

    @Override public void record(Part part, long nanos, boolean failed) {
        synchronized (lock) {
            Request request = requireRequest(); request.failed |= failed;
            if (observes(part)) {
                if (active == null || active.request != request || active.part != part) throw new IllegalStateException("Native call boundary mismatch");
                long age = clock.getAsLong() - active.startedNanos;
                if (age >= TimeUnit.MILLISECONDS.toNanos(20)) {
                    request.longCalls++;
                    if (active.sampled) request.observedLongCalls++;
                }
                if (age >= minimumCallNanos) {
                    request.eligibleCalls++;
                    if (active.sampled) request.observedEligibleCalls++;
                }
                active = null;
            }
            if (part == Part.STORE_CALL) {
                if (active != null) throw new IllegalStateException("Native call still active");
                requests.add(request); current.remove(); openRequests--;
            }
        }
        delegate.record(part, nanos, failed);
    }

    private Request requireRequest() {
        Request request = current.get();
        if (request == null) throw new IllegalStateException("Missing request observation scope");
        return request;
    }

    @Override public boolean connectionCallsEnabled() { return delegate.connectionCallsEnabled(); }
    @Override public void connectionCall(ApiConnectionTiming.Method method, ApiConnectionTiming.Boundary boundary, long nanos, boolean failed) {
        delegate.connectionCall(method, boundary, nanos, failed);
    }

    Candidate candidate() { synchronized (lock) { return active; } }

    void campaignProgress(double completed, int targets) {
        synchronized (lock) {
            progressBand = Math.max(progressBand, Math.min(PROGRESS_BANDS - 1, (int) (completed * PROGRESS_BANDS / targets)));
        }
    }

    void pollOnce() {
        Candidate candidate;
        long callAgeNanos;
        int band;
        synchronized (lock) {
            if (!enabled || closed || active == null || queries >= maxQueries || errors >= 3) return;
            callAgeNanos = clock.getAsLong() - active.startedNanos;
            if (callAgeNanos < minimumCallNanos) { youngPollsSkipped++; return; }
            band = progressBand;
            if (observeConnectionCalls) {
                if (!active.request.window.equals("MIXED")) return;
                if (active.request.samples.size() >= MAX_SAMPLES_PER_REQUEST) { fullRequestPollsSkipped++; return; }
                if (queriesByProgress[band] >= maxQueries / PROGRESS_BANDS) { fullProgressBandPollsSkipped++; return; }
                queriesByProgress[band]++;
            }
            candidate = active; queries++;
        }
        long start = System.nanoTime();
        try { accept(candidate, reader.read(candidate.request.session), callAgeNanos, band); }
        catch (Exception failure) { synchronized (lock) { errors++; } } // Only a count; never retain a driver message or arguments.
        finally {
            long nanos = System.nanoTime() - start;
            synchronized (lock) { queryNanos += nanos; maxQueryNanos = Math.max(maxQueryNanos, nanos); }
        }
    }

    private void accept(Candidate candidate, Observation observation, long callAgeNanos, int band) {
        synchronized (lock) {
            if (closed || active != candidate) { stale++; return; }
            var request = candidate.request;
            if (request.samples.size() >= MAX_SAMPLES_PER_REQUEST) { request.overflow++; return; }
            if (observation.rowWaitEdges() < 0) throw new IllegalArgumentException("Invalid wait count");
            candidate.sampled |= observation.sessionPresent();
            var sample = new LinkedHashMap<String, Object>(Map.of("callAgeAtQueryStartMillis", callAgeNanos / 1_000_000.0, "part", candidate.part.name(),
                    "sqlOrdinal", candidate.part == Part.EXECUTE ? candidate.ordinal : 0,
                    "connectionCallOrdinal", candidate.part == Part.AUTOCOMMIT_STATE ? candidate.ordinal : 0,
                    "sessionPresent", observation.sessionPresent(), "serverStatementActive", observation.statementActive(),
                    "statementKind", observation.kind().name(), "rowWaitEdges", observation.rowWaitEdges(), "waitKind", observation.waitKind().name()));
            if (observation.fileWait() != null) sample.put("fileWait", observation.fileWait());
            if (observeConnectionCalls) samplesByProgress[band]++;
            request.samples.add(sample);
            if (observation.rowWaitEdges() > 0) lockSamples++;
        }
    }

    boolean hasLockSample() { synchronized (lock) { return lockSamples > 0; } }

    Map<String, Object> snapshot() {
        synchronized (lock) {
            var rows = new ArrayList<Map<String, Object>>();
            for (var request : requests) rows.add(Map.of("window", request.window,
                    "status", !enabled ? "DISABLED" : request.samples.isEmpty() ? "NOT_OBSERVED"
                            : request.samples.stream().anyMatch(s -> Boolean.TRUE.equals(s.get("sessionPresent"))) ? "OBSERVED" : "SESSION_UNAVAILABLE",
                    "failed", request.failed, "samples", List.copyOf(request.samples), "samplesNotRetained", request.overflow, "eligibleCalls", request.eligibleCalls, "observedEligibleCalls", request.observedEligibleCalls,
                    "longCalls", request.longCalls, "observedLongCalls", request.observedLongCalls));
            var result = new LinkedHashMap<String, Object>();
            result.put("version", "held-session-call-window-v4"); result.put("enabled", enabled); result.put("closed", closed);
            result.put("observeConnectionCalls", observeConnectionCalls);
            result.put("maxRequests", maxRequests);
            result.put("minimumCallMillis", TimeUnit.NANOSECONDS.toMillis(minimumCallNanos));
            result.put("youngPollsSkipped", youngPollsSkipped);
            result.put("eligibleCalls", requests.stream().mapToInt(r -> r.eligibleCalls).sum());
            result.put("observedEligibleCalls", requests.stream().mapToInt(r -> r.observedEligibleCalls).sum());
            result.put("longCallMillis", 20);
            result.put("longCalls", requests.stream().mapToInt(r -> r.longCalls).sum());
            result.put("observedLongCalls", requests.stream().mapToInt(r -> r.observedLongCalls).sum());
            result.put("pollMillis", 20); result.put("maxQueries", maxQueries); result.put("maxSamplesPerRequest", MAX_SAMPLES_PER_REQUEST);
            result.put("queries", queries); result.put("errors", errors); result.put("staleDiscarded", stale);
            result.put("queryTotalMillis", queryNanos / 1_000_000.0); result.put("queryMaxMillis", maxQueryNanos / 1_000_000.0);
            result.put("samplerTerminated", executor == null || executor.isTerminated());
            result.put("queuedTasks", executor == null ? 0 : executor.getQueue().size());
            result.put("queryBudgetReached", queries >= maxQueries); result.put("lockSamples", lockSamples);
            if (observeConnectionCalls) {
                result.put("maxQueriesPerProgressBand", maxQueries / PROGRESS_BANDS);
                result.put("queriesByProgressBand", Arrays.stream(queriesByProgress).boxed().toList());
                result.put("samplesByProgressBand", Arrays.stream(samplesByProgress).boxed().toList());
                result.put("fullRequestPollsSkipped", fullRequestPollsSkipped);
                result.put("fullProgressBandPollsSkipped", fullProgressBandPollsSkipped);
            }
            result.put("openRequests", openRequests); result.put("rows", rows);
            return result;
        }
    }

    @Override public void close() throws Exception {
        synchronized (lock) { if (closed) return; closed = true; }
        if (periodic != null) periodic.cancel(false);
        if (executor != null) {
            executor.shutdown();
            if (!executor.awaitTermination(3, TimeUnit.SECONDS)) {
                executor.shutdownNow(); reader.close();
                if (!executor.awaitTermination(2, TimeUnit.SECONDS)) throw new IllegalStateException("Observation worker did not terminate");
                return;
            }
        }
        reader.close();
    }
}
