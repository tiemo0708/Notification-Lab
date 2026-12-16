package dev.jinhyeon.notificationlab.campaign.batch;

import dev.jinhyeon.notificationlab.campaign.batch.DeliveryTiming.Part;
import dev.jinhyeon.notificationlab.campaign.batch.RealtimeJvmObservation.Kind;
import dev.jinhyeon.notificationlab.campaign.batch.RealtimeJvmObservation.Span;
import dev.jinhyeon.notificationlab.campaign.batch.RealtimeJvmObservation.Window;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import jdk.jfr.Event;
import jdk.jfr.Name;
import jdk.jfr.consumer.RecordedEvent;

/** JDBC markers and SocketRead events share the child JVM's JFR clock. No SQL or arguments. */
final class RealtimeJdbcReads {
    static final String EVENT = "lab.RealtimeJdbcCall";
    private static final int LIMIT = 64;
    private static final List<String> REQUIRED = List.of("ACQUIRE", "GET_AUTO_COMMIT", "SET_AUTO_COMMIT_FALSE",
            "EXECUTE_1", "EXECUTE_2", "EXECUTE_3", "EXECUTE_4", "COMMIT", "SET_AUTO_COMMIT_TRUE", "RELEASE");

    private RealtimeJdbcReads() { }

    @Name(EVENT)
    static final class Marker extends Event {
        int ordinal;
        int position;
        String operation;
        boolean failed;
    }

    static final class Trace {
        private final int ordinal;
        private int count;
        private int executions;
        private Marker active;

        Trace(int ordinal) { this.ordinal = ordinal; }

        void begin(Part part) {
            if (active != null || ++count > LIMIT) throw new IllegalStateException("Unexpected nested or excess JDBC call");
            active = new Marker();
            active.ordinal = ordinal;
            active.position = count;
            active.operation = part == Part.EXECUTE ? "EXECUTE_" + ++executions : part.name();
            active.begin();
        }

        void connectionCall(ApiConnectionTiming.Method method) {
            active.operation = method.name();
        }

        void finish(boolean failed) {
            active.end();
            active.failed = failed;
            active.commit();
            active = null;
        }
    }

    record Interval(int position, String operation, long thread, long start, long end) { }
    record Call(String operation, long elapsedNs, long readNs) { }
    record Sample(int ordinal, List<Call> calls, long unassignedReadNs) { }

    static void collect(Map<Integer, List<Interval>> byRequest, RecordedEvent event, long start, long end) {
        if (event.getBoolean("failed")) throw new IllegalStateException("Failed JDBC call in successful trial");
        var calls = byRequest.computeIfAbsent(event.getInt("ordinal"), ignored -> new ArrayList<>());
        if (calls.size() >= LIMIT) throw new IllegalStateException("Excess JDBC markers");
        calls.add(new Interval(event.getInt("position"), event.getString("operation"),
                event.getThread().getJavaThreadId(), start, end));
    }

    static Sample match(int ordinal, Window request, List<Interval> calls, List<Span> spans, long totalReadNs) {
        var reads = spans.stream().filter(s -> s.kind() == Kind.MYSQL_READ && s.thread() == request.thread())
                .filter(s -> s.end() > request.start() && s.start() < request.end())
                .sorted(Comparator.comparingLong(Span::start)).toList();
        long previous = request.start();
        long remaining = totalReadNs;
        var result = new ArrayList<Call>();
        for (var call : calls.stream().sorted(Comparator.comparingInt(Interval::position)).toList()) {
            if (call.position() != result.size() + 1 || call.thread() != request.thread()
                    || call.start() < previous || call.end() < call.start() || call.end() > request.end()) {
                throw new IllegalStateException("Missing, overlapping or misplaced JDBC marker");
            }
            previous = call.end();
            long readNs = overlap(call, reads);
            result.add(new Call(call.operation(), call.end() - call.start(), readNs));
            remaining -= readNs;
        }
        var core = result.stream().map(Call::operation).filter(name -> switch (name) {
            case "PREPARE", "STATEMENT_CLOSE", "CONNECTION_STATE", "ISOLATION_STATE", "READ_ONLY_STATE" -> false;
            default -> true;
        }).toList();
        if (!core.equals(REQUIRED) || remaining < 0) throw new IllegalStateException("Incomplete admission JDBC sequence");
        return new Sample(ordinal, List.copyOf(result), remaining);
    }

    // Clip the union of same-thread reads. Never charge time between calls to a nearby statement.
    static long overlap(Interval call, List<Span> reads) {
        long until = call.start(), sum = 0;
        for (var read : reads) {
            if (read.start() >= call.end()) break;
            long end = Math.min(read.end(), call.end());
            sum += Math.max(0, end - Math.max(until, read.start()));
            until = Math.max(until, end);
        }
        return sum;
    }
}
