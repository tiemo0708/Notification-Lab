package dev.jinhyeon.notificationlab.campaign.batch;

import dev.jinhyeon.notificationlab.campaign.batch.RealtimeJvmObservation.Kind;
import dev.jinhyeon.notificationlab.campaign.batch.RealtimeJvmObservation.Span;
import dev.jinhyeon.notificationlab.campaign.batch.RealtimeJvmObservation.Window;
import java.io.IOException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.SortedMap;
import java.util.TreeMap;
import jdk.jfr.Event;
import jdk.jfr.Name;
import jdk.jfr.Recording;
import jdk.jfr.consumer.RecordingFile;

/** The test client and the realtime application are different JVMs on the same host. */
public final class SeparateJvmSelect {
    private static final String POST = "lab.RealtimeClientPost";

    private SeparateJvmSelect() { }

    @Name(POST)
    public static final class Post extends Event {
        public int ordinal;
    }

    public static Recording start(Path destination) throws IOException {
        var recording = new Recording();
        recording.setMaxSize(32L * 1024 * 1024);
        recording.setDestination(destination);
        recording.enable("jdk.DataLoss").withoutStackTrace().withoutThreshold();
        recording.enable("jdk.SocketRead").withoutStackTrace().withThreshold(Duration.ofMillis(1));
        recording.enable(Post.class).withoutStackTrace().withoutThreshold();
        recording.enable(RealtimeSelectProbe.Marker.class).withoutStackTrace().withoutThreshold();
        recording.start();
        return recording;
    }

    record Bounds(long start, long end) { }
    public record ClientWindow(int ordinal, long startNs, long endNs) { }
    public record Comparison(List<ClientWindow> client, RealtimeSelectProbe.Report control) { }

    static Comparison read(Path file, int mysqlPort, SortedMap<Integer, Window> requests, List<Span> application)
            throws IOException {
        var posts = new TreeMap<Integer, Bounds>();
        var queries = new ArrayList<RealtimeSelectProbe.Interval>();
        var reads = new ArrayList<Span>();
        try (var recording = new RecordingFile(file)) {
            while (recording.hasMoreEvents()) {
                var event = recording.readEvent();
                long start = RealtimeJvmObservation.nanos(event.getStartTime());
                long end = RealtimeJvmObservation.nanos(event.getEndTime());
                switch (event.getEventType().getName()) {
                    case "jdk.DataLoss" -> throw new IllegalStateException("Incomplete client recording");
                    case POST -> {
                        if (posts.put(event.getInt("ordinal"), new Bounds(start, end)) != null) {
                            throw new IllegalStateException("Repeated client ordinal");
                        }
                    }
                    // Thread IDs are JVM-local. Keep the test JVM in its own namespace.
                    case RealtimeSelectProbe.EVENT -> queries.add(new RealtimeSelectProbe.Interval(
                            event.getInt("position"), start, end, -event.getThread().getJavaThreadId()));
                    case "jdk.SocketRead" -> {
                        if (event.getInt("port") == mysqlPort && event.getThread() != null) {
                            reads.add(new Span(start, end, -event.getThread().getJavaThreadId(), Kind.MYSQL_READ));
                        }
                    }
                }
            }
        }
        return compare(requests, application, posts, queries, reads);
    }

    static Comparison compare(SortedMap<Integer, Window> requests, List<Span> application,
                              SortedMap<Integer, Bounds> posts, List<RealtimeSelectProbe.Interval> queries,
                              List<Span> reads) {
        if (requests.isEmpty() || !posts.keySet().equals(requests.keySet()) || queries.isEmpty()) {
            throw new IllegalStateException("Missing comparison events");
        }
        // Use JFR event Instants, never System.nanoTime values from different processes.
        // A server filter must start inside the corresponding client call. Retain bounds for sensitivity checks.
        long origin = requests.get(requests.firstKey()).start();
        var client = new ArrayList<ClientWindow>();
        for (var entry : posts.entrySet()) {
            int ordinal = entry.getKey();
            var post = entry.getValue();
            long arrival = requests.get(ordinal).start();
            if (post.start() > arrival || arrival >= post.end()) {
                throw new IllegalStateException("Inconsistent cross-JVM POST timing");
            }
            client.add(new ClientWindow(ordinal, post.start() - origin, post.end() - origin));
        }
        var combined = new ArrayList<>(application);
        combined.addAll(reads);
        return new Comparison(client, RealtimeSelectProbe.match(requests, queries, combined));
    }
}
