package dev.jinhyeon.notificationlab.campaign.batch;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.jinhyeon.notificationlab.campaign.batch.RealtimeJdbcReads.Interval;
import dev.jinhyeon.notificationlab.campaign.batch.RealtimeJvmObservation.Kind;
import dev.jinhyeon.notificationlab.campaign.batch.RealtimeJvmObservation.Span;
import dev.jinhyeon.notificationlab.campaign.batch.RealtimeJvmObservation.Window;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import org.junit.jupiter.api.Test;

class RealtimeJdbcReadsTest {
    private static final Window REQUEST = new Window(0, 120, 7, 1);

    private List<Interval> calls() {
        var intervals = new ArrayList<Interval>();
        for (String operation : List.of("ACQUIRE", "GET_AUTO_COMMIT", "SET_AUTO_COMMIT_FALSE",
                "PREPARE", "EXECUTE_1", "EXECUTE_2", "EXECUTE_3", "EXECUTE_4", "COMMIT",
                "SET_AUTO_COMMIT_TRUE", "RELEASE")) {
            int index = intervals.size();
            intervals.add(new Interval(index + 1, operation, 7, index * 10, index * 10 + 8));
        }
        return intervals;
    }

    @Test
    void clipsNestedAndCrossingReadsAndKeepsTheGapUnassigned() {
        var intervals = calls();
        Collections.reverse(intervals);
        var spans = List.of(new Span(84, 94, 7, Kind.MYSQL_READ), new Span(25, 26, 7, Kind.MYSQL_READ),
                new Span(0, 120, 9, Kind.MYSQL_READ), new Span(0, 120, 7, Kind.OTHER_SOCKET),
                new Span(0, 120, 7, Kind.MYSQL_WRITE), new Span(23, 27, 7, Kind.MYSQL_READ),
                new Span(47, 48, 7, Kind.MYSQL_READ), new Span(72, 75, 7, Kind.MYSQL_READ));
        var sample = RealtimeJdbcReads.match(1, REQUEST, intervals, spans, 18);
        assertThat(sample.calls()).extracting(RealtimeJdbcReads.Call::readNs)
                .containsExactly(0L, 0L, 4L, 0L, 1L, 0L, 0L, 3L, 4L, 4L, 0L);
        assertThat(sample.unassignedReadNs()).isEqualTo(2);
        assertThatThrownBy(() -> RealtimeJdbcReads.match(1, REQUEST, intervals, spans, 15))
                .isInstanceOf(IllegalStateException.class);
    }

    @Test
    void rejectsMissingOverlappingOrForeignCallsAndWrongCompletionOrder() {
        for (var bad : List.of(new Interval(9, "COMMIT", 4, 80, 88),
                new Interval(9, "COMMIT", 7, 76, 88), new Interval(8, "COMMIT", 7, 80, 88),
                new Interval(9, "ROLLBACK", 7, 80, 88), new Interval(9, "COMMIT", 7, 80, 121))) {
            var intervals = calls();
            intervals.set(8, bad);
            assertThatThrownBy(() -> RealtimeJdbcReads.match(1, REQUEST, intervals, List.of(), 0))
                    .isInstanceOf(IllegalStateException.class);
        }
        var shortSequence = calls();
        shortSequence.removeLast();
        assertThatThrownBy(() -> RealtimeJdbcReads.match(1, REQUEST, shortSequence, List.of(), 0))
                .isInstanceOf(IllegalStateException.class);
    }
}
