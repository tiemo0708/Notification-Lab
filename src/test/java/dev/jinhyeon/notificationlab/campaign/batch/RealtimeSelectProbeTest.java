package dev.jinhyeon.notificationlab.campaign.batch;

import static dev.jinhyeon.notificationlab.campaign.batch.RealtimeSelectProbe.match;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.jinhyeon.notificationlab.campaign.batch.RealtimeJvmObservation.Kind;
import dev.jinhyeon.notificationlab.campaign.batch.RealtimeJvmObservation.Span;
import dev.jinhyeon.notificationlab.campaign.batch.RealtimeJvmObservation.Window;
import dev.jinhyeon.notificationlab.campaign.batch.RealtimeSelectProbe.Interval;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import org.junit.jupiter.api.Test;

class RealtimeSelectProbeTest {
    private final TreeMap<Integer, Window> requests = new TreeMap<>(Map.of(
            1, new Window(100, 150, 1, 0), 2, new Window(200, 225, 1, 0)));

    @Test
    void keepsOnlySimultaneousReadsOnTheTwoRelevantThreadsWithoutDoubleCounting() {
        var result = match(requests, List.of(new Interval(2, 130, 170, 2), new Interval(1, 90, 120, 2)),
                List.of(new Span(99, 115, 1, Kind.MYSQL_READ), new Span(102, 119, 2, Kind.MYSQL_READ),
                        new Span(105, 120, 1, Kind.MYSQL_READ), new Span(110, 119, 2, Kind.MYSQL_READ),
                        new Span(130, 160, 1, Kind.MYSQL_READ), new Span(145, 160, 2, Kind.MYSQL_READ),
                        new Span(130, 160, 3, Kind.MYSQL_READ), new Span(130, 160, 2, Kind.OTHER_SOCKET)));
        assertThat(result.queries().getFirst().startNs()).isEqualTo(-10);
        assertThat(result.requests().getFirst().sharedReadNs()).isEqualTo(17 + 5);
        assertThat(result.requests().getFirst().overlapping()).isEqualTo(2);
        assertThat(result.requests().getLast().overlapping()).isZero();
    }

    @Test
    void aQueryCrossingTwoPostsContributesOnlyTheReadPortionInsideEach() {
        var report = match(requests, List.of(new Interval(1, 110, 220, 2)),
                List.of(new Span(120, 210, 2, Kind.MYSQL_READ), new Span(100, 250, 1, Kind.MYSQL_READ)));
        assertThat(report.queries()).hasSize(1);
        assertThat(report.requests()).extracting(RealtimeSelectProbe.Pair::sharedReadNs).containsExactly(30L, 10L);
    }

    @Test
    void distinguishesAnUnsampledRequestFromAConcurrentQueryWithoutSharedReads() {
        var report = match(requests, List.of(new Interval(1, 105, 140, 2), new Interval(2, 150, 200, 2)),
                List.of(new Span(110, 115, 2, Kind.MYSQL_READ), new Span(115, 120, 1, Kind.MYSQL_READ)));
        assertThat(report.requests()).extracting(RealtimeSelectProbe.Pair::overlapping).containsExactly(1, 0);
        assertThat(report.requests()).extracting(RealtimeSelectProbe.Pair::sharedReadNs).containsExactly(0L, 0L);
    }

    @Test
    void rejectsMissingReorderedOverlappingOrForeignThreadEvents() {
        var first = new Interval(1, 101, 110, 2);
        for (var other : List.of(new Interval(3, 120, 140, 2), new Interval(2, 107, 115, 2),
                new Interval(2, 110, 110, 2), new Interval(2, 115, 140, 3), first)) {
            assertThatThrownBy(() -> match(requests, List.of(first, other), List.of()))
                    .isInstanceOf(IllegalStateException.class);
        }
        assertThatThrownBy(() -> match(requests, List.of(new Interval(1, 101, 110, 1)), List.of()))
                .isInstanceOf(IllegalStateException.class);
    }

    @Test
    void disabledProbeHasNoSamplesAndAnOutOfWindowSeriesIsInvalid() {
        assertThat(match(requests, List.of(), List.of())).isNull();
        assertThatThrownBy(() -> match(requests, List.of(new Interval(1, 10, 100, 2)), List.of()))
                .isInstanceOf(IllegalStateException.class);
    }
}
