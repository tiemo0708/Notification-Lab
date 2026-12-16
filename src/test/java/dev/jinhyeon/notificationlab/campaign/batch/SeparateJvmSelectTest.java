package dev.jinhyeon.notificationlab.campaign.batch;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.jinhyeon.notificationlab.campaign.batch.RealtimeJvmObservation.Kind;
import dev.jinhyeon.notificationlab.campaign.batch.RealtimeJvmObservation.Span;
import dev.jinhyeon.notificationlab.campaign.batch.RealtimeJvmObservation.Window;
import dev.jinhyeon.notificationlab.campaign.batch.RealtimeSelectProbe.Interval;
import dev.jinhyeon.notificationlab.campaign.batch.SeparateJvmSelect.Bounds;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import org.junit.jupiter.api.Test;

class SeparateJvmSelectTest {
    private final TreeMap<Integer, Window> requests = new TreeMap<>(Map.of(1, new Window(100, 150, 7, 0)));
    private final List<Interval> queries = List.of(new Interval(1, 90, 130, -7));

    @Test
    void keepsEqualThreadIdsInDifferentJvmsSeparateAndUsesTheApplicationOrigin() {
        var result = SeparateJvmSelect.compare(requests, List.of(new Span(110, 145, 7, Kind.MYSQL_READ)),
                new TreeMap<>(Map.of(1, new Bounds(80, 165))), queries,
                List.of(new Span(104, 119, -7, Kind.MYSQL_READ), new Span(104, 130, -8, Kind.MYSQL_READ)));
        assertThat(result.client()).containsExactly(new SeparateJvmSelect.ClientWindow(1, -20, 65));
        assertThat(result.control().requests().getFirst().sharedReadNs()).isEqualTo(9);
        assertThat(result.control().queries().getFirst().startNs()).isEqualTo(-10);
    }

    @Test
    void rejectsUnpairedRequestsOrAClockMismatch() {
        for (var bounds : List.of(new Bounds(101, 155), new Bounds(95, 100))) {
            assertThatThrownBy(() -> SeparateJvmSelect.compare(requests, List.of(),
                    new TreeMap<>(Map.of(1, bounds)), queries, List.of())).isInstanceOf(IllegalStateException.class);
        }
        assertThatThrownBy(() -> SeparateJvmSelect.compare(requests, List.of(),
                new TreeMap<>(), queries, List.of())).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> SeparateJvmSelect.compare(requests, List.of(),
                new TreeMap<>(Map.of(1, new Bounds(80, 165))), List.of(), List.of()))
                .isInstanceOf(IllegalStateException.class);
    }
}
