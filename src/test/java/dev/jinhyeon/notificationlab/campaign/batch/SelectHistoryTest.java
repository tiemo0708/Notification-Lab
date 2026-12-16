package dev.jinhyeon.notificationlab.campaign.batch;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.jinhyeon.notificationlab.campaign.batch.SelectHistory.Row;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import org.junit.jupiter.api.Test;

class SelectHistoryTest {
    private final String query = SelectHistory.tagged("app", 8);
    private final Row exact = new Row(1, 21, query, 250_000_000L);

    private final SelectHistory.Snapshot initial =
            new SelectHistory.Snapshot(10, new SelectHistory.Totals(3, 700, 9, 2, 0));

    @Test
    void excludesReaderSetupAndChecksTheActualNumberOfRowsReturned() {
        var end = new SelectHistory.Snapshot(10, new SelectHistory.Totals(5, 2700, 59, 26, 0));
        initial.verify(end, 2, 24);
        assertThat(end.totals().minus(initial.totals()))
                .isEqualTo(new SelectHistory.Totals(2, 2000, 50, 24, 0));
        assertThatThrownBy(() -> initial.verify(end, 1, 24)).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> initial.verify(end, 2, 16)).isInstanceOf(IllegalStateException.class);
    }

    @Test
    void rejectsReconnectedResetUntimedOrFailedSelectCounters() {
        for (var end : List.of(
                new SelectHistory.Snapshot(11, new SelectHistory.Totals(4, 900, 24, 10, 0)),
                new SelectHistory.Snapshot(10, new SelectHistory.Totals(4, 500, 24, 10, 0)),
                new SelectHistory.Snapshot(10, new SelectHistory.Totals(4, 900, 0, 10, 0)),
                new SelectHistory.Snapshot(10, new SelectHistory.Totals(4, 700, 24, 10, 0)),
                new SelectHistory.Snapshot(10, new SelectHistory.Totals(4, 900, 24, 10, 1)))) {
            assertThatThrownBy(() -> initial.verify(end, 1, 8)).isInstanceOf(IllegalStateException.class);
        }
    }

    @Test
    void separatesEachTaskFromCumulativeReaderCpuAndAllowsRepeatedTicks() {
        var counter = new SelectHistory.ReaderCpu();
        assertThat(counter.sample(500)).isZero();
        assertThat(counter.sample(500)).isZero();
        assertThat(counter.sample(540)).isEqualTo(40);
        long nextTask = counter.sample(550);
        assertThat(nextTask).isEqualTo(50);
        long after = counter.sample(570);
        assertThat(after - nextTask).isEqualTo(20);
        assertThat(after).isEqualTo(70);
    }

    @Test
    void refusesMissingOrDecreasingCpuTimeInsteadOfReportingZero() {
        var counter = new SelectHistory.ReaderCpu();
        assertThatThrownBy(() -> counter.sample(-1)).isInstanceOf(IllegalStateException.class);
        assertThat(counter.sample(123)).isZero();
        assertThatThrownBy(() -> counter.sample(122)).isInstanceOf(IllegalStateException.class);
    }

    @Test
    void refusesAnotherThreadEvenIfItsCounterIsLarger() throws InterruptedException {
        var counter = new SelectHistory.ReaderCpu();
        counter.sample(123);
        var next = new FutureTask<>(() -> counter.sample(999));
        Thread.ofPlatform().start(next).join();
        assertThatThrownBy(next::get).isInstanceOf(ExecutionException.class)
                .hasCauseInstanceOf(IllegalStateException.class);
    }

    @Test
    void matchesByThreadAndExactOrdinalRatherThanNearestTime() {
        var rows = List.of(new Row(1, 19, SelectHistory.tagged("app", 80), 1L), exact,
                new Row(1, 23, SelectHistory.tagged("test", 8), 20L));
        assertThat(SelectHistory.find(rows, 1, query, 20)).isEqualTo(exact);
        assertThat(SelectHistory.find(rows, 1, SelectHistory.tagged("app", 7), 0)).isNull();
    }

    @Test
    void rejectsWrongThreadReusedEventDuplicatesAndUntimedRows() {
        for (var row : List.of(new Row(2, 21, query, 5L), new Row(1, 20, query, 5L),
                new Row(1, 22, query, null), new Row(1, 22, query, 0L))) {
            assertThatThrownBy(() -> SelectHistory.find(List.of(row), 1, query, 20))
                    .isInstanceOf(IllegalStateException.class);
        }
        assertThatThrownBy(() -> SelectHistory.find(List.of(exact, exact), 1, query, 20))
                .isInstanceOf(IllegalStateException.class);
    }
}
