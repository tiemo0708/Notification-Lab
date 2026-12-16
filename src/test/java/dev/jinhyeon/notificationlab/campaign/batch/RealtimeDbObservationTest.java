package dev.jinhyeon.notificationlab.campaign.batch;

import static dev.jinhyeon.notificationlab.campaign.batch.RealtimeDbObservation.admission;
import static dev.jinhyeon.notificationlab.campaign.batch.RealtimeDbObservation.autoCommit;
import static org.assertj.core.api.Assertions.assertThat;

import dev.jinhyeon.notificationlab.campaign.batch.RealtimeDbObservation.AutoCommit;
import dev.jinhyeon.notificationlab.campaign.batch.RealtimeDbObservation.Statement;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

class RealtimeDbObservationTest {
    private static List<Statement> transaction(long first) {
        return transaction(first, true);
    }

    private static List<Statement> transaction(long first, boolean tagged) {
        var result = new ArrayList<Statement>();
        for (String name : List.of("insert", "update", "insert", "insert", "commit")) {
            result.add(new Statement(1, first, first + 4, name, 100, tagged && !name.equals("commit")));
            first += 5;
        }
        return result;
    }

    @Test
    void acceptsOnlyTheNewAdmissionWhenThePoolReusesAConnection() {
        var history = transaction(1);
        var next = transaction(30);
        history.addAll(next);
        assertThat(admission(history, 0)).isEmpty();
        assertThat(admission(history, 25)).containsExactlyElementsOf(next);
        assertThat(admission(history, 54)).isEmpty();
    }

    @Test
    void rejectsIncompleteWrongThreadOverlappingAndUntimedStatements() {
        assertThat(admission(transaction(1).subList(0, 4), 0)).isEmpty();
        for (var invalid : List.of(new Statement(2, 6, 10, "update", 1, true), new Statement(1, 5, 10, "update", 1, true),
                new Statement(1, 6, 10, "update", 0, true), new Statement(1, 6, 10, "select", 1, true))) {
            var history = transaction(1);
            history.set(1, invalid);
            assertThat(admission(history, 0)).isEmpty();
        }
    }

    @Test
    void delayedReaderCanStillPickTheFirstRequestAfterASecondCommit() {
        var history = transaction(1);
        history.addAll(transaction(30, false));
        assertThat(admission(history, 0)).containsExactlyElementsOf(transaction(1));
    }

    @Test
    void nextRequestStillMatchesWhenThePreviousSampleWasMissing() {
        var history = transaction(1, false);
        history.addAll(transaction(30));
        assertThat(admission(history, 0)).containsExactlyElementsOf(transaction(30));
    }

    @Test
    void neverSubstitutesANewerTransactionForAnEvictedRequest() {
        var history = transaction(1).subList(1, 5);
        history.addAll(transaction(30, false));
        assertThat(admission(history, 0)).isEmpty();
        assertThat(admission(List.of(), 0)).isEmpty();
    }

    @Test
    void rejectsMixedMarkersAndUnexpectedTaggedCommit() {
        for (int i = 0; i < 5; i++) {
            var history = transaction(1);
            var s = history.get(i);
            history.set(i, new Statement(s.thread(), s.id(), s.end(), s.kind(), s.ps(), !s.tagged()));
            assertThat(admission(history, 0)).isEmpty();
        }
    }

    private static List<Statement> withTransitions(long first, boolean tagged) {
        var rows = new ArrayList<Statement>();
        rows.add(new Statement(1, first, first + 4, "auto_off", first * 10, false));
        rows.addAll(transaction(first + 5, tagged));
        rows.add(new Statement(1, first + 30, first + 34, "auto_on", first * 10 + 1, false));
        return rows;
    }

    @Test
    void pairsBothTransitionsWithTheRightRequestWhenTheReaderIsLate() {
        for (boolean first : List.of(true, false)) {
            var rows = withTransitions(1, first);
            rows.addAll(withTransitions(36, !first));
            assertThat(autoCommit(rows, admission(rows, 0), 0))
                    .isEqualTo(first ? new AutoCommit(10L, 11L) : new AutoCommit(360L, 361L));
        }
    }

    @Test
    void distinguishesAnEvictedDisableFromAnUnobservedRestore() {
        var rows = withTransitions(1, true);
        var beforeRestore = rows.subList(0, 6);
        var afterEviction = rows.subList(1, 7);
        assertThat(autoCommit(beforeRestore, admission(beforeRestore, 0), 0)).isEqualTo(new AutoCommit(10L, null));
        assertThat(autoCommit(afterEviction, admission(afterEviction, 0), 0)).isEqualTo(new AutoCommit(null, 11L));
        assertThat(autoCommit(rows, admission(rows, 5), 5)).isEqualTo(new AutoCommit(null, 11L));
    }

    @Test
    void ignoresOtherSessionSettingsOrOutOfOrderTransitionsWithoutSearchingFurther() {
        var rows = withTransitions(1, true);
        rows.add(1, new Statement(1, 5, 5, "set_option", 1, false));
        rows.add(7, new Statement(1, 31, 31, "auto_off", 2, false));
        assertThat(autoCommit(rows, admission(rows, 0), 0)).isEqualTo(new AutoCommit(null, null));
    }

    @Test
    void neverPairsTransitionsWithAmbiguousOrMissingWrites() {
        var rows = withTransitions(1, true);
        rows.addAll(withTransitions(36, true));
        assertThat(autoCommit(rows, admission(rows, 0), 0)).isEqualTo(new AutoCommit(null, null));
        assertThat(autoCommit(List.of(), List.of(), 0)).isEqualTo(new AutoCommit(null, null));
    }

    @Test
    void rejectsWrongThreadOverlappingOrUntimedTransitions() {
        var rows = withTransitions(1, true);
        rows.set(0, new Statement(2, 1, 5, "auto_off", 10, false));
        rows.set(6, new Statement(1, 30, 34, "auto_on", 11, false));
        assertThat(autoCommit(rows, admission(rows, 0), 0)).isEqualTo(new AutoCommit(null, null));
        rows.set(0, new Statement(1, 1, 6, "auto_off", 10, false));
        rows.set(6, new Statement(1, 31, 35, "auto_on", 0, false));
        assertThat(autoCommit(rows, admission(rows, 0), 0)).isEqualTo(new AutoCommit(null, null));
    }

    @Test
    void keepsOnlyWaitsFullyInsideTheirStatement() {
        var commit = transaction(1).getLast();
        assertThat(commit.includes(22, 25)).isTrue();
        assertThat(commit.includes(20, 23)).isFalse();
        assertThat(commit.includes(21, 23)).isFalse();
        assertThat(commit.includes(23, 26)).isFalse();
        assertThat(commit.includes(23, 0)).isFalse();
    }
}
