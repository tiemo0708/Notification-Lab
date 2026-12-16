package dev.jinhyeon.notificationlab.campaign.batch;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.jinhyeon.notificationlab.campaign.batch.DeliveryTiming.Part;
import org.junit.jupiter.api.Test;

class RealtimeAdmissionProcessTest {
    private RealtimeAdmissionProcess.Sample sample() {
        var sample = new RealtimeAdmissionProcess.Sample();
        sample.record(Part.ACQUIRE, 2, false);
        sample.record(Part.AUTOCOMMIT_STATE, 3, false);
        for (int i = 1; i <= 4; i++) sample.record(Part.EXECUTE, i, false);
        sample.record(Part.COMMIT, 40, false);
        sample.record(Part.RELEASE, 4, false);
        sample.record(Part.STORE_CALL, 70, false);
        return sample;
    }

    @Test
    void preservesStatementOrderAndDoesNotCountTheTransactionTwice() {
        assertThat(sample().line(12, 80)).isEqualTo("FCM_JDBC n=12 serverNs=80 storeNs=70 jdbcNs=59"
                + " acquireNs=2 commitNs=40 releaseNs=4 autoNs=3 sqlNs=1,2,3,4");
    }

    @Test
    void rejectsMissingOrAmbiguousTransactionBoundaries() {
        assertThatThrownBy(() -> new RealtimeAdmissionProcess.Sample().line(1, 80))
                .isInstanceOf(IllegalStateException.class);
        for (var part : new Part[]{Part.ROLLBACK, Part.ACQUIRE, Part.COMMIT, Part.EXECUTE}) {
            var extra = sample();
            extra.record(part, 1, false);
            assertThatThrownBy(() -> extra.line(1, 80)).isInstanceOf(IllegalStateException.class);
        }
        var failed = sample();
        failed.record(Part.PREPARE, 1, true);
        assertThatThrownBy(() -> failed.line(1, 80)).isInstanceOf(IllegalStateException.class);
    }

    @Test
    void rejectsMissingOrdinalOrTimesOutsideTheEnclosingScope() {
        assertThatThrownBy(() -> sample().line(-1, 80)).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> sample().line(1, 69)).isInstanceOf(IllegalStateException.class);
        var overlap = sample();
        overlap.record(Part.PREPARE, 12, false);
        assertThatThrownBy(() -> overlap.line(1, 80)).isInstanceOf(IllegalStateException.class);
    }
}
