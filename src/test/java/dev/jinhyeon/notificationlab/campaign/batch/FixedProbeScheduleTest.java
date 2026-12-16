package dev.jinhyeon.notificationlab.campaign.batch;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

import java.util.stream.LongStream;
import org.junit.jupiter.api.Test;

class FixedProbeScheduleTest {
    @Test
    void usesTheOriginalDeadlineAfterLatePermitsAndNanoTimeWrap() {
        long start = Long.MAX_VALUE - 7;
        assertThat(FixedProbeSchedule.delay(start, start, 0, 10)).isZero();
        assertThat(FixedProbeSchedule.delay(start + 14, start, 1, 10)).isZero();
        assertThat(FixedProbeSchedule.delay(start + 14, start, 2, 10)).isEqualTo(6);
    }

    @Test
    void aLongRoundTripDoesNotAddAnExtraTenMillisecondsToTheDeadline() {
        assertThat(FixedProbeSchedule.queryDelay(0, 0, 0, 0)).isZero();
        assertThat(FixedProbeSchedule.queryDelay(4_000_000, 0, 1, 0)).isEqualTo(8_500_000);
        assertThat(FixedProbeSchedule.queryDelay(14_000_000, 0, 1, 0)).isZero();
        // The following slot has already elapsed, but the shared ceiling still applies.
        assertThat(FixedProbeSchedule.queryDelay(27_000_000, 0, 2, 24_000_000)).isEqualTo(7_000_000);
    }

    @Test
    void bothBudgetsCoverTheSameWindowAndExposeAnySpill() {
        for (int count : new int[] {FixedProbeSchedule.GETS, FixedProbeSchedule.SELECTS}) {
            long period = count == FixedProbeSchedule.GETS ? FixedProbeSchedule.GET_STEP_NS
                    : FixedProbeSchedule.SELECT_STEP_NS;
            long[] starts = LongStream.range(0, count).map(i -> i * period).toArray();
            var result = FixedProbeSchedule.timing(starts, period);
            assertThat(result.count()).isEqualTo(count);
            assertThat(result.p95LateUs()).isZero();
            assertThat(result.lastStartUs()).isEqualTo(110_000_000L - period / 1000);
            assertThat(result.startsPerTenSeconds()).hasSize(12).endsWith(count / 11, 0);
            starts[count - 1] += period;
            var late = FixedProbeSchedule.timing(starts, period);
            assertThat(late.maxLateUs()).isEqualTo(period / 1000);
            assertThat(late.startsPerTenSeconds()).endsWith(count / 11 - 1, 1);
        }
    }

    @Test
    void preventsAnUnfilledPermitArrayFromBeingReportedAsComplete() {
        assertThatIllegalArgumentException().isThrownBy(() ->
                FixedProbeSchedule.timing(new long[] {0, 10, 0}, 10));
    }
}
