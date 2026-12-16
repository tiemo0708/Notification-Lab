package dev.jinhyeon.notificationlab.provider;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

import java.util.List;
import org.junit.jupiter.api.Test;

class StandbyCampaignReadLoadTest {
    @Test
    void selectsTheAggregateRateByRepetitionAndLeavesZeroUnpaced() {
        String plan = "0,400,400,0";
        assertThat(StandbyCampaignReadLoad.rateFor(plan, 1, 4)).isZero();
        assertThat(StandbyCampaignReadLoad.rateFor(plan, 2, 4)).isEqualTo(400);
        assertThat(StandbyCampaignReadLoad.rateFor(plan, 3, 4)).isEqualTo(400);
        assertThat(StandbyCampaignReadLoad.rateFor(plan, 4, 4)).isZero();
    }

    @Test
    void rejectsAnInvalidLaterRateBeforeRunningTheFirstRound() {
        for (String plan : List.of("0,400,0", "0,0,0,0,0", "0,400,0,", "0,0,0,-1", "0,0,0,10",
                "0,0,0,10000", "0,0,0,x")) {
            assertThatIllegalArgumentException().isThrownBy(() -> StandbyCampaignReadLoad.rateFor(plan, 1, 4));
        }
    }

    @Test
    void eightReadersShareOneIntervalAndIdleTimeDoesNotAccumulateCredit() {
        var pacer = new StandbyCampaignReadLoad.Pacer(400);
        long tick = -10_000_000L;
        for (int reader = 0; reader < 8; reader++) {
            assertThat(pacer.delayOrGrant(tick)).isZero();
            assertThat(pacer.delayOrGrant(tick)).isEqualTo(2_500_000);
            assertThat(pacer.delayOrGrant(tick + 2_499_999)).isOne();
            tick += 2_500_000;
        }
        tick += 1_000_000_000;
        assertThat(pacer.delayOrGrant(tick)).isZero();
        assertThat(pacer.delayOrGrant(tick + 10)).isEqualTo(2_499_990);
    }

    @Test
    void requiresTheSameCeilingForFixedReadTrials() {
        assertThatIllegalArgumentException().isThrownBy(() ->
                new StandbyCampaignReadLoad(0, java.nio.file.Path.of("fixed.start")));
    }

    @Test
    void roundsUpFractionalGapsAndHandlesNanoTimeWrapping() {
        var pacer = new StandbyCampaignReadLoad.Pacer(300);
        long start = Long.MAX_VALUE - 100;
        assertThat(pacer.delayOrGrant(start)).isZero();
        assertThat(pacer.delayOrGrant(start + 3_333_333)).isOne();
        assertThat(pacer.delayOrGrant(start + 3_333_334)).isZero();
    }
}
