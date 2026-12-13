package dev.jinhyeon.notificationlab.provider;

import java.time.Duration;
import java.time.Instant;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class FcmRetryPolicyTest {
    private static final Instant NOW = Instant.parse("2026-12-12T05:00:00.600Z");

    @Test
    void respectsQuotaMinimumAndSecondsOrHttpDateFromTheServer() {
        assertThat(FcmRetryPolicy.delay(429, 1, null, NOW)).isEqualTo(Duration.ofMinutes(1));
        assertThat(FcmRetryPolicy.delay(429, 1, "invalid", NOW)).isEqualTo(Duration.ofMinutes(1));
        assertThat(FcmRetryPolicy.delay(429, 1, " 95 ", NOW)).isEqualTo(Duration.ofSeconds(95));
        assertThat(FcmRetryPolicy.delay(429, 1, "Sat, 12 Dec 2026 05:01:35 GMT", NOW))
                .isEqualTo(Duration.ofSeconds(95));
        assertThat(FcmRetryPolicy.delay(429, 2, "30", NOW)).isEqualTo(Duration.ofMinutes(2));
    }

    @Test
    void unavailableBacksOffExponentiallyWithPositiveOrZeroJitterAndHonorsRetryAfter() {
        for (int sample = 0; sample < 50; sample++) {
            assertThat(FcmRetryPolicy.delay(503, 1, null, NOW).toMillis()).isBetween(10_000L, 12_000L);
            assertThat(FcmRetryPolicy.delay(503, 2, null, NOW).toMillis()).isBetween(20_000L, 24_000L);
            assertThat(FcmRetryPolicy.delay(503, 1, "60", NOW).toMillis()).isBetween(60_000L, 62_000L);
        }
    }

    @Test
    void neverRetriesOutsideTheAttemptAndDelayBudgets() {
        for (int status : new int[] {429, 503}) {
            assertThat(FcmRetryPolicy.delay(status, 3, "1", NOW)).isEqualTo(Duration.ZERO);
            assertThat(FcmRetryPolicy.delay(status, 1, "3601", NOW)).isEqualTo(Duration.ZERO);
            assertThat(FcmRetryPolicy.delay(status, 1, "99999999999999999999999999", NOW)).isEqualTo(Duration.ZERO);
        }
        assertThat(FcmRetryPolicy.delay(400, 1, "60", NOW)).isEqualTo(Duration.ZERO);
        assertThat(FcmRetryPolicy.delay(408, 1, "60", NOW)).isEqualTo(Duration.ZERO);
    }
}
