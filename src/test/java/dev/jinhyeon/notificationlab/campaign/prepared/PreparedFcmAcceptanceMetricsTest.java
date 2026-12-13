package dev.jinhyeon.notificationlab.campaign.prepared;

import static org.assertj.core.api.Assertions.assertThat;

import dev.jinhyeon.notificationlab.campaign.prepared.PreparedCampaignBatches.FcmAcceptanceSnapshot;
import io.micrometer.core.instrument.MockClock;
import io.micrometer.core.instrument.simple.SimpleConfig;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Duration;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DataAccessResourceFailureException;

class PreparedFcmAcceptanceMetricsTest {
    @Test
    void missingFailedAndExpiredSamplesNeverLookLikeZeroOrKeepAnOldAlertAlive() {
        var clock = new MockClock();
        var source = new SampleSource();
        var registry = new SimpleMeterRegistry(SimpleConfig.DEFAULT, clock);
        try {
            var metrics = new PreparedFcmAcceptanceMetrics(source, registry);
            assertUnavailable(registry);
            source.next = new FcmAcceptanceSnapshot(2, 62, 5, 1);
            metrics.refresh();
            clock.add(Duration.ofSeconds(15));
            assertValues(registry, source.next);
            clock.add(Duration.ofMillis(1));
            assertUnavailable(registry);

            metrics.refresh();
            assertValues(registry, source.next);
            source.next = null;
            metrics.refresh();
            assertUnavailable(registry);
            source.next = new FcmAcceptanceSnapshot(0, 0, 5, 0);
            metrics.refresh();
            assertValues(registry, source.next);
        } finally {
            registry.close();
        }
    }

    private static void assertUnavailable(SimpleMeterRegistry registry) {
        assertThat(registry.getMeters()).hasSize(4);
        registry.getMeters().forEach(meter -> {
            assertThat(meter.getId().getTags()).isEmpty();
            assertThat(registry.get(meter.getId().getName()).gauge().value()).isNaN();
        });
    }

    private static void assertValues(SimpleMeterRegistry registry, FcmAcceptanceSnapshot expected) {
        String prefix = "notification.prepared.fcm.";
        assertThat(registry.get(prefix + "acceptance.unknown").gauge().value()).isEqualTo(expected.unresolved());
        assertThat(registry.get(prefix + "acceptance.unknown.oldest.wait.seconds").gauge().value())
                .isEqualTo(expected.oldestWaitSeconds());
        assertThat(registry.get(prefix + "quarantined").gauge().value()).isEqualTo(expected.quarantined());
        assertThat(registry.get(prefix + "quarantined.last.minute").gauge().value())
                .isEqualTo(expected.quarantinedLastMinute());
    }

    private static final class SampleSource extends PreparedCampaignBatches {
        FcmAcceptanceSnapshot next;

        SampleSource() { super(null, null); }

        @Override
        FcmAcceptanceSnapshot fcmAcceptanceSnapshot() {
            if (next == null) throw new DataAccessResourceFailureException("Synthetic read failure");
            return next;
        }
    }
}
