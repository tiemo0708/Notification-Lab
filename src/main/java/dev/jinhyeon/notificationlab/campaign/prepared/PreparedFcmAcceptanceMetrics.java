package dev.jinhyeon.notificationlab.campaign.prepared;

import dev.jinhyeon.notificationlab.campaign.prepared.PreparedCampaignBatches.FcmAcceptanceSnapshot;
import io.micrometer.core.instrument.Clock;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import java.util.concurrent.TimeUnit;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Profile;
import org.springframework.dao.DataAccessException;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
@Profile("!memory & !sync")
@ConditionalOnProperty(name = "app.traffic.lane", havingValue = "CAMPAIGN")
@ConditionalOnProperty(name = "app.campaign.prepared.enabled", havingValue = "true")
final class PreparedFcmAcceptanceMetrics {
    private static final FcmAcceptanceSnapshot UNAVAILABLE =
            new FcmAcceptanceSnapshot(Double.NaN, Double.NaN, Double.NaN, Double.NaN);
    private static final long MAX_AGE_NANOS = TimeUnit.SECONDS.toNanos(15);
    private final PreparedCampaignBatches batches;
    private final Clock clock;
    private volatile Sample latest;

    private record Sample(FcmAcceptanceSnapshot values, long startedAtNanos) { }

    PreparedFcmAcceptanceMetrics(PreparedCampaignBatches batches, MeterRegistry registry) {
        this.batches = batches;
        this.clock = registry.config().clock();
        Gauge.builder("notification.prepared.fcm.acceptance.unknown", this, metrics -> metrics.snapshot().unresolved())
                .description("Prepared FCM notifications with unconfirmed acceptance")
                .register(registry);
        Gauge.builder("notification.prepared.fcm.acceptance.unknown.oldest.wait.seconds", this,
                        metrics -> metrics.snapshot().oldestWaitSeconds())
                .description("Seconds since the oldest unresolved FCM acceptance was first detected")
                .register(registry);
        Gauge.builder("notification.prepared.fcm.quarantined", this, metrics -> metrics.snapshot().quarantined())
                .description("Prepared FCM notifications currently quarantined")
                .register(registry);
        Gauge.builder("notification.prepared.fcm.quarantined.last.minute", this,
                        metrics -> metrics.snapshot().quarantinedLastMinute())
                .description("Prepared FCM notifications first quarantined in the last 60 seconds")
                .register(registry);
    }

    private FcmAcceptanceSnapshot snapshot() {
        Sample sample = latest;
        if (sample == null || clock.monotonicTime() - sample.startedAtNanos() > MAX_AGE_NANOS) return UNAVAILABLE;
        return sample.values();
    }

    @Scheduled(fixedDelay = 5000)
    void refresh() {
        long startedAt = clock.monotonicTime();
        try {
            latest = new Sample(batches.fcmAcceptanceSnapshot(), startedAt);
        } catch (DataAccessException unavailable) {
            latest = null;
        }
    }
}
