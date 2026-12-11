package dev.jinhyeon.notificationlab.campaign.prepared;

import dev.jinhyeon.notificationlab.campaign.prepared.PreparedCampaignBatches.FcmAcceptanceBacklog;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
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
    private static final FcmAcceptanceBacklog UNAVAILABLE = new FcmAcceptanceBacklog(Double.NaN, Double.NaN);
    private final PreparedCampaignBatches batches;
    private volatile FcmAcceptanceBacklog backlog = UNAVAILABLE;

    PreparedFcmAcceptanceMetrics(PreparedCampaignBatches batches, MeterRegistry registry) {
        this.batches = batches;
        Gauge.builder("notification.prepared.fcm.acceptance.unknown", this, metrics -> metrics.backlog.count())
                .description("Prepared FCM notifications with unconfirmed acceptance")
                .register(registry);
        Gauge.builder("notification.prepared.fcm.acceptance.unknown.oldest.wait.seconds", this,
                        metrics -> metrics.backlog.oldestWaitSeconds())
                .description("Seconds since the oldest unresolved FCM acceptance was first detected")
                .register(registry);
    }

    @Scheduled(fixedDelay = 5000)
    void refresh() {
        try {
            backlog = batches.fcmAcceptanceBacklog();
        } catch (DataAccessException unavailable) {
            backlog = UNAVAILABLE;
        }
    }
}
