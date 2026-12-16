package dev.jinhyeon.notificationlab.worker;

import io.micrometer.core.instrument.MeterRegistry;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;
import org.springframework.transaction.CannotCreateTransactionException;

/** Opt-in for grouped campaign events on the idempotent HTTP Mock path. */
@Component
@Profile("campaign-flexible & !memory & !sync")
@ConditionalOnProperty(name = "app.traffic.lane", havingValue = "CAMPAIGN")
@ConditionalOnProperty(name = "app.provider.mode", havingValue = "HTTP")
@ConditionalOnProperty(name = "app.worker.campaign-claim-batch-enabled", havingValue = "true")
@ConditionalOnProperty(name = "app.circuit-breaker.enabled", havingValue = "false", matchIfMissing = true)
class CampaignClaimBatches {
    private final WorkerStore store;
    private final MeterRegistry registry;

    CampaignClaimBatches(WorkerStore store, MeterRegistry registry) {
        this.store = store;
        this.registry = registry;
    }

    List<Optional<WorkerStore.Claim>> claim(UUID eventId, List<WorkerStore.CampaignClaimRequest> requests) {
        try {
            var claims = store.claimCampaignBatch(eventId, requests);
            registry.counter("notification.worker.campaign.claim.commits", "size", Integer.toString(requests.size())).increment();
            return claims;
        } catch (CannotCreateTransactionException failure) {
            if (WorkerDatabaseUnavailable.isConnectionFailure(failure)) throw new WorkerDatabaseUnavailable();
            throw failure;
        }
    }
}
