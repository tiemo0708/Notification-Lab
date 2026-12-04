package dev.jinhyeon.notificationlab.worker;

import io.micrometer.core.instrument.Timer;
import java.util.List;
import java.util.UUID;
import java.util.function.IntPredicate;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Profile;
import org.springframework.dao.DataAccessException;
import org.springframework.stereotype.Component;
import org.springframework.transaction.CannotCreateTransactionException;

@Component
@Profile("campaign-flexible & !memory & !sync")
@ConditionalOnProperty(name = "app.traffic.lane", havingValue = "CAMPAIGN")
@ConditionalOnProperty(name = "app.provider.mode", havingValue = "HTTP")
@ConditionalOnProperty(name = "app.worker.campaign-precheck-batch-enabled", havingValue = "true")
@ConditionalOnProperty(name = "app.circuit-breaker.enabled", havingValue = "false", matchIfMissing = true)
class CampaignPermitPrecheck {
    static final int MAX_TARGETS = 5;
    private final WorkerStore store;

    CampaignPermitPrecheck(WorkerStore store) {
        this.store = store;
    }

    // The caller visits indices in order. A redelivery starts with a new window.
    IntPredicate forChunk(UUID eventId, List<WorkerStore.ChunkTarget> targets, Timer timer) {
        return new IntPredicate() {
            private int end;
            private boolean allNeedPermit;

            @Override
            public boolean test(int index) {
                if (index >= end) {
                    end = Math.min(index + MAX_TARGETS, targets.size());
                    var group = targets.subList(index, end);
                    try {
                        allNeedPermit = timer.record(() -> store.campaignTargetsNeedPermits(eventId, group));
                    } catch (DataAccessException | CannotCreateTransactionException failure) {
                        if (WorkerDatabaseUnavailable.isConnectionFailure(failure)) throw new WorkerDatabaseUnavailable();
                        throw failure;
                    }
                }
                return allNeedPermit;
            }
        };
    }
}
