package dev.jinhyeon.notificationlab.campaign.prepared;

import dev.jinhyeon.notificationlab.campaign.prepared.PreparedCampaignBatches.Key;
import java.util.List;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.event.EventListener;
import org.springframework.core.NestedExceptionUtils;
import org.springframework.dao.DataAccessException;
import org.springframework.kafka.event.ConsumerStoppedEvent;
import org.springframework.kafka.listener.CommonContainerStoppingErrorHandler;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.scheduling.annotation.Scheduled;

/** Retains the uncommitted record while awaiting a receipt or a scheduled mock retry. */
final class PreparedFcmAcceptancePause {
    private static final Logger log = LoggerFactory.getLogger(PreparedFcmAcceptancePause.class);
    private static final int CHECK_DELAY_MS = 2_000;
    private final PreparedCampaignBatches batches;
    private volatile Waiting waiting;

    private record Waiting(MessageListenerContainer container, Key key) { }

    static final class AwaitingFcm extends RuntimeException {
        private final Key key;

        private AwaitingFcm(Key key, String reason) {
            super(reason);
            this.key = key;
        }

        static AwaitingFcm receipt(Key key) {
            return new AwaitingFcm(key, "Prepared FCM lab is waiting for a confirmed receipt");
        }

        static AwaitingFcm retry(Key key) {
            return new AwaitingFcm(key, "Prepared FCM lab is waiting for a scheduled mock retry");
        }
    }

    PreparedFcmAcceptancePause(PreparedCampaignBatches batches) {
        this.batches = batches;
    }

    CommonContainerStoppingErrorHandler errorHandler() {
        return new CommonContainerStoppingErrorHandler() {
            @Override
            public boolean seeksAfterHandling() { return false; }

            @Override
            public boolean isAckAfterHandle() { return false; }

            @Override
            public boolean handleOne(Exception failure, ConsumerRecord<?, ?> record, Consumer<?, ?> consumer,
                                     MessageListenerContainer container) {
                if (NestedExceptionUtils.getMostSpecificCause(failure) instanceof AwaitingFcm pending) {
                    pause(container, pending);
                } else {
                    super.handleRemaining(failure, List.of(record), consumer, container);
                }
                return false; // Spring retains the failed record and any following records from this poll.
            }
        };
    }

    private synchronized void pause(MessageListenerContainer container, AwaitingFcm pending) {
        container.pause();
        waiting = new Waiting(container, pending.key);
        log.warn(pending.getMessage());
    }

    @Scheduled(fixedDelay = CHECK_DELAY_MS)
    void resumeWhenReady() {
        var current = waiting;
        if (current == null) return;
        try {
            if (batches.canResumeFcm(current.key())) resume(current);
        } catch (DataAccessException unavailable) {
            // Keep the pending offset until MySQL confirms the state.
        }
    }

    private synchronized void resume(Waiting current) {
        if (waiting != current) return;
        waiting = null;
        current.container().resume();
    }

    @EventListener
    synchronized void consumerStopped(ConsumerStoppedEvent event) {
        var current = waiting;
        if (current != null && event.getContainer(MessageListenerContainer.class) == current.container()) {
            resume(current); // Clear the container's pause flag for a later explicit start.
        }
    }
}
