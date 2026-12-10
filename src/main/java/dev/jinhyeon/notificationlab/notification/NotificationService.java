package dev.jinhyeon.notificationlab.notification;

import dev.jinhyeon.notificationlab.provider.HttpPushProvider;
import dev.jinhyeon.notificationlab.provider.PushProvider;
import dev.jinhyeon.notificationlab.provider.PushRequest;
import dev.jinhyeon.notificationlab.provider.PushResult;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import java.time.Clock;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

@Service
public class NotificationService {
    private static final Logger log = LoggerFactory.getLogger(NotificationService.class);
    private final NotificationStore store;
    private final PushProvider provider;
    private final Clock clock;
    private final MeterRegistry registry;

    public NotificationService(NotificationStore store, PushProvider provider,
                               Clock clock, MeterRegistry registry) {
        this.store = store;
        this.provider = provider;
        this.clock = clock;
        this.registry = registry;
    }

    // Each store write commits separately. Never hold a DB transaction across the provider call.
    @Transactional(propagation = Propagation.NOT_SUPPORTED)
    public Notification send(NotificationRequest request) {
        var notification = new Notification(UUID.randomUUID(), request.recipientId(), request.title(),
                request.body(), NotificationStatus.PROCESSING, null, null, clock.instant(), null);
        // Persist PROCESSING before calling the provider (reserve capacity in the memory profile).
        store.create(notification);
        Timer.Sample sample = Timer.start(registry);
        Notification completed = attempt(notification);
        store.update(completed);
        recordCompletion(completed, sample);
        return completed;
    }

    public Notification attempt(Notification notification) {
        registry.counter("notification.provider.attempts").increment();
        try {
            return completed(notification, provider.send(request(notification)));
        } catch (RuntimeException exception) {
            // Do not log payload, recipient, tokens or exception messages that may contain them.
            log.warn("Provider attempt failed: notificationId={}, exceptionType={}",
                    notification.notificationId(), exception.getClass().getSimpleName());
            return notification.completed(NotificationStatus.INTERNAL_FAILURE,
                    null, "INTERNAL_PROVIDER_ERROR", clock.instant());
        }
    }

    public List<Notification> attemptHttpMockBatch(List<Notification> notifications) {
        if (!(provider instanceof HttpPushProvider http)) throw new IllegalStateException("Batch requires the HTTP Mock provider");
        if (notifications.isEmpty() || notifications.size() > HttpPushProvider.MAX_BATCH_ITEMS) {
            throw new IllegalArgumentException("Invalid HTTP Mock batch size");
        }
        registry.counter("notification.provider.attempts").increment(notifications.size());
        List<PushResult> results;
        try {
            results = http.sendBatch(notifications.stream().map(NotificationService::request).toList());
        } catch (RuntimeException failure) {
            log.warn("Mock batch attempt failed: exceptionType={}", failure.getClass().getSimpleName());
            results = Collections.nCopies(notifications.size(), new PushResult(
                    PushResult.Outcome.RETRYABLE_FAILURE, null, "HTTP_UNKNOWN_BATCH"));
        }
        var completed = new ArrayList<Notification>(results.size());
        for (int i = 0; i < results.size(); i++) completed.add(completed(notifications.get(i), results.get(i)));
        return completed;
    }

    private static PushRequest request(Notification notification) {
        return new PushRequest(notification.notificationId(), notification.recipientId(), notification.title(), notification.body());
    }

    private Notification completed(Notification notification, PushResult result) {
        var status = switch (result.outcome()) {
            case ACCEPTED -> NotificationStatus.PROVIDER_ACCEPTED;
            case RETRYABLE_FAILURE -> NotificationStatus.RETRYABLE_FAILURE;
            case PERMANENT_FAILURE -> NotificationStatus.PERMANENT_FAILURE;
        };
        return notification.completed(status, result.providerMessageId(), result.errorCode(), clock.instant());
    }

    public void recordCompletion(Notification completed, Timer.Sample sample) {
        String status = completed.status().name();
        registry.counter("notification.completed", "status", status).increment();
        sample.stop(Timer.builder("notification.processing")
                .tag("status", status).publishPercentileHistogram().register(registry));
    }

    public Notification get(UUID id) {
        return store.find(id).orElseThrow(() -> new NotificationNotFoundException(id));
    }
}
