package dev.jinhyeon.notificationlab.worker;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import dev.jinhyeon.notificationlab.campaign.CampaignChunk;
import dev.jinhyeon.notificationlab.config.WorkerProperties;
import dev.jinhyeon.notificationlab.notification.Notification;
import dev.jinhyeon.notificationlab.notification.NotificationService;
import dev.jinhyeon.notificationlab.notification.NotificationStatus;
import dev.jinhyeon.notificationlab.provider.PushProvider;
import dev.jinhyeon.notificationlab.provider.PushResult;
import io.micrometer.core.instrument.Timer;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.Test;

public class CampaignHttpCallsCheck {
    @Test
    public void twoListenersShareOneJvmLimit() throws Exception {
        var started = new CountDownLatch(3);
        var release = new CountDownLatch(1);
        var completions = new AtomicInteger();
        Supplier<Integer> send = () -> {
            started.countDown();
            waitFor(release);
            return 1;
        };
        try (var calls = new CampaignHttpCalls(3); var a = calls.openBatch(); var b = calls.openBatch()) {
            try {
                for (var batch : List.of(a, b)) {
                    batch.enqueue(() -> { }, send, completions::addAndGet);
                    batch.enqueue(() -> { }, send, completions::addAndGet);
                }
                waitFor(started);
                assertEquals(3, calls.snapshot().get("active"));
                assertEquals(1, calls.snapshot().get("queued"));
            } finally {
                release.countDown();
            }
        }
        assertEquals(4, completions.get());
    }

    @Test
    public void listenerWaitsForTheEarlierSendAndPersistsTheLaterRetry() throws Exception {
        verifyListener(false);
    }

    @Test
    public void aFailedRetryCommitStillDrainsTheSiblingAndEscapesTheListener() throws Exception {
        verifyListener(true);
    }

    @Test
    public void aFailedCallbackDoesNotSkipALaterSubmittedResult() {
        var saved = new ArrayList<Integer>();
        var failedCommit = new IllegalStateException("synthetic result error");
        try (var calls = new CampaignHttpCalls(2)) {
            var pending = calls.openBatch();
            pending.enqueue(() -> { }, () -> 1, value -> { throw failedCommit; });
            pending.enqueue(() -> { }, () -> 2, saved::add);
            assertSame(failedCommit, assertThrows(IllegalStateException.class, pending::close));
            assertEquals(List.of(2), saved);
            assertEquals(2L, calls.snapshot().get("finished"));
        }
    }

    private static void verifyListener(boolean failRetryCommit) throws Exception {
        var receiver = new TestStore(failRetryCommit);
        var batch = new ReceiptBatch();
        var releaseFirst = new CountDownLatch(1);
        var secondReplied = new CountDownLatch(1);
        PushProvider provider = request -> {
            if (request.notificationId().equals(receiver.first.notificationId())) {
                waitFor(releaseFirst);
                return new PushResult(PushResult.Outcome.ACCEPTED, "synthetic-accepted", null);
            }
            secondReplied.countDown();
            return new PushResult(PushResult.Outcome.RETRYABLE_FAILURE, null, "HTTP_UNKNOWN_TIMEOUT");
        };
        var metrics = new SimpleMeterRegistry();
        var service = new NotificationService(null, provider, Clock.systemUTC(), metrics);
        var admission = new WorkerAdmission(new WorkerProperties(2, 2, 0, 100), metrics);
        var quota = new WorkerQuota(null, 100, metrics);
        var mapper = new ObjectMapper();
        var worker = new NotificationWorker(receiver, service, mapper, metrics, admission, quota, null,
                Optional.empty(), Optional.of(() -> batch), Optional.of(new CampaignClaimBatches(receiver, metrics)), 60_000);
        var chunk = new CampaignChunk(UUID.randomUUID(), 1, 2);
        var message = new ConsumerRecord<>("test.campaign", 0, 0, chunk.eventId().toString(),
                mapper.writeValueAsString(Map.of("schemaVersion", 1, "eventId", chunk.eventId(),
                        "eventType", CampaignChunk.EVENT_TYPE, "campaignId", chunk.campaignId(),
                        "firstOrdinal", chunk.firstOrdinal(), "targetCount", chunk.targetCount())));
        try (var calls = new CampaignHttpCalls(2); var listeners = Executors.newSingleThreadExecutor()) {
            worker.setCampaignHttpCalls(calls);
            var outcome = listeners.submit(() -> worker.receive(message));
            try {
                waitFor(secondReplied);
                assertFalse("Listener returned before the earlier provider result", outcome.isDone());
            } finally {
                releaseFirst.countDown();
            }
            if (failRetryCommit) {
                var failure = assertThrows(ExecutionException.class, () -> outcome.get(5, TimeUnit.SECONDS));
                assertEquals("Notification processing failed; offset must remain uncommitted",
                        failure.getCause().getMessage());
                assertTrue(receiver.retries.isEmpty());
            } else {
                outcome.get(5, TimeUnit.SECONDS);
                assertEquals(List.of(receiver.second.notificationId()), receiver.retries);
            }
            assertEquals(1, receiver.retryWrites);
            assertEquals(List.of(receiver.first.notificationId()), batch.committed);
            assertEquals(2L, calls.snapshot().get("finished"));
            assertEquals(0, calls.snapshot().get("active"));
        }
    }

    private static void waitFor(CountDownLatch latch) {
        try {
            assertTrue("Expected work to reach the latch", latch.await(5, TimeUnit.SECONDS));
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new AssertionError(interrupted);
        }
    }

    private static final class TestStore extends WorkerStore {
        private final Notification first = notification("one");
        private final Notification second = notification("two");
        private final boolean failRetryCommit;
        private final List<UUID> retries = new ArrayList<>();
        private int retryWrites;

        private TestStore(boolean failRetryCommit) {
            super(null, null, null, null, false, false, false);
            this.failRetryCommit = failRetryCommit;
        }

        @Override
        public List<ChunkTarget> campaignTargets(CampaignChunk chunk) {
            return List.of(new ChunkTarget(1, first.notificationId(), UUID.randomUUID(), true),
                    new ChunkTarget(2, second.notificationId(), UUID.randomUUID(), true));
        }

        @Override
        public Optional<Claim> claim(UUID id, UUID event, String token, UUID task, boolean permitted, boolean grouped) {
            return Optional.of(new Claim(find(id), Disposition.NEEDS_PERMIT));
        }

        @Override
        public List<Optional<Claim>> claimCampaignBatch(UUID event, List<CampaignClaimRequest> requests) {
            return requests.stream().map(request -> Optional.of(new Claim(find(request.notificationId()), Disposition.SEND))).toList();
        }

        @Override
        public boolean complete(Notification result, String token) {
            assertEquals(NotificationStatus.RETRYABLE_FAILURE, result.status());
            retryWrites++;
            if (failRetryCommit) throw new IllegalStateException("synthetic commit failure");
            retries.add(result.notificationId());
            return true;
        }

        private Notification find(UUID id) {
            return first.notificationId().equals(id) ? first : second;
        }

        private static Notification notification(String syntheticRecipient) {
            return new Notification(UUID.randomUUID(), syntheticRecipient, "campaign", "synthetic",
                    NotificationStatus.PROCESSING, null, null, Instant.EPOCH, null);
        }
    }

    private static final class ReceiptBatch implements CampaignCompletionBatch {
        private final List<UUID> pending = new ArrayList<>();
        private final List<UUID> committed = new ArrayList<>();

        @Override
        public void check() { }

        @Override
        public void accepted(Notification result, String token, Timer.Sample processing) {
            pending.add(result.notificationId());
        }

        @Override
        public void close() {
            committed.addAll(pending);
        }
    }
}
