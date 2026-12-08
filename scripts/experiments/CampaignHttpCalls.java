package dev.jinhyeon.notificationlab.worker;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.function.Supplier;

/** Shared by the two campaign listeners in one experimental worker JVM. */
public final class CampaignHttpCalls implements AutoCloseable {
    public static final String LIMIT_PROPERTY = "campaign.delivery.workerHttpLimit";
    private static final int QUEUE_LIMIT = 2 * WorkerStore.MAX_CAMPAIGN_CLAIMS;
    private final ThreadPoolExecutor executor;
    private final long[] startsByConcurrency;
    private int active;
    private long finished;

    public CampaignHttpCalls(int limit) {
        if (limit != 2 && limit != 3) throw new IllegalArgumentException("Expected two or three HTTP slots");
        startsByConcurrency = new long[limit];
        executor = new ThreadPoolExecutor(limit, limit, 0, TimeUnit.MILLISECONDS,
                new ArrayBlockingQueue<>(QUEUE_LIMIT),
                Thread.ofPlatform().daemon().name("campaign-http-", 0).factory());
    }

    <T> T call(Runnable beforeSend, Supplier<T> send) {
        return await(submit(beforeSend, send));
    }

    Batch openBatch() {
        return new Batch();
    }

    private <T> CompletableFuture<T> submit(Runnable beforeSend, Supplier<T> send) {
        return CompletableFuture.supplyAsync(() -> {
            beforeSend.run();
            synchronized (this) {
                startsByConcurrency[active]++;
                active++;
            }
            try {
                return send.get();
            } finally {
                synchronized (this) {
                    active--;
                    finished++;
                }
            }
        }, executor);
    }

    private static <T> T await(CompletableFuture<T> future) {
        try {
            return future.join();
        } catch (CompletionException problem) {
            throw propagate(problem.getCause());
        }
    }

    private static RuntimeException propagate(Throwable problem) {
        if (problem instanceof RuntimeException runtime) return runtime;
        if (problem instanceof Error error) throw error;
        return new IllegalStateException("Campaign HTTP processing failed", problem);
    }

    public synchronized Map<String, Object> snapshot() {
        return Map.of("limit", startsByConcurrency.length, "queueLimit", QUEUE_LIMIT,
                "active", active, "queued", executor.getQueue().size(),
                "startsByConcurrency", startsByConcurrency.clone(), "finished", finished);
    }

    /** Only the listener applies results. It drains every submitted call before it can return. */
    final class Batch implements AutoCloseable {
        private final List<Runnable> completions = new ArrayList<>(WorkerStore.MAX_CAMPAIGN_CLAIMS);

        <T> void enqueue(Runnable beforeSend, Supplier<T> send, Consumer<T> complete) {
            if (completions.size() == WorkerStore.MAX_CAMPAIGN_CLAIMS) {
                throw new IllegalStateException("Campaign HTTP batch is full");
            }
            var result = submit(beforeSend, send);
            completions.add(() -> complete.accept(await(result)));
        }

        @Override
        public void close() {
            Throwable failure = null;
            for (var completion : completions) {
                try {
                    completion.run();
                } catch (RuntimeException | Error problem) {
                    if (failure == null) failure = problem;
                    else if (failure != problem) failure.addSuppressed(problem);
                }
            }
            completions.clear();
            if (failure != null) throw propagate(failure);
        }
    }

    @Override
    public void close() {
        executor.shutdown(); // Leave submitted futures runnable so listeners can finish draining.
    }
}
