package dev.jinhyeon.notificationlab.campaign.batch;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import org.springframework.transaction.CannotCreateTransactionException;
import org.springframework.transaction.TransactionExecution;
import org.springframework.transaction.TransactionExecutionListener;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

/** Installed only in the two synthetic campaign worker JVMs. One permit covers one physical write transaction. */
final class CampaignWriteLimit implements TransactionExecutionListener {
    private static final String STORE = "dev.jinhyeon.notificationlab.worker.WorkerStore.";
    private final int limit;
    private final Semaphore permits;
    private int active, waiting;
    private long enteredAtOne, enteredAtTwo, contended, waitNanos, timedOut, interrupted;
    private long groupedClaims, singleClaims, groupedResults, singleResults, otherWrites, readOnly;
    private long committed, rolledBack, unknown, beginFailed;

    CampaignWriteLimit(int limit) {
        if (limit != 1 && limit != 2) throw new IllegalArgumentException("Expected one or two campaign writes");
        this.limit = limit;
        this.permits = new Semaphore(limit, true);
    }

    @Override
    public void beforeBegin(TransactionExecution transaction) {
        if (!transaction.isNewTransaction() || transaction.isNested()) return;
        if (transaction.isReadOnly()) {
            synchronized (this) { readOnly++; }
            return;
        }
        try {
            // The zero-time timed overload respects the fair semaphore's queue.
            if (!permits.tryAcquire(0, TimeUnit.NANOSECONDS)) awaitPermit();
        } catch (InterruptedException problem) {
            synchronized (this) { interrupted++; }
            Thread.currentThread().interrupt();
            throw new CannotCreateTransactionException("Interrupted waiting for a campaign write", problem);
        }
        synchronized (this) {
            if (++active == 1) enteredAtOne++;
            else enteredAtTwo++;
            switch (transaction.getTransactionName()) {
                case STORE + "claimCampaignBatch" -> groupedClaims++;
                case STORE + "claim" -> singleClaims++;
                case STORE + "complete" -> singleResults++;
                // The independent outer TransactionTemplate flushes grouped successes, including timer flushes.
                case "" -> groupedResults++;
                default -> otherWrites++;
            }
        }
    }

    private void awaitPermit() throws InterruptedException {
        long start = System.nanoTime();
        synchronized (this) { waiting++; contended++; }
        try {
            if (!permits.tryAcquire(30, TimeUnit.SECONDS)) {
                synchronized (this) { timedOut++; }
                throw new CannotCreateTransactionException("Timed out waiting for a campaign write");
            }
        } finally {
            synchronized (this) { waiting--; waitNanos += System.nanoTime() - start; }
        }
    }

    @Override
    public void afterBegin(TransactionExecution transaction, Throwable beginFailure) {
        if (!transaction.isNewTransaction() || transaction.isNested() || transaction.isReadOnly()) return;
        if (beginFailure != null) {
            synchronized (this) { beginFailed++; active--; }
            permits.release();
            return;
        }
        // Includes commit, rollback and uncertain completion. Participating store calls share this callback.
        TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
            @Override public void afterCompletion(int status) {
                synchronized (CampaignWriteLimit.this) {
                    switch (status) {
                        case STATUS_COMMITTED -> committed++;
                        case STATUS_ROLLED_BACK -> rolledBack++;
                        default -> unknown++;
                    }
                    active--;
                }
                permits.release();
            }
        });
    }

    synchronized Map<String, Object> snapshot() {
        var state = new LinkedHashMap<String, Object>();
        state.put("limit", limit);
        state.put("active", active);
        state.put("waiting", waiting);
        state.put("enteredAtOne", enteredAtOne);
        state.put("enteredAtTwo", enteredAtTwo);
        state.put("contended", contended);
        state.put("waitNanos", waitNanos);
        state.put("timedOut", timedOut);
        state.put("interrupted", interrupted);
        state.put("groupedClaims", groupedClaims);
        state.put("singleClaims", singleClaims);
        state.put("groupedResults", groupedResults);
        state.put("singleResults", singleResults);
        state.put("otherWrites", otherWrites);
        state.put("readOnly", readOnly);
        state.put("committed", committed);
        state.put("rolledBack", rolledBack);
        state.put("unknown", unknown);
        state.put("beginFailed", beginFailed);
        return state;
    }
}
