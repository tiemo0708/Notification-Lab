package dev.jinhyeon.notificationmock;

import jakarta.annotation.PreDestroy;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.springframework.stereotype.Component;

/** One embedded connection and at most one unacknowledged group per Mock process. */
@Component
class MockAcceptanceStore {
    record Acceptance(byte[] fingerprint, UUID providerId) { }

    private final Connection connection;
    private final boolean persistent;
    private final int batchSize;
    private final long waitNanos;
    private final Map<UUID, Acceptance> pending = new LinkedHashMap<>();
    private final long[] syncCounts;
    private long deadline;
    private SQLException failure;
    private volatile int count;

    MockAcceptanceStore(HttpMockProperties properties) throws IOException, SQLException {
        batchSize = properties.receiptSyncBatchSize();
        waitNanos = TimeUnit.MILLISECONDS.toNanos(properties.receiptSyncWaitMs());
        syncCounts = new long[Math.max(batchSize, MockPushEndpoint.MAX_BATCH_ITEMS) + 1];
        String file = properties.idempotencyFile();
        persistent = !":memory:".equals(file);
        connection = DriverManager.getConnection(persistent ? fileUrl(file) : "jdbc:h2:mem:", "sa", "");
        try (var statement = connection.createStatement()) {
            statement.execute("""
                    CREATE TABLE IF NOT EXISTS mock_acceptance (
                        notification_id UUID PRIMARY KEY,
                        fingerprint BINARY(32) NOT NULL,
                        provider_id UUID NOT NULL
                    )
                    """);
            try (var rows = statement.executeQuery("SELECT COUNT(*) FROM mock_acceptance")) {
                rows.next();
                count = rows.getInt(1);
            }
        } catch (SQLException failure) {
            try {
                connection.close();
            } catch (SQLException closing) {
                failure.addSuppressed(closing);
            }
            throw failure;
        }
    }

    private static String fileUrl(String file) throws IOException {
        Path path = Path.of(file).toAbsolutePath().normalize();
        if (path.toString().contains(";")) throw new IllegalArgumentException("Invalid Mock idempotency file path");
        Files.createDirectories(path.getParent());
        return "jdbc:h2:file:" + path + ";WRITE_DELAY=0";
    }

    synchronized Acceptance find(UUID key) throws SQLException {
        requireHealthy();
        Acceptance staged = pending.get(key);
        if (staged != null) {
            awaitDurable(key, staged);
            return staged;
        }
        try (var query = connection.prepareStatement(
                "SELECT fingerprint, provider_id FROM mock_acceptance WHERE notification_id = ?")) {
            query.setObject(1, key);
            try (var row = query.executeQuery()) {
                return row.next() ? new Acceptance(row.getBytes(1), row.getObject(2, UUID.class)) : null;
            }
        } catch (SQLException readFailure) {
            throw fail(readFailure);
        }
    }

    synchronized void save(UUID key, byte[] fingerprint, UUID providerId) throws SQLException {
        requireHealthy();
        if (pending.isEmpty()) deadline = System.nanoTime() + waitNanos;
        var receipt = new Acceptance(fingerprint, providerId);
        pending.put(key, receipt);
        awaitDurable(key, receipt);
    }

    synchronized void flushPending() throws SQLException {
        requireHealthy();
        if (!pending.isEmpty()) persistGroup();
    }

    synchronized void saveBatch(Map<UUID, Acceptance> receipts) throws SQLException {
        flushPending();
        if (receipts.isEmpty()) return;
        if (receipts.size() > MockPushEndpoint.MAX_BATCH_ITEMS) throw new IllegalArgumentException("Too many receipts");
        pending.putAll(receipts);
        persistGroup();
    }

    private void awaitDurable(UUID key, Acceptance receipt) throws SQLException {
        boolean interrupted = false;
        try {
            while (pending.get(key) == receipt) {
                long remaining = deadline - System.nanoTime();
                if (pending.size() >= batchSize || remaining <= 0 || interrupted) {
                    persistGroup();
                } else {
                    try {
                        TimeUnit.NANOSECONDS.timedWait(this, remaining);
                    } catch (InterruptedException ex) {
                        interrupted = true;
                    }
                }
            }
            requireHealthy();
        } finally {
            if (interrupted) Thread.currentThread().interrupt();
        }
    }

    private void persistGroup() throws SQLException {
        int size = pending.size();
        String values = String.join(", ", Collections.nCopies(size, "(?, ?, ?)"));
        try (var insert = connection.prepareStatement(
                "INSERT INTO mock_acceptance (notification_id, fingerprint, provider_id) VALUES " + values)) {
            int i = 1;
            for (var entry : pending.entrySet()) {
                insert.setObject(i++, entry.getKey());
                insert.setBytes(i++, entry.getValue().fingerprint());
                insert.setObject(i++, entry.getValue().providerId());
            }
            if (insert.executeUpdate() != size) throw new SQLException("Incomplete receipt group");
            if (persistent) {
                checkpoint();
                syncCounts[size]++;
            }
        } catch (SQLException writeFailure) {
            throw fail(writeFailure);
        }
        count += size;
        pending.clear();
        notifyAll();
    }

    void checkpoint() throws SQLException {
        try (var sync = connection.createStatement()) {
            sync.execute("CHECKPOINT SYNC");
        }
    }

    private void requireHealthy() throws SQLException {
        if (failure != null) throw failure;
    }

    // A failed commit or sync leaves durability uncertain until this store is reopened.
    private SQLException fail(SQLException cause) {
        failure = cause;
        pending.clear();
        notifyAll();
        return cause;
    }

    synchronized int reservedCount() { return count + pending.size(); }

    synchronized Map<Integer, Long> syncCounts() {
        Map<Integer, Long> result = new LinkedHashMap<>();
        for (int i = 1; i < syncCounts.length; i++) {
            if (i <= batchSize || syncCounts[i] != 0) result.put(i, syncCounts[i]);
        }
        return result;
    }

    int count() { return count; }

    @PreDestroy
    synchronized void close() throws SQLException {
        fail(new SQLException("Mock receipt store closed"));
        connection.close();
    }
}
