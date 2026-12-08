package dev.jinhyeon.notificationlab.campaign.batch;

import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DelegatingDataSource;
import org.springframework.jdbc.support.JdbcTransactionManager;
import org.springframework.transaction.CannotCreateTransactionException;
import org.springframework.transaction.support.TransactionTemplate;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

/** Focused checks with real JDBC boundaries; compiled separately from the measured worker runtime. */
public class CampaignWriteLimitCheck {
    private static final class Source extends DelegatingDataSource {
        final AtomicInteger borrows = new AtomicInteger();
        final AtomicBoolean rejectNext = new AtomicBoolean();

        Source(String name) {
            var database = new JdbcDataSource();
            database.setURL("jdbc:h2:mem:" + name + ";DB_CLOSE_DELAY=-1");
            setTargetDataSource(database);
        }

        @Override public Connection getConnection() throws SQLException {
            borrows.incrementAndGet();
            if (rejectNext.getAndSet(false)) throw new SQLException("Injected connection failure");
            return super.getConnection();
        }
    }

    private static void hold(CountDownLatch release) {
        try {
            if (!release.await(5, TimeUnit.SECONDS)) throw new AssertionError("Timed out holding test transaction");
        } catch (InterruptedException failure) {
            Thread.currentThread().interrupt();
            throw new AssertionError(failure);
        }
    }

    @Test public void oneWriterWaitsBeforeBorrowAndReadOnlyCanRun() throws Exception {
        var source = new Source("limit_one");
        var jdbc = new JdbcTemplate(source);
        jdbc.execute("CREATE TABLE sample (id INT PRIMARY KEY)");
        var manager = new JdbcTransactionManager(source);
        var gate = new CampaignWriteLimit(1);
        manager.addListener(gate);
        var write = new TransactionTemplate(manager);
        var read = new TransactionTemplate(manager);
        read.setReadOnly(true);
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        try (var executor = Executors.newFixedThreadPool(2)) {
            var first = executor.submit(() -> write.executeWithoutResult(tx -> {
                write.executeWithoutResult(nested -> jdbc.update("INSERT INTO sample VALUES (1)"));
                entered.countDown();
                hold(release);
                tx.setRollbackOnly();
            }));
            try {
                assertThat(entered.await(4, TimeUnit.SECONDS)).isTrue();
                int borrowed = source.borrows.get();
                var second = executor.submit(() -> write.executeWithoutResult(tx -> jdbc.update("INSERT INTO sample VALUES (2)")));
                await().atMost(Duration.ofSeconds(3)).until(() -> gate.snapshot().get("waiting").equals(1));
                assertThat(source.borrows.get()).isEqualTo(borrowed);
                Integer visible = read.execute(tx -> jdbc.queryForObject("SELECT COUNT(*) FROM sample", Integer.class));
                assertThat(visible).isZero();
                release.countDown();
                second.get(4, TimeUnit.SECONDS);
            } finally {
                release.countDown();
            }
            first.get(4, TimeUnit.SECONDS);
        }
        assertThat(jdbc.queryForList("SELECT id FROM sample", Integer.class)).containsExactly(2);
        assertThat(gate.snapshot()).containsEntry("committed", 1L).containsEntry("rolledBack", 1L)
                .containsEntry("readOnly", 1L).containsEntry("enteredAtTwo", 0L).containsEntry("active", 0);
    }

    @Test public void twoPhysicalTransactionsCanOverlap() throws Exception {
        var manager = new JdbcTransactionManager(new Source("limit_two"));
        var gate = new CampaignWriteLimit(2);
        manager.addListener(gate);
        var tx = new TransactionTemplate(manager);
        var both = new CountDownLatch(2);
        try (var executor = Executors.newFixedThreadPool(2)) {
            Runnable work = () -> tx.executeWithoutResult(status -> { both.countDown(); hold(both); });
            var first = executor.submit(work);
            var second = executor.submit(work);
            first.get(6, TimeUnit.SECONDS);
            second.get(6, TimeUnit.SECONDS);
        }
        assertThat(gate.snapshot()).containsEntry("enteredAtTwo", 1L).containsEntry("committed", 2L)
                .containsEntry("contended", 0L).containsEntry("active", 0);
    }

    @Test public void beginFailureAndInterruptedWaiterLeaveThePermitUsable() throws Exception {
        var source = new Source("failed_begin");
        var manager = new JdbcTransactionManager(source);
        var gate = new CampaignWriteLimit(1);
        manager.addListener(gate);
        var tx = new TransactionTemplate(manager);
        source.rejectNext.set(true);
        assertThatThrownBy(() -> tx.executeWithoutResult(status -> {})).isInstanceOf(CannotCreateTransactionException.class);
        var waiter = new AtomicReference<Thread>();
        try (var executor = Executors.newSingleThreadExecutor()) {
            tx.executeWithoutResult(status -> {
                var interrupted = executor.submit(() -> {
                    waiter.set(Thread.currentThread());
                    assertThatThrownBy(() -> tx.executeWithoutResult(unused -> {})).isInstanceOf(CannotCreateTransactionException.class);
                    return Thread.currentThread().isInterrupted();
                });
                await().atMost(Duration.ofSeconds(3)).until(() -> gate.snapshot().get("waiting").equals(1));
                waiter.get().interrupt();
                try {
                    assertThat(interrupted.get(4, TimeUnit.SECONDS)).isTrue();
                } catch (Exception problem) {
                    throw new AssertionError(problem);
                }
            });
        }
        tx.executeWithoutResult(status -> {});
        assertThat(gate.snapshot()).containsEntry("beginFailed", 1L).containsEntry("interrupted", 1L)
                .containsEntry("committed", 2L).containsEntry("waiting", 0).containsEntry("active", 0);
    }
}
