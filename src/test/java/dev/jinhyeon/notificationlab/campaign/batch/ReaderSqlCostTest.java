package dev.jinhyeon.notificationlab.campaign.batch;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.github.dockerjava.api.model.PortBinding;
import com.github.dockerjava.api.model.Ports;
import com.mysql.cj.jdbc.JdbcConnection;
import java.sql.Connection;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.testcontainers.containers.MySQLContainer;

/** Time the reader's own SQL. Read back the two server histories only between blocks. */
@Tag("prepared-fcm-realtime-probe")
class ReaderSqlCostTest {
    private static final int PAIRS = 8; // Keep each reader below the 16-entry per-thread history.
    private static final int WARMUP_BLOCKS = 2;
    private static final int MEASURED_BLOCKS = 12;
    private static final long STEP_NS = 12_500_000L;
    private static final ObjectMapper JSON = new ObjectMapper();

    private record Client(int slot, boolean detail, long startNs, long jdbcNs, int rows) { }
    private record Sample(Client client, long mysqlPs, long examined, long sent) { }
    private record Block(int number, boolean warmup, List<Sample> left, List<Sample> right) { }

    @Test
    @Timeout(100)
    void pairsHistorySqlWithLightweightRead() throws Exception {
        String password = UUID.randomUUID().toString();
        try (var mysql = new MySQLContainer<>("mysql:8.4.8").withDatabaseName("notification_lab")
                .withUsername("notification_test").withPassword(password)
                .withCommand("--performance-schema-consumer-events-statements-history=ON",
                        "--performance-schema-events-statements-history-size=16")
                .withCreateContainerCmdModifier(cmd -> cmd.getHostConfig().withPortBindings(
                        Arrays.stream(cmd.getExposedPorts()).map(port ->
                                new PortBinding(Ports.Binding.bindIpAndPort("127.0.0.1", 0), port)).toList()))) {
            mysql.start();
            int port = mysql.getMappedPort(3306);
            try (var target = RealtimeDbObservation.connect(port, password);
                 var a = RealtimeDbObservation.connect(port, password);
                 var b = RealtimeDbObservation.connect(port, password);
                 var audit = RealtimeDbObservation.connect(port, password);
                 var probes = target.createStatement();
                 var pool = Executors.newFixedThreadPool(2)) {
                long session = target.unwrap(JdbcConnection.class).getId();
                long left = thread(a, audit);
                long right = thread(b, audit);
                assertThat(left).isNotEqualTo(right);
                for (int i = 1; i <= 16; ++i) probe(probes, i);
                for (int block = 0; block < WARMUP_BLOCKS + MEASURED_BLOCKS; ++block) {
                    boolean detailLeft = block % 4 == 0 || block % 4 == 3;
                    var leftCalls = new ArrayList<Client>();
                    var rightCalls = new ArrayList<Client>();
                    long origin = System.nanoTime();
                    for (int index = 0; index < PAIRS; ++index) {
                        int slot = block * PAIRS + index + 1;
                        for (int k = 0; k < SelectHistory.BATCH; ++k) {
                            int offset = index * SelectHistory.BATCH + k;
                            TimeUnit.NANOSECONDS.sleep(origin + offset * STEP_NS - System.nanoTime());
                            probe(probes, 17 + block * PAIRS * SelectHistory.BATCH + offset);
                        }
                        var gate = new CyclicBarrier(2);
                        var first = pool.submit(() -> query(a, session, slot, detailLeft, gate, origin));
                        var second = pool.submit(() -> query(b, session, slot, !detailLeft, gate, origin));
                        leftCalls.add(first.get(5, TimeUnit.SECONDS));
                        rightCalls.add(second.get(5, TimeUnit.SECONDS));
                    }
                    var result = new Block(block + 1, block < WARMUP_BLOCKS,
                            match(audit, left, session, leftCalls), match(audit, right, session, rightCalls));
                    System.out.println("FCM_READER_BLOCK " + JSON.writeValueAsString(result));
                }
            }
        }
    }

    private static long thread(Connection reader, Connection audit) throws Exception {
        try (var statement = audit.prepareStatement("""
                SELECT THREAD_ID FROM performance_schema.threads
                WHERE PROCESSLIST_ID = ? AND INSTRUMENTED = 'YES' AND HISTORY = 'YES'
                """)) {
            statement.setLong(1, reader.unwrap(JdbcConnection.class).getId());
            try (var rows = statement.executeQuery()) {
                assertThat(rows.next()).isTrue();
                long id = rows.getLong(1);
                assertThat(rows.next()).isFalse();
                return id;
            }
        }
    }

    private static void probe(Statement statement, int ordinal) throws Exception {
        try (var row = statement.executeQuery(SelectHistory.tagged("target", ordinal))) {
            if (!row.next() || row.getInt(1) != 1 || row.next()) throw new IllegalStateException("Probe failed");
        }
    }

    private static String sql(boolean detail, int slot) {
        return (detail ? SelectHistory.SQL.strip() : "SELECT ?") + " /*pair-" + slot + "*/";
    }

    private static Client query(Connection reader, long session, int slot, boolean detail, CyclicBarrier gate,
                                long origin) throws Exception {
        String sql = sql(detail, slot);
        gate.await(3, TimeUnit.SECONDS);
        long start = System.nanoTime();
        try (var statement = reader.prepareStatement(sql)) {
            statement.setLong(1, detail ? session : 1);
            var history = new ArrayList<SelectHistory.Row>();
            int count = 0;
            try (var rows = statement.executeQuery()) {
                while (rows.next()) {
                    ++count;
                    if (detail) {
                        history.add(new SelectHistory.Row(rows.getLong(1), rows.getLong(2), rows.getString(3),
                                rows.getObject(4, Long.class)));
                    } else if (rows.getLong(1) != 1) {
                        throw new IllegalStateException("Control failed");
                    }
                }
            }
            long elapsed = System.nanoTime() - start;
            assertThat(count).isEqualTo(detail ? 16 : 1);
            for (int i = 0; i < history.size(); ++i) {
                var row = history.get(i);
                assertThat(row.sql()).isEqualTo(SelectHistory.tagged("target", slot * SelectHistory.BATCH + i + 1));
                assertThat(row.duration()).isPositive();
            }
            return new Client(slot, detail, start - origin, elapsed, count);
        }
    }

    private static List<Sample> match(Connection audit, long thread, long session, List<Client> calls)
            throws Exception {
        // Select the last eight completed events. Require exact text and slot order, never nearest time.
        try (var statement = audit.prepareStatement("""
                SELECT EVENT_ID, SQL_TEXT, TIMER_WAIT, ROWS_EXAMINED, ROWS_SENT
                FROM performance_schema.events_statements_history
                WHERE THREAD_ID = ? AND EVENT_NAME = 'statement/sql/select' AND END_EVENT_ID IS NOT NULL
                ORDER BY EVENT_ID DESC LIMIT 8
                """)) {
            statement.setLong(1, thread);
            var samples = new ArrayList<Sample>();
            try (var rows = statement.executeQuery()) {
                long prior = Long.MAX_VALUE;
                for (var call : calls.reversed()) {
                    assertThat(rows.next()).isTrue();
                    assertThat(rows.getLong(1)).isLessThan(prior);
                    prior = rows.getLong(1);
                    String expected = sql(call.detail(), call.slot()).replace("?", Long.toString(call.detail() ? session : 1));
                    if (!expected.equals(rows.getString(2))) throw new IllegalStateException("Reader event mismatch");
                    long ps = rows.getLong(3);
                    assertThat(ps).isPositive();
                    assertThat(rows.getLong(5)).isEqualTo(call.rows());
                    samples.add(new Sample(call, ps, rows.getLong(4), rows.getLong(5)));
                }
                assertThat(rows.next()).isFalse();
            }
            return List.copyOf(samples.reversed());
        }
    }
}
