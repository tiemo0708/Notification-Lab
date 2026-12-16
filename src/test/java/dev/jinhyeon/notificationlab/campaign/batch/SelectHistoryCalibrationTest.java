package dev.jinhyeon.notificationlab.campaign.batch;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.github.dockerjava.api.model.PortBinding;
import com.github.dockerjava.api.model.Ports;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.testcontainers.containers.MySQLContainer;

@Tag("prepared-fcm-realtime-probe")
class SelectHistoryCalibrationTest {
    private static final ObjectMapper JSON = new ObjectMapper();

    @Test
    @Timeout(120)
    void measuresCollectionCostWithCrossedSessions(@TempDir Path directory) throws Exception {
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
            try (var a = RealtimeDbObservation.connect(port, password);
                 var b = RealtimeDbObservation.connect(port, password);
                 var pool = Executors.newFixedThreadPool(2)) {
                checkUnits(a);
                for (int i = 0; i < 4; i++) {
                    boolean observeA = i == 1 || i == 2;
                    var gate = new CyclicBarrier(2);
                    var left = pool.submit(() -> block(a, "left", port, password, observeA, directory, gate));
                    var right = pool.submit(() -> block(b, "right", port, password, !observeA, directory, gate));
                    var result = Map.of("block", i + 1, "left", left.get(12, TimeUnit.SECONDS),
                            "right", right.get(12, TimeUnit.SECONDS));
                    System.out.println("FCM_CALIBRATION " + JSON.writeValueAsString(result));
                }
            }
        }
    }

    private static void checkUnits(Connection connection) throws Exception {
        try (var statement = connection.createStatement()) {
            long started = System.nanoTime();
            try (var result = statement.executeQuery("SELECT SLEEP(0.012)")) {
                assertThat(result.next()).isTrue();
                assertThat(result.getInt(1)).isZero();
            }
            long elapsed = System.nanoTime() - started;
            try (var result = statement.executeQuery("""
                    SELECT h.TIMER_WAIT FROM performance_schema.events_statements_history h
                    JOIN performance_schema.threads t ON t.THREAD_ID = h.THREAD_ID
                    WHERE t.PROCESSLIST_ID = CONNECTION_ID() AND h.SQL_TEXT = 'SELECT SLEEP(0.012)'
                    """)) {
                assertThat(result.next()).isTrue();
                long ps = result.getLong(1);
                assertThat(result.next()).isFalse();
                assertThat(ps).isBetween(10_000_000_000L, (elapsed + 2_000_000L) * 1_000L);
                System.out.printf("FCM_TIMER_CHECK jdbcNs=%d mysqlPs=%d%n", elapsed, ps);
            }
        }
    }

    private record Block(boolean observed, List<Long> jdbcNs, List<Long> scheduleNs, SelectHistory.Report history) { }

    private static Block block(Connection connection, String role, int port, String password, boolean observe,
                               Path directory, CyclicBarrier gate) throws Exception {
        Path path = directory.resolve(role + ".json");
        var jdbc = new ArrayList<Long>();
        var schedule = new ArrayList<Long>();
        try (var statement = connection.createStatement();
             var history = observe ? new SelectHistory(connection, port, password, role, path) : null) {
            for (int i = 0; i < 16; i++) one(statement, "SELECT 1");
            gate.await(5, TimeUnit.SECONDS);
            for (int i = 1; i <= 96; i++) {
                var query = observe ? history.query(i) : "SELECT 1";
                long started = System.nanoTime();
                one(statement, query);
                long end = System.nanoTime();
                jdbc.add(end - started);
                if (observe) history.completed(i);
                schedule.add(System.nanoTime() - end);
                Thread.sleep(10);
            }
        }
        var captured = observe ? SelectHistory.read(path, role) : null;
        if (observe) {
            assertThat(captured.serverPs()).hasSize(96).doesNotContainNull();
            assertThat(captured.polls()).hasSize(12);
        }
        return new Block(observe, jdbc, schedule, captured);
    }

    private static void one(Statement statement, String query) throws Exception {
        try (var result = statement.executeQuery(query)) {
            if (!result.next() || result.getInt(1) != 1 || result.next()) {
                throw new IllegalStateException("Invalid calibration result");
            }
        }
    }
}
