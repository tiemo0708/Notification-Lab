package dev.jinhyeon.notificationlab.campaign.batch;

import static dev.jinhyeon.notificationlab.campaign.batch.RealtimeJvmObservation.*;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.jinhyeon.notificationlab.campaign.batch.ApiConnectionTiming.Method;
import dev.jinhyeon.notificationlab.campaign.batch.DeliveryTiming.Part;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class RealtimeJvmObservationTest {
    @Test
    void clipsIntervalsToOneRequestAndCountsNestedPausesAndWaitsOnlyOnce() {
        var sample = summarize(1, new Window(10, 80, 7, 3), List.of(
                new Span(65, 100, 7, Kind.PARK), new Span(12, 60, 8, Kind.MONITOR),
                new Span(24, 30, 0, Kind.GC), new Span(2, 50, 7, Kind.MYSQL_READ),
                new Span(22, 32, 0, Kind.SAFEPOINT), new Span(20, 36, 7, Kind.MYSQL_READ),
                new Span(70, 76, 7, Kind.PARK), new Span(50, 80, 0, Kind.SLEEP),
                new Span(45, 55, 0, Kind.SAFEPOINT), new Span(80, 100, 7, Kind.MONITOR)));
        assertThat(sample).isEqualTo(new Sample(1, 70, 3, 6, 20, 15, 0, 0, 40, 0, 0, 55, 60));
    }

    @Test
    void readsRealRequestMarkersAndIsolatesTheMatchingSocket(@TempDir Path temp) throws Exception {
        var file = temp.resolve("test.jfr");
        try (var server = new ServerSocket(0, 1, InetAddress.getLoopbackAddress());
             var client = new Socket(server.getInetAddress(), server.getLocalPort());
             var peer = server.accept();
             var recording = start(file)) {
            client.setSoTimeout(3000);
            var request = new Admission(1);
            Thread.sleep(15);
            var trace = new RealtimeJdbcReads.Trace(1);
            trace.begin(Part.ACQUIRE);
            trace.finish(false);
            traceAuto(trace, Method.GET_AUTO_COMMIT);
            traceAuto(trace, Method.SET_AUTO_COMMIT_FALSE);
            for (int i = 0; i < 4; i++) {
                trace.begin(Part.EXECUTE);
                trace.finish(false);
            }
            var sent = CompletableFuture.runAsync(() -> {
                try {
                    Thread.sleep(50);
                    peer.getOutputStream().write(1);
                } catch (Exception e) {
                    throw new IllegalStateException(e);
                }
            });
            trace.begin(Part.COMMIT);
            int received = client.getInputStream().read();
            trace.finish(false);
            traceAuto(trace, Method.SET_AUTO_COMMIT_TRUE);
            trace.begin(Part.RELEASE);
            trace.finish(false);
            request.finish();
            sent.get(3, TimeUnit.SECONDS);
            assertThat(received).isOne();
            recording.stop();

            var report = read(file, server.getLocalPort(), 1);
            var sample = report.samples().getFirst();
            var jdbc = report.jdbc().getFirst();
            assertThat(jdbc.unassignedReadNs()).isZero();
            assertThat(jdbc.calls()).filteredOn(call -> call.readNs() > 0).singleElement().satisfies(call -> {
                assertThat(call.operation()).isEqualTo("COMMIT");
                assertThat(call.readNs()).isEqualTo(sample.mysqlReadNs());
            });
            assertThat(sample.sleepNs()).isPositive();
            assertThat(sample.mysqlReadNs()).isPositive();
            assertThat(sample.otherSocketNs()).isZero();
            assertThat(sample.waitUnionNs()).isLessThanOrEqualTo(sample.elapsedNs());
            assertThat(sample.cpuNs()).isNotNegative();
            var other = read(file, -1, 1).samples().getFirst();
            assertThat(other.mysqlReadNs()).isZero();
            assertThat(other.otherSocketNs()).isEqualTo(sample.mysqlReadNs());
            assertThatThrownBy(() -> read(file, -1, 2)).isInstanceOf(IllegalStateException.class);
        }
    }

    private static void traceAuto(RealtimeJdbcReads.Trace trace, Method method) {
        trace.begin(Part.AUTOCOMMIT_STATE);
        trace.connectionCall(method);
        trace.finish(false);
    }

    @Test
    void rejectsRepeatedOrdinals(@TempDir Path temp) throws Exception {
        var file = temp.resolve("test.jfr");
        try (var recording = start(file)) {
            new Admission(1).finish();
            new Admission(1).finish();
            recording.stop();
        }
        assertThatThrownBy(() -> read(file, -1, 2)).isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("Duplicate");
    }
}
