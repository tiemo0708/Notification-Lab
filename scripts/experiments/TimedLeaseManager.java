package dev.jinhyeon.notificationlab.experiments;

import java.io.IOException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeoutException;
import org.apache.hc.client5.http.HttpRoute;
import org.apache.hc.client5.http.io.ConnectionEndpoint;
import org.apache.hc.client5.http.io.HttpClientConnectionManager;
import org.apache.hc.client5.http.io.LeaseRequest;
import org.apache.hc.core5.http.protocol.HttpContext;
import org.apache.hc.core5.io.CloseMode;
import org.apache.hc.core5.util.TimeValue;
import org.apache.hc.core5.util.Timeout;

/** Measures the lease from submission until the caller obtains the endpoint, before any TCP connect. */
public record TimedLeaseManager(HttpClientConnectionManager pool) implements HttpClientConnectionManager {
    @Override public LeaseRequest lease(String id, HttpRoute route, Timeout timeout, Object state) {
        long start = System.nanoTime();
        LeaseRequest request = pool.lease(id, route, timeout, state);
        return new LeaseRequest() {
            @Override public ConnectionEndpoint get(Timeout wait) throws InterruptedException, ExecutionException, TimeoutException {
                try { return request.get(wait); }
                finally { WarmHttpTimings.elapsed(WarmHttpTimings.Stage.CLIENT_LEASE, start); }
            }
            @Override public boolean cancel() { return request.cancel(); }
        };
    }

    @Override public void release(ConnectionEndpoint endpoint, Object state, TimeValue keepAlive) {
        pool.release(endpoint, state, keepAlive);
    }
    @Override public void connect(ConnectionEndpoint endpoint, TimeValue timeout, HttpContext context) throws IOException {
        pool.connect(endpoint, timeout, context);
    }
    @Override public void upgrade(ConnectionEndpoint endpoint, HttpContext context) throws IOException {
        pool.upgrade(endpoint, context);
    }
    @Override public void close(CloseMode mode) { pool.close(mode); }
    @Override public void close() throws IOException { pool.close(); }
}
