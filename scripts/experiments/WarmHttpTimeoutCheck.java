package dev.jinhyeon.notificationlab.experiments;

import com.fasterxml.jackson.databind.ObjectMapper;
import dev.jinhyeon.notificationlab.config.ProviderProperties;
import dev.jinhyeon.notificationlab.provider.HttpPushProvider;
import dev.jinhyeon.notificationlab.provider.PushRequest;
import dev.jinhyeon.notificationlab.provider.PushResult;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.URI;
import java.util.Map;
import java.util.UUID;

/** Verifies that a missing response header cannot change the provider outcome in the instrumented runtime. */
public final class WarmHttpTimeoutCheck {
    public static void main(String[] args) throws Exception {
        // The loopback socket accepts TCP connections but sends no HTTP headers.
        try (var stalled = new ServerSocket(0, 8, InetAddress.getByName("127.0.0.1"))) {
            var settings = new ProviderProperties.Http(URI.create("http://127.0.0.1:" + stalled.getLocalPort()),
                    1, 0, 200, 500, 100, 5000);
            try (var provider = new HttpPushProvider(settings, new ObjectMapper())) {
                var control = provider.send(new PushRequest(UUID.randomUUID(), "synthetic", "CONTROL", "test"));
                var measured = provider.send(new PushRequest(UUID.randomUUID(), "synthetic", "CAMPAIGN", "test"));
                if (control.outcome() != PushResult.Outcome.RETRYABLE_FAILURE
                        || !"HTTP_UNKNOWN_TIMEOUT".equals(control.errorCode()) || !control.equals(measured)) {
                    throw new AssertionError("A timed-out measured request must retain its retryable result");
                }
                if (!WarmHttpTimings.samples().isEmpty()
                        || !WarmHttpTimings.discardedAt().equals(Map.of(WarmHttpTimings.Stage.CLIENT_TO_HEADERS, 1L))) {
                    throw new AssertionError("The incomplete measured call must be counted once and discarded in full");
                }
            }
        }
        System.out.println("Both unmeasured and measured calls preserved HTTP_UNKNOWN_TIMEOUT.");
    }
}
