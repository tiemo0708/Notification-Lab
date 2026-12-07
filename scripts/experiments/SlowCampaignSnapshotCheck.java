package dev.jinhyeon.notificationlab.campaign.batch;

import com.fasterxml.jackson.databind.ObjectMapper;
import dev.jinhyeon.notificationlab.config.ProviderProperties;
import dev.jinhyeon.notificationlab.provider.HttpPushProvider;
import dev.jinhyeon.notificationlab.provider.PushRequest;
import java.net.URI;
import java.nio.file.Files;
import java.time.Duration;
import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

/** Run inside a disposable container with a private control directory. Exercise the real timeout handshake. */
public final class SlowCampaignSnapshotCheck {
    public static void main(String[] args) throws Exception {
        var directory = IsolatedCampaignMock.CONTROL;
        var blocked = directory.resolve("slow-receipts.json");
        Files.createDirectory(blocked);
        Files.writeString(blocked.resolve("retained"), "occupied diagnostic destination");
        var timeout = Duration.ofSeconds(20);
        try (var pool = Executors.newSingleThreadExecutor()) {
            var mock = pool.submit(() -> { IsolatedCampaignMock.main(new String[0]); return null; });
            try {
                IsolatedCampaignMock.receive("mock-ready", IsolatedCampaignMock.Ready.class, timeout);
                var id = UUID.fromString(System.getenv("CAMPAIGN_EXPERIMENT_FIXED_ID"));
                var http = new ProviderProperties.Http(URI.create(IsolatedCampaignMock.URL), 4, 4, 200, 500, 1000, 3000);
                var start = Instant.now();
                try (var client = new HttpPushProvider(http, new ObjectMapper())) {
                    var reply = client.send(new PushRequest(CampaignTargetIds.of(id, 1).notificationId(),
                            "synthetic-v1-1", "CAMPAIGN", "synthetic"));
                    if (reply.providerMessageId() == null) throw new AssertionError("HTTP receipt missing");
                }
                IsolatedCampaignMock.post("warm-check", true);
                IsolatedCampaignMock.receive("warm-count", Integer.class, timeout);
                var cutoff = Instant.now();
                IsolatedCampaignMock.post("timeout-cutoff", cutoff.toString());
                mock.get(25, TimeUnit.SECONDS);
                var checkpoint = IsolatedCampaignMock.receive("timeout-acceptance", CampaignAcceptanceCheckpoint.class, timeout);
                if (checkpoint.uniqueCampaignAccepted() != 1 || checkpoint.targets() != 100_000
                        || !Instant.parse(checkpoint.cutoffUtc()).equals(cutoff)
                        || Instant.parse(checkpoint.lastAcceptedAtUtc()).isBefore(start)
                        || Instant.parse(checkpoint.lastAcceptedAtUtc()).isAfter(cutoff)) {
                    throw new AssertionError("Partial acceptance differs from HTTP control");
                }
                System.out.println("CHECKPOINT " + new ObjectMapper().writeValueAsString(checkpoint));
                System.out.println("PASS one real 202 and its acceptance time survived the blocked diagnostic destination");
            } finally {
                mock.cancel(true);
            }
        }
    }
}
