package dev.jinhyeon.notificationlab.campaign.batch;

import dev.jinhyeon.notificationmock.MockPushEndpoint;
import jakarta.servlet.Filter;
import jakarta.servlet.ServletException;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.Locale;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.springframework.boot.web.servlet.FilterRegistrationBean;

/** Opt-in only. Hold one local realtime POST until its normal HTTP client deadline expires. */
final class CampaignTimeoutRehearsal {
    static final String PROPERTY = "campaign.delivery.reproduceRealtimeTimeout";
    static final String WITNESS = "timeout-observations.tsv";
    private final String phase;
    private final AtomicBoolean armed = new AtomicBoolean();
    private final CountDownLatch release = new CountDownLatch(1);
    private volatile boolean reached;

    CampaignTimeoutRehearsal(String phase) {
        this.phase = phase.toUpperCase(Locale.ROOT);
        if (!this.phase.equals("MIXED") && !this.phase.equals("BASELINE")) throw new IllegalArgumentException("Unknown phase");
    }

    void beforeProbe(String currentPhase) {
        if (phase.equals(currentPhase) && !reached) armed.set(true);
    }

    FilterRegistrationBean<Filter> registration() {
        Filter filter = (request, response, chain) -> {
            if (armed.compareAndSet(true, false)) {
                reached = true;
                try {
                    if (!release.await(8, TimeUnit.SECONDS)) throw new ServletException("Timeout rehearsal gate expired");
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new ServletException(interrupted);
                }
            }
            chain.doFilter(request, response);
        };
        var registration = new FilterRegistrationBean<>(filter);
        registration.addUrlPatterns("/notifications");
        return registration;
    }

    boolean releaseAfterTimeout() {
        release.countDown();
        return reached;
    }

    // Retain synthetic ordinals and timestamps only. Each witness row is checked against a distinct H2 receipt.
    static void writeWitness(Path directory, MockPushEndpoint endpoint, UUID campaignId, Instant[] observations) throws Exception {
        Path export = Files.createTempFile(directory, "rehearsal-receipts-", ".tmp");
        try {
            UnforcedCampaignEvidence.exportReceipts(endpoint, export);
            var receipts = UnforcedCampaignEvidence.exportedReceipts(export);
            try (var out = Files.newBufferedWriter(directory.resolve(WITNESS))) {
                out.write("ordinal\tfirstAcceptedAtUtc\treceiptMatched\n");
                for (int ordinal = 1; ordinal < observations.length; ordinal++) {
                    if (observations[ordinal] == null) continue;
                    var id = CampaignTargetIds.of(campaignId, ordinal).notificationId().toString();
                    out.write(ordinal + "\t" + observations[ordinal] + "\t" + (receipts.remove(id) != null) + "\n");
                }
            }
        } finally {
            Files.deleteIfExists(export);
        }
    }
}
