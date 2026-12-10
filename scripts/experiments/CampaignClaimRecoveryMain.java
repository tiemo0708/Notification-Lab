import java.io.PrintWriter;
import java.time.Instant;
import org.junit.platform.engine.discovery.DiscoverySelectors;
import org.junit.platform.launcher.core.LauncherDiscoveryRequestBuilder;
import org.junit.platform.launcher.core.LauncherFactory;
import org.junit.platform.launcher.listeners.SummaryGeneratingListener;

public final class CampaignClaimRecoveryMain {
    public static void main(String[] args) {
        var request = LauncherDiscoveryRequestBuilder.request()
                .selectors(DiscoverySelectors.selectMethod(
                        "dev.jinhyeon.notificationlab.campaign.batch.CampaignBatchTest",
                        "recoverTenCommittedClaimsBeforeTheFirstHttpCall", "java.nio.file.Path"))
                .build();
        var listener = new SummaryGeneratingListener();
        System.out.println("Recovery run started " + Instant.now());
        LauncherFactory.create().execute(request, listener);
        var report = listener.getSummary();
        var stdout = new PrintWriter(System.out, true);
        report.printTo(stdout);
        report.printFailuresTo(stdout);
        System.out.println("Recovery run finished " + Instant.now());
        if (report.getTestsFoundCount() != 1 || report.getTestsSucceededCount() != 1 || !report.getFailures().isEmpty()) {
            System.exit(1);
        }
    }
}
