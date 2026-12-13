package dev.jinhyeon.notificationlab.campaign.prepared;

import dev.jinhyeon.notificationlab.campaign.CampaignStore;
import dev.jinhyeon.notificationlab.config.FcmLabProperties;
import dev.jinhyeon.notificationlab.deadletter.RedriveConflictException;
import dev.jinhyeon.notificationlab.deadletter.RedriveRequest;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

@Service
@ConditionalOnProperty(name = "app.provider.mode", havingValue = "FCM")
@ConditionalOnProperty(name = "app.provider.fcm.mock-port")
public class PreparedFcmQuarantineService {
    private final PreparedFcmQuarantineStore quarantines;
    private final CampaignStore campaigns;

    PreparedFcmQuarantineService(PreparedFcmQuarantineStore quarantines, CampaignStore campaigns,
                                 FcmLabProperties settings) {
        if (settings.mockPort() == null) throw new IllegalArgumentException("Redrive requires local mock FCM");
        this.quarantines = quarantines;
        this.campaigns = campaigns;
    }

    public record Quarantine(UUID campaignId, Instant quarantinedAt, int rejections, int lastHttpStatus,
                             UUID parentCampaignId, boolean eligible, Redrive redrive, String targetStatus) { }
    public record Redrive(UUID sourceCampaignId, UUID targetCampaignId, RedriveRequest.Reason reason,
                          boolean acknowledgedPossibleDuplicate, Instant requestedAt) { }
    public record Result(Redrive redrive, boolean replayed) { }

    public List<Quarantine> list(UUID after) { return quarantines.list(after); }
    public Optional<Quarantine> find(UUID source) { return quarantines.find(source); }

    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public Result redrive(UUID source, RedriveRequest request) {
        if (request.reason() == null || !request.acknowledgePossibleDuplicate()) {
            throw new RedriveConflictException("Redrive requires a reason and duplicate-risk acknowledgement");
        }
        // Take the lock before the first consistent read so a concurrent request sees the winner's audit.
        if (!quarantines.lockSource(source)) {
            throw new RedriveConflictException("Only published, quarantined FCM campaigns can be redriven");
        }
        var item = quarantines.find(source).orElseThrow();
        if (item.redrive() != null) {
            if (item.redrive().reason() != request.reason()) {
                throw new RedriveConflictException("A different redrive was already recorded");
            }
            return new Result(item.redrive(), true);
        }
        if (!item.eligible()) throw new RedriveConflictException("A redrive cannot be redriven again");
        var target = campaigns.createFcmRedrive(campaigns.find(source).orElseThrow());
        quarantines.record(source, target, request);
        return new Result(quarantines.find(source).orElseThrow().redrive(), false);
    }
}
