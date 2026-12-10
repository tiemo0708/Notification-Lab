package dev.jinhyeon.notificationlab.campaign;

import dev.jinhyeon.notificationlab.config.ProviderProperties;
import dev.jinhyeon.notificationlab.notification.IdempotencyConflictException;
import dev.jinhyeon.notificationlab.notification.InvalidIdempotencyKeyException;
import java.util.Objects;
import java.util.UUID;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Profile;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

@Service
@Profile("!memory & !sync")
@ConditionalOnProperty(name = "app.traffic.lane", havingValue = "CAMPAIGN")
public class CampaignService {
    private final CampaignStore store;
    private final ProviderProperties.Mode preparedProvider;

    public CampaignService(CampaignStore store, ProviderProperties provider,
                           @Value("${app.campaign.prepared.enabled:false}") boolean preparedEnabled) {
        this.store = store;
        this.preparedProvider = preparedEnabled && (provider.mode() == ProviderProperties.Mode.HTTP
                || provider.mode() == ProviderProperties.Mode.FCM) ? provider.mode() : null;
    }

    public record Creation(Campaign campaign, boolean replayed) { }

    @Transactional(propagation = Propagation.NOT_SUPPORTED)
    public Creation create(CampaignRequest request, String key) {
        if (key == null || !key.matches("[A-Za-z0-9._:-]{1,128}")) throw new InvalidIdempotencyKeyException();
        if (request.requestedMode() == Campaign.DeliveryMode.PREPARED) {
            if (preparedProvider == null) throw new PreparedCampaignUnavailableException();
            if (preparedProvider == ProviderProperties.Mode.FCM && request.targetCount() != 1) {
                throw new InvalidPreparedCampaignSizeException();
            }
        }
        try {
            return new Creation(store.create(request, key, preparedProvider), false);
        } catch (DuplicateKeyException duplicate) {
            Campaign existing = store.findByKey(key).orElseThrow(() -> duplicate);
            if (!existing.name().equals(request.name()) || !existing.title().equals(request.title())
                    || !existing.body().equals(request.body()) || existing.targetCount() != request.targetCount()
                    || !Objects.equals(existing.scheduledAt(), request.scheduledAt())
                    || existing.deliveryMode() != request.requestedMode()
                    || (existing.deliveryMode() == Campaign.DeliveryMode.PREPARED
                    && !store.preparedFor(existing.campaignId(), preparedProvider))) {
                throw new IdempotencyConflictException();
            }
            return new Creation(existing, true);
        }
    }

    public Campaign get(UUID id) { return store.find(id).orElseThrow(CampaignNotFoundException::new); }

    public CampaignAudiencePage audience(UUID id, long after, int limit) {
        return SyntheticCampaignAudience.read(get(id), after, limit);
    }

    public CampaignStore.Start start(UUID id) { return store.start(id, preparedProvider); }
}
