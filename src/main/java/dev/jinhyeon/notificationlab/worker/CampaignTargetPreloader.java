package dev.jinhyeon.notificationlab.worker;

import dev.jinhyeon.notificationlab.campaign.CampaignChunk;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Clock;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Profile;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
@Profile("!memory & !sync")
@ConditionalOnProperty(name = "app.traffic.lane", havingValue = "CAMPAIGN")
@ConditionalOnProperty(name = "app.async.worker-enabled", havingValue = "true", matchIfMissing = true)
@ConditionalOnProperty(name = "app.worker.campaign-preload-enabled", havingValue = "true")
class CampaignTargetPreloader {
    private static final int MAX_CAMPAIGNS = 2;
    private static final int MAX_CHUNKS_PER_CAMPAIGN = 200;
    private static final int LOOKAHEAD_SECONDS = 180;
    private static final int RETAIN_SECONDS = 120;

    private final JdbcTemplate jdbc;
    private final Clock clock;
    private final Counter reads;
    private final Counter loadedChunks;
    private final Counter failures;
    private final Map<UUID, PreparedCampaign> cache = new ConcurrentHashMap<>();

    CampaignTargetPreloader(JdbcTemplate jdbc, Clock clock, MeterRegistry registry) {
        this.jdbc = jdbc;
        this.clock = clock;
        this.reads = registry.counter("notification.worker.campaign.preload.db.reads");
        this.loadedChunks = registry.counter("notification.worker.campaign.preload.loaded.chunks");
        this.failures = registry.counter("notification.worker.campaign.preload.failures");
    }

    // Each process consumes its own copy once. Redelivery can use the durable lookup.
    List<WorkerStore.ChunkTarget> take(CampaignChunk chunk) {
        var prepared = cache.get(chunk.campaignId());
        if (prepared == null || !clock.instant().isBefore(prepared.expiresAt())) return null;
        return prepared.chunks().remove(chunk);
    }

    @Scheduled(fixedDelayString = "${app.worker.campaign-preload-discovery-delay-ms:10000}")
    synchronized void preloadUpcoming() {
        Instant now = clock.instant();
        cache.values().removeIf(entry -> !now.isBefore(entry.expiresAt()));
        if (cache.size() >= MAX_CAMPAIGNS) return;
        try {
            reads.increment();
            var upcoming = jdbc.query("""
                    SELECT campaign_id, scheduled_at, target_count
                    FROM campaign
                    WHERE scheduled_at > UTC_TIMESTAMP(6)
                      AND scheduled_at <= TIMESTAMPADD(SECOND, ?, UTC_TIMESTAMP(6))
                      AND prepared_at IS NOT NULL
                      AND delivery_mode = 'STANDARD'
                    ORDER BY scheduled_at, campaign_id LIMIT ?
                    """, (row, index) -> new UpcomingCampaign(UUID.fromString(row.getString(1)),
                    row.getObject(2, LocalDateTime.class).toInstant(ZoneOffset.UTC), row.getInt(3)),
                    LOOKAHEAD_SECONDS, MAX_CAMPAIGNS);
            for (var campaign : upcoming) {
                if (cache.size() >= MAX_CAMPAIGNS) break;
                if (cache.containsKey(campaign.id())) continue;
                var chunks = loadChunks(campaign);
                if (clock.instant().isBefore(campaign.scheduledAt())) {
                    cache.put(campaign.id(), new PreparedCampaign(campaign.scheduledAt().plusSeconds(RETAIN_SECONDS), chunks));
                    loadedChunks.increment(chunks.size());
                }
            }
        } catch (DataAccessException | IllegalArgumentException | IllegalStateException failure) {
            // A failed prefetch leaves processing on the existing durable path.
            failures.increment();
        }
    }

    private Map<CampaignChunk, List<WorkerStore.ChunkTarget>> loadChunks(UpcomingCampaign campaign) {
        int chunkLimit = Math.min(MAX_CHUNKS_PER_CAMPAIGN, Math.ceilDiv(campaign.targetCount(), CampaignChunk.SIZE));
        reads.increment();
        // Prepared campaigns release their events as PENDING. Use the relay's claim order before the due time.
        var rows = jdbc.query("""
                SELECT target.target_ordinal, target.notification_id, target.task_id, target.event_id
                FROM (
                    SELECT event_id
                    FROM outbox_event
                    WHERE scheduled_campaign_id = ? AND traffic_class = 'CAMPAIGN'
                      AND status = 'PENDING' AND event_type = ?
                    ORDER BY available_at, event_id LIMIT ?
                ) upcoming
                JOIN campaign_target target ON target.event_id = upcoming.event_id
                WHERE target.campaign_id = ?
                ORDER BY target.target_ordinal
                """, (row, index) -> new PreparedTarget(row.getLong(1), UUID.fromString(row.getString(2)),
                UUID.fromString(row.getString(3)), UUID.fromString(row.getString(4))),
                campaign.id().toString(), CampaignChunk.EVENT_TYPE, chunkLimit, campaign.id().toString());
        Map<CampaignChunk, List<WorkerStore.ChunkTarget>> chunks = new ConcurrentHashMap<>();
        for (int offset = 0; offset < rows.size();) {
            long firstOrdinal = rows.get(offset).ordinal();
            int count = (int) Math.min(CampaignChunk.SIZE, campaign.targetCount() - firstOrdinal + 1);
            var chunk = new CampaignChunk(campaign.id(), firstOrdinal, count);
            int end = offset + count;
            if (end > rows.size()) throw new IllegalStateException("Incomplete prepared campaign chunk");
            UUID eventId = chunk.eventId();
            List<WorkerStore.ChunkTarget> targets = new ArrayList<>(count);
            long ordinal = chunk.firstOrdinal();
            for (var row : rows.subList(offset, end)) {
                if (row.ordinal() != ordinal++ || !eventId.equals(row.eventId())) {
                    throw new IllegalStateException("Invalid prepared campaign chunk");
                }
                // The list only supplies candidates. The database claim still checks live state and ownership.
                targets.add(new WorkerStore.ChunkTarget(row.ordinal(), row.notificationId(), row.taskId(), true));
            }
            chunks.put(chunk, List.copyOf(targets));
            offset = end;
        }
        if (chunks.size() != chunkLimit) throw new IllegalStateException("Incomplete prepared campaign");
        return chunks;
    }

    private record UpcomingCampaign(UUID id, Instant scheduledAt, int targetCount) { }

    private record PreparedTarget(long ordinal, UUID notificationId, UUID taskId, UUID eventId) { }

    private record PreparedCampaign(Instant expiresAt, Map<CampaignChunk, List<WorkerStore.ChunkTarget>> chunks) { }
}
