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
    private static final int MAX_TARGETS_PER_CAMPAIGN = 200 * CampaignChunk.SIZE;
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
        int limit = Math.min(campaign.targetCount(), MAX_TARGETS_PER_CAMPAIGN);
        reads.increment();
        var rows = jdbc.query("""
                SELECT target_ordinal, notification_id, task_id, event_id
                FROM campaign_target WHERE campaign_id = ? AND target_ordinal <= ?
                ORDER BY target_ordinal
                """, (row, index) -> new PreparedTarget(row.getLong(1), UUID.fromString(row.getString(2)),
                UUID.fromString(row.getString(3)), UUID.fromString(row.getString(4))), campaign.id().toString(), limit);
        if (rows.size() != limit) throw new IllegalStateException("Incomplete prepared campaign");
        Map<CampaignChunk, List<WorkerStore.ChunkTarget>> chunks = new ConcurrentHashMap<>();
        for (int offset = 0; offset < limit; offset += CampaignChunk.SIZE) {
            int count = Math.min(CampaignChunk.SIZE, limit - offset);
            var chunk = new CampaignChunk(campaign.id(), offset + 1L, count);
            UUID eventId = chunk.eventId();
            List<WorkerStore.ChunkTarget> targets = new ArrayList<>(count);
            long ordinal = chunk.firstOrdinal();
            for (var row : rows.subList(offset, offset + count)) {
                if (row.ordinal() != ordinal++ || !eventId.equals(row.eventId())) {
                    throw new IllegalStateException("Invalid prepared campaign chunk");
                }
                // The list only supplies candidates. The database claim still checks live state and ownership.
                targets.add(new WorkerStore.ChunkTarget(row.ordinal(), row.notificationId(), row.taskId(), true));
            }
            chunks.put(chunk, List.copyOf(targets));
        }
        return chunks;
    }

    private record UpcomingCampaign(UUID id, Instant scheduledAt, int targetCount) { }

    private record PreparedTarget(long ordinal, UUID notificationId, UUID taskId, UUID eventId) { }

    private record PreparedCampaign(Instant expiresAt, Map<CampaignChunk, List<WorkerStore.ChunkTarget>> chunks) { }
}
