package dev.jinhyeon.notificationlab.campaign.prepared;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import dev.jinhyeon.notificationlab.campaign.Campaign;
import dev.jinhyeon.notificationlab.config.FcmLabProperties;
import dev.jinhyeon.notificationlab.config.ProviderProperties;
import dev.jinhyeon.notificationlab.provider.FcmPushProvider.Rejection;
import dev.jinhyeon.notificationprotocol.PreparedPushBatch;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.stream.IntStream;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Profile;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

@Repository
@Profile("!memory & !sync")
@ConditionalOnProperty(name = "app.traffic.lane", havingValue = "CAMPAIGN")
public class PreparedCampaignBatches {
    private static final int MAX_PUBLISH_FAILURES = 10;
    private final JdbcTemplate jdbc;
    private final ObjectMapper mapper;
    private final boolean mockFcm;

    public PreparedCampaignBatches(JdbcTemplate jdbc, ObjectMapper mapper) {
        this(jdbc, mapper, Optional.empty());
    }

    @Autowired
    public PreparedCampaignBatches(JdbcTemplate jdbc, ObjectMapper mapper, Optional<FcmLabProperties> fcm) {
        this.jdbc = jdbc;
        this.mapper = mapper;
        this.mockFcm = fcm.map(FcmLabProperties::mockPort).isPresent();
    }

    record Key(UUID campaignId, int batch) { }
    enum DeliveryStatus { PENDING, RETRY_WAIT, REJECTED, QUARANTINED, ACCEPTED, ACCEPTANCE_UNKNOWN }
    record Batch(PreparedPushBatch.Plan plan, byte[] payload, byte[] digest, DeliveryStatus status,
                 int fcmRejections, boolean fcmRetryDue) { }
    record FcmReceipt(UUID notificationId, String providerMessageId) { }
    record FcmAcceptanceSnapshot(double unresolved, double oldestWaitSeconds,
                                 double quarantined, double quarantinedLastMinute) { }
    enum Reconciliation { RECORDED, ALREADY_RECORDED, NO_UNCONFIRMED_BATCH, CONFLICTING_RECEIPT }

    @Transactional(propagation = Propagation.MANDATORY)
    public void prepare(Campaign campaign, ProviderProperties.Mode provider) {
        var plan = new PreparedPushBatch.Plan(campaign.campaignId(), campaign.targetCount(), PreparedPushBatch.PAGE_SIZE);
        String message;
        try {
            message = mapper.writeValueAsString(Map.of("title", campaign.title(), "body", campaign.body()));
        } catch (JsonProcessingException failure) {
            throw new IllegalStateException("Cannot encode prepared campaign content", failure);
        }
        var pages = IntStream.range(0, plan.batches()).boxed().toList();
        jdbc.batchUpdate("""
                INSERT INTO prepared_campaign_batch (campaign_id, batch_no, payload, request_hash, provider_kind)
                VALUES (?, ?, ?, ?, ?)
                """, pages, 32, (statement, page) -> {
            byte[] payload = PreparedPushBatch.request(plan, page, message);
            statement.setString(1, campaign.campaignId().toString());
            statement.setInt(2, page);
            statement.setBytes(3, payload);
            statement.setBytes(4, PreparedPushBatch.hash(payload));
            statement.setString(5, provider.name());
        });
        if (mockFcm && jdbc.update("""
                UPDATE prepared_campaign_batch SET fcm_mock_only=TRUE
                WHERE campaign_id=? AND batch_no=0 AND provider_kind='FCM'
                """, campaign.campaignId().toString()) != 1) {
            throw new IllegalStateException("Missing prepared mock FCM batch");
        }
    }

    public boolean isBoundTo(UUID campaignId, ProviderProperties.Mode provider) {
        if (provider == ProviderProperties.Mode.FCM) {
            return Boolean.TRUE.equals(jdbc.queryForObject("""
                    SELECT EXISTS (SELECT 1 FROM prepared_campaign_batch
                        WHERE campaign_id=? AND batch_no=0 AND provider_kind='FCM' AND fcm_mock_only=?)
                    """, Boolean.class, campaignId.toString(), mockFcm));
        }
        return Boolean.TRUE.equals(jdbc.queryForObject("""
                SELECT EXISTS (SELECT 1 FROM prepared_campaign_batch
                    WHERE campaign_id=? AND batch_no=0 AND provider_kind=?)
                """, Boolean.class, campaignId.toString(), provider.name()));
    }

    List<Key> due(ProviderProperties.Mode provider, int limit) {
        return jdbc.query("""
                SELECT b.campaign_id, b.batch_no
                FROM prepared_campaign_batch b JOIN campaign c ON c.campaign_id = b.campaign_id
                WHERE b.provider_kind=? AND b.fcm_mock_only=? AND b.published_at IS NULL AND b.publish_failures < ?
                    AND c.start_requested_at IS NOT NULL AND c.prepared_at IS NOT NULL
                    AND (c.scheduled_at IS NULL OR c.scheduled_at <= UTC_TIMESTAMP(6))
                ORDER BY c.start_requested_at, b.campaign_id, b.batch_no LIMIT ?
                """, (row, index) -> new Key(UUID.fromString(row.getString(1)), row.getInt(2)),
                provider.name(), mockFcm, MAX_PUBLISH_FAILURES, limit);
    }

    void published(Key key) {
        jdbc.update("""
                UPDATE prepared_campaign_batch SET published_at=UTC_TIMESTAMP(6)
                WHERE campaign_id=? AND batch_no=? AND published_at IS NULL
                """, key.campaignId().toString(), key.batch());
    }

    void publishFailed(Key key) {
        jdbc.update("""
                UPDATE prepared_campaign_batch SET publish_failures=publish_failures+1
                WHERE campaign_id=? AND batch_no=? AND published_at IS NULL AND publish_failures < ?
                """, key.campaignId().toString(), key.batch(), MAX_PUBLISH_FAILURES);
    }

    Batch read(Key key, ProviderProperties.Mode provider) {
        return jdbc.query("""
                SELECT c.target_count, b.payload, b.request_hash, b.delivery_status, b.fcm_rejections,
                    b.fcm_retry_at <= UTC_TIMESTAMP(6) AS fcm_retry_due
                FROM prepared_campaign_batch b JOIN campaign c ON c.campaign_id = b.campaign_id
                WHERE b.campaign_id=? AND b.batch_no=? AND b.provider_kind=? AND b.fcm_mock_only=?
                    AND c.start_requested_at IS NOT NULL
                    AND (c.scheduled_at IS NULL OR c.scheduled_at <= UTC_TIMESTAMP(6))
                """, (row, index) -> new Batch(new PreparedPushBatch.Plan(key.campaignId(), row.getInt(1),
                        PreparedPushBatch.PAGE_SIZE), row.getBytes(2), row.getBytes(3), DeliveryStatus.valueOf(row.getString(4)),
                        row.getInt(5), row.getBoolean(6)),
                key.campaignId().toString(), key.batch(), provider.name(), mockFcm).stream().findFirst()
                .orElseThrow(() -> new IllegalStateException("No released prepared campaign batch"));
    }

    // Commit before HTTP. A lost response or a failed outcome write must not reopen this attempt.
    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public boolean claimFcmSend(Key key, int previousRejections) {
        try {
            jdbc.update("""
                    INSERT INTO prepared_fcm_send_claim (campaign_id, attempt_no, claimed_at)
                    VALUES (?, ?, UTC_TIMESTAMP(6))
                    """, key.campaignId().toString(), previousRejections + 1);
            return true;
        } catch (DuplicateKeyException alreadyClaimed) {
            return false;
        }
    }

    @Transactional
    public void recordFcmRejection(Key key, int previousRejections, Rejection rejection) {
        long delayMicros = rejection.retryDelay().toMillis() * 1000;
        int changed = jdbc.update("""
                UPDATE prepared_campaign_batch
                SET fcm_last_rejection=?, fcm_rejections=fcm_rejections+1,
                    fcm_retry_at=TIMESTAMPADD(MICROSECOND, NULLIF(?, 0), UTC_TIMESTAMP(6))
                WHERE campaign_id=? AND batch_no=? AND provider_kind='FCM' AND fcm_rejections=?
                    AND accepted_at IS NULL AND fcm_acceptance_unknown_at IS NULL
                    AND (fcm_rejections=0 OR fcm_retry_at <= UTC_TIMESTAMP(6))
                """, rejection.httpStatus(), delayMicros, key.campaignId().toString(), key.batch(), previousRejections);
        if (changed != 1) throw new IllegalStateException("Stale prepared FCM rejection");
    }

    // Commit the rejection first. If isolation fails, redelivery can finish it without another POST.
    @Transactional
    public void quarantineExhaustedFcm(Key key) {
        int changed = jdbc.update("""
                UPDATE prepared_campaign_batch SET fcm_quarantined_at=UTC_TIMESTAMP(6)
                WHERE campaign_id=? AND batch_no=? AND provider_kind='FCM'
                    AND delivery_status='REJECTED' AND fcm_rejections=3
                """, key.campaignId().toString(), key.batch());
        if (changed == 0 && read(key, ProviderProperties.Mode.FCM).status() != DeliveryStatus.QUARANTINED) {
            throw new IllegalStateException("Cannot quarantine prepared FCM batch without three confirmed rejections");
        }
    }

    @Transactional
    public void recordFcmAcceptanceUnknown(Key key, int previousRejections) {
        jdbc.update("""
                UPDATE prepared_campaign_batch SET fcm_acceptance_unknown_at=UTC_TIMESTAMP(6), fcm_retry_at=NULL
                WHERE campaign_id=? AND batch_no=? AND provider_kind='FCM' AND fcm_rejections=?
                    AND delivery_status IN ('PENDING', 'RETRY_WAIT')
                """, key.campaignId().toString(), key.batch(), previousRejections);
    }

    FcmAcceptanceSnapshot fcmAcceptanceSnapshot() {
        // Only these two states contribute. Reconciled rows retain their original unknown timestamp.
        return jdbc.queryForObject("""
                SELECT COUNT(fcm_acceptance_unknown_at) AS unresolved_count,
                    COALESCE(TIMESTAMPDIFF(MICROSECOND, MIN(fcm_acceptance_unknown_at), UTC_TIMESTAMP(6)), 0)
                        AS oldest_wait_micros,
                    COUNT(fcm_quarantined_at) AS quarantined_count,
                    COUNT(CASE WHEN fcm_quarantined_at > UTC_TIMESTAMP(6) - INTERVAL 1 MINUTE
                        AND fcm_quarantined_at <= UTC_TIMESTAMP(6) THEN 1 END) AS quarantined_last_minute
                FROM prepared_campaign_batch
                WHERE provider_kind = 'FCM' AND delivery_status IN ('ACCEPTANCE_UNKNOWN', 'QUARANTINED')
                """, (row, index) -> new FcmAcceptanceSnapshot(row.getLong("unresolved_count"),
                Math.max(0, row.getLong("oldest_wait_micros")) / 1_000_000.0,
                row.getLong("quarantined_count"), row.getLong("quarantined_last_minute")));
    }

    boolean canResumeFcm(Key key) {
        return Boolean.TRUE.equals(jdbc.queryForObject("""
                SELECT EXISTS (SELECT 1 FROM prepared_campaign_batch
                    WHERE campaign_id=? AND batch_no=? AND provider_kind='FCM'
                        AND (delivery_status IN ('ACCEPTED', 'QUARANTINED', 'REJECTED')
                            OR fcm_retry_at <= UTC_TIMESTAMP(6)))
                """, Boolean.class, key.campaignId().toString(), key.batch()));
    }

    Reconciliation reconcileFcmAcceptance(UUID campaignId, byte[] receipt) {
        // The command holds this row lock until the receipt transaction commits.
        var matching = jdbc.query("""
                SELECT b.receipt FROM prepared_campaign_batch b JOIN campaign c ON c.campaign_id=b.campaign_id
                WHERE b.campaign_id=? AND b.batch_no=0 AND b.provider_kind='FCM'
                    AND b.fcm_acceptance_unknown_at IS NOT NULL AND c.delivery_mode='PREPARED' AND c.target_count=1
                FOR UPDATE OF b
                """, (row, index) -> row.getBytes("receipt"), campaignId.toString());
        if (matching.isEmpty()) return Reconciliation.NO_UNCONFIRMED_BATCH;
        byte[] saved = matching.getFirst();
        if (saved != null) {
            return Arrays.equals(saved, receipt) ? Reconciliation.ALREADY_RECORDED : Reconciliation.CONFLICTING_RECEIPT;
        }
        complete(new Key(campaignId, 0), Instant.now(), receipt, false);
        return Reconciliation.RECORDED;
    }

    @Transactional
    public void complete(Key key, Instant acceptedAt, byte[] receipt, boolean replayed) {
        int updated = jdbc.update("""
                UPDATE prepared_campaign_batch SET receipt=?, accepted_at=?, replayed=?, fcm_retry_at=NULL
                WHERE campaign_id=? AND batch_no=? AND receipt IS NULL AND delivery_status NOT IN ('REJECTED', 'QUARANTINED')
                """, receipt, LocalDateTime.ofInstant(acceptedAt, ZoneOffset.UTC), replayed,
                key.campaignId().toString(), key.batch());
        if (updated == 0) {
            byte[] recorded = jdbc.queryForObject("""
                    SELECT receipt FROM prepared_campaign_batch WHERE campaign_id=? AND batch_no=?
                    """, byte[].class, key.campaignId().toString(), key.batch());
            if (!Arrays.equals(recorded, receipt)) throw new IllegalStateException("Conflicting prepared campaign receipt");
        }
    }
}
