package dev.jinhyeon.notificationlab.campaign.prepared;

import dev.jinhyeon.notificationlab.campaign.prepared.PreparedFcmQuarantineService.Quarantine;
import dev.jinhyeon.notificationlab.campaign.prepared.PreparedFcmQuarantineService.Redrive;
import dev.jinhyeon.notificationlab.deadletter.RedriveRequest;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Profile;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.stereotype.Repository;

@Repository
@Profile("!memory & !sync")
@ConditionalOnProperty(name = "app.traffic.lane", havingValue = "CAMPAIGN")
class PreparedFcmQuarantineStore {
    private static final String SELECT = """
            SELECT b.campaign_id, b.fcm_quarantined_at, b.fcm_rejections, b.fcm_last_rejection,
                b.published_at IS NOT NULL AS published, parent.source_campaign_id AS parent_id,
                r.target_campaign_id, r.reason, r.acknowledged, r.requested_at, t.delivery_status AS target_status
            FROM prepared_campaign_batch b
            LEFT JOIN prepared_fcm_redrive parent ON parent.target_campaign_id=b.campaign_id
            LEFT JOIN prepared_fcm_redrive r ON r.source_campaign_id=b.campaign_id
            LEFT JOIN prepared_campaign_batch t ON t.campaign_id=r.target_campaign_id AND t.batch_no=0
            WHERE b.batch_no=0 AND b.provider_kind='FCM' AND b.fcm_mock_only=TRUE AND b.delivery_status='QUARANTINED'
            """;

    private static final RowMapper<Quarantine> MAPPER = (row, index) -> {
        var id = UUID.fromString(row.getString("campaign_id"));
        var target = row.getString("target_campaign_id");
        var parent = row.getString("parent_id");
        var redrive = target == null ? null : new Redrive(id, UUID.fromString(target),
                RedriveRequest.Reason.valueOf(row.getString("reason")), row.getBoolean("acknowledged"),
                row.getObject("requested_at", LocalDateTime.class).toInstant(ZoneOffset.UTC));
        return new Quarantine(id, row.getObject("fcm_quarantined_at", LocalDateTime.class).toInstant(ZoneOffset.UTC),
                row.getInt("fcm_rejections"), row.getInt("fcm_last_rejection"),
                parent == null ? null : UUID.fromString(parent),
                row.getBoolean("published") && parent == null && target == null, redrive, row.getString("target_status"));
    };

    private final JdbcTemplate jdbc;

    PreparedFcmQuarantineStore(JdbcTemplate jdbc) { this.jdbc = jdbc; }

    List<Quarantine> list(UUID after) {
        return jdbc.query(SELECT + " AND b.campaign_id > ? ORDER BY b.campaign_id LIMIT 50",
                MAPPER, after == null ? "" : after.toString());
    }

    Optional<Quarantine> find(UUID id) {
        return jdbc.query(SELECT + " AND b.campaign_id=?", MAPPER, id.toString()).stream().findFirst();
    }

    boolean lockSource(UUID id) {
        return !jdbc.query("""
                SELECT b.campaign_id FROM prepared_campaign_batch b JOIN campaign c ON c.campaign_id=b.campaign_id
                WHERE b.campaign_id=? AND b.batch_no=0 AND b.provider_kind='FCM' AND b.fcm_mock_only=TRUE
                    AND b.delivery_status='QUARANTINED' AND b.published_at IS NOT NULL
                    AND c.delivery_mode='PREPARED' AND c.target_count=1 AND c.start_requested_at IS NOT NULL
                FOR UPDATE OF b
                """, (row, index) -> row.getString(1), id.toString()).isEmpty();
    }

    void record(UUID source, UUID target, RedriveRequest request) {
        jdbc.update("""
                INSERT INTO prepared_fcm_redrive
                    (source_campaign_id, target_campaign_id, reason, acknowledged, requested_at)
                VALUES (?, ?, ?, ?, UTC_TIMESTAMP(6))
                """, source.toString(), target.toString(), request.reason().name(), request.acknowledgePossibleDuplicate());
    }
}
