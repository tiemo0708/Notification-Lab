package dev.jinhyeon.notificationlab.worker;

import dev.jinhyeon.notificationlab.campaign.CampaignChunk;
import dev.jinhyeon.notificationlab.config.TrafficProperties;
import dev.jinhyeon.notificationlab.notification.Notification;
import dev.jinhyeon.notificationlab.notification.NotificationStatus;
import dev.jinhyeon.notificationlab.notification.NotificationStore;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Profile;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;

@Repository
@Profile("!memory & !sync")
public class WorkerStore {
    private final JdbcTemplate jdbc;
    private final NotificationStore notifications;
    private final RetryPolicy retries;
    private final TrafficProperties traffic;
    private final boolean guardedCampaignResultUpdate;

    public WorkerStore(JdbcTemplate jdbc, NotificationStore notifications, RetryPolicy retries, TrafficProperties traffic,
                       @Value("${app.worker.campaign-guarded-result-update-enabled:false}") boolean guardedCampaignResultUpdate) {
        this.jdbc = jdbc;
        this.notifications = notifications;
        this.retries = retries;
        this.traffic = traffic;
        this.guardedCampaignResultUpdate = guardedCampaignResultUpdate && traffic.lane() == TrafficProperties.Lane.CAMPAIGN;
    }

    public enum Disposition { SEND, EXHAUSTED, NEEDS_PERMIT }
    public record Claim(Notification notification, Disposition disposition) {
        public boolean send() { return disposition == Disposition.SEND; }
        public boolean needsPermit() { return disposition == Disposition.NEEDS_PERMIT; }
    }
    private record Task(String id, int attempts, int limit, int generation) { }

    record ChunkTarget(long ordinal, UUID notificationId, UUID taskId, boolean pending) { }

    /** A positive snapshot only permits a quota request. The later locking claim authorizes the send. */
    @Transactional(readOnly = true)
    public boolean campaignTargetsNeedPermits(UUID eventId, List<ChunkTarget> targets) {
        if (targets.isEmpty() || targets.size() > CampaignPermitPrecheck.MAX_TARGETS) {
            throw new IllegalArgumentException("Invalid campaign precheck size");
        }
        String pairs = String.join(", ", Collections.nCopies(targets.size(), "(?, ?)"));
        var params = new ArrayList<String>(1 + 2 * targets.size());
        params.add(eventId.toString());
        for (var target : targets) {
            params.add(target.notificationId().toString());
            params.add(target.taskId().toString());
        }
        int eligible = jdbc.queryForObject("""
                SELECT COUNT(*) FROM campaign_target c
                JOIN outbox_event o ON o.event_id = c.event_id AND o.event_type = 'CAMPAIGN_CHUNK_REQUESTED'
                JOIN notification n ON n.notification_id = c.notification_id AND n.traffic_class = 'CAMPAIGN'
                JOIN delivery_task t ON t.task_id = c.task_id AND t.notification_id = n.notification_id
                WHERE c.event_id = ? AND (c.notification_id, c.task_id) IN (%s)
                  AND n.status = 'QUEUED' AND t.retry_generation = o.retry_generation
                  AND t.attempt_count < t.max_attempts
                """.formatted(pairs), Integer.class, params.toArray());
        return eligible == targets.size();
    }

    @Transactional(readOnly = true)
    public List<ChunkTarget> campaignTargets(CampaignChunk chunk) {
        if (traffic.lane() != TrafficProperties.Lane.CAMPAIGN) {
            throw new IllegalStateException("Campaign chunk reached the wrong lane");
        }
        var targets = jdbc.query("""
                SELECT c.target_ordinal, c.notification_id, c.task_id,
                    t.retry_generation=0 AND n.status IN ('QUEUED', 'PROCESSING', 'WAITING_RETRY') AS pending
                FROM campaign_target c JOIN outbox_event o ON o.event_id=c.event_id
                JOIN notification n ON n.notification_id=c.notification_id AND n.traffic_class='CAMPAIGN'
                JOIN delivery_task t ON t.task_id=c.task_id AND t.notification_id=n.notification_id
                WHERE c.event_id=? AND c.campaign_id=? AND o.event_type='CAMPAIGN_CHUNK_REQUESTED'
                ORDER BY c.target_ordinal LIMIT ?
                """, (rs, row) -> new ChunkTarget(rs.getLong(1), UUID.fromString(rs.getString(2)),
                UUID.fromString(rs.getString(3)), rs.getBoolean(4)),
                chunk.eventId().toString(), chunk.campaignId().toString(), CampaignChunk.SIZE + 1);
        if (targets.size() != chunk.targetCount()) throw new IllegalStateException("Campaign chunk size mismatch");
        long ordinal = chunk.firstOrdinal();
        for (var target : targets) {
            if (target.ordinal() != ordinal++) throw new IllegalStateException("Campaign chunk target mismatch");
        }
        return targets;
    }

    @Transactional
    public Optional<Claim> claim(UUID id, UUID eventId, String token) {
        return claim(id, eventId, token, null);
    }

    @Transactional
    public Optional<Claim> claim(UUID id, UUID eventId, String token, UUID expectedTaskId) {
        return claim(id, eventId, token, expectedTaskId, true);
    }

    @Transactional
    public Optional<Claim> claim(UUID id, UUID eventId, String token, UUID expectedTaskId, boolean sendPermitted) {
        return claim(id, eventId, token, expectedTaskId, sendPermitted, false);
    }

    @Transactional
    public Optional<Claim> claim(UUID id, UUID eventId, String token, UUID expectedTaskId,
                                 boolean sendPermitted, boolean grouped) {
        try {
            return claimInTransaction(id, eventId, token, expectedTaskId, sendPermitted, grouped);
        } catch (DataAccessException failure) {
            // A commit error from the transaction proxy has an uncertain outcome.
            if (WorkerDatabaseUnavailable.isConnectionFailure(failure)) throw new WorkerDatabaseUnavailable();
            throw failure;
        }
    }

    private Optional<Claim> claimInTransaction(UUID id, UUID eventId, String token, UUID expectedTaskId,
                                              boolean sendPermitted, boolean grouped) {
        // One lock order for every claim/completion; no provider I/O while this lock is held.
        var roles = jdbc.queryForList("SELECT traffic_class FROM notification WHERE notification_id = ? FOR UPDATE",
                String.class, id.toString());
        if (roles.isEmpty()) throw new IllegalStateException("Unknown notification");
        if (!traffic.lane().name().equals(roles.getFirst())) {
            throw new IllegalStateException("Worker traffic class mismatch");
        }
        Notification notification = notifications.find(id).orElseThrow();
        var events = grouped ? jdbc.queryForList("""
                SELECT o.retry_generation FROM campaign_target c JOIN outbox_event o ON o.event_id = c.event_id
                WHERE c.notification_id = ? AND c.event_id = ? AND o.event_type = 'CAMPAIGN_CHUNK_REQUESTED'
                """, Integer.class, id.toString(), eventId.toString()) : jdbc.queryForList("""
                SELECT retry_generation FROM outbox_event WHERE event_id = ? AND notification_id = ?
                    AND event_type IN ('NOTIFICATION_REQUESTED', 'NOTIFICATION_RETRY')
                """, Integer.class, eventId.toString(), id.toString());
        if (events.size() != 1) throw new IllegalStateException("Unknown notification event");
        Task task = task(id);
        if (expectedTaskId != null && !expectedTaskId.toString().equals(task.id())) {
            throw new IllegalStateException("Task identity mismatch");
        }
        if (events.getFirst() < task.generation()) return Optional.empty(); // A durable successor owns this work.
        if (events.getFirst() > task.generation()) throw new IllegalStateException("Future retry generation");
        if (notification.status() != NotificationStatus.QUEUED && notification.status() != NotificationStatus.PROCESSING
                && notification.status() != NotificationStatus.WAITING_RETRY) {
            return Optional.empty(); // Completed replay never consumes an attempt.
        }
        if (notification.status() == NotificationStatus.WAITING_RETRY) {
            Boolean due = jdbc.queryForObject("""
                    SELECT next_attempt_at <= UTC_TIMESTAMP(6) FROM delivery_task WHERE task_id = ?
                    """, Boolean.class, task.id());
            if (!Boolean.TRUE.equals(due)) throw new IllegalStateException("Retry is not due");
        }
        if (notification.status() == NotificationStatus.PROCESSING) {
            Boolean expired = jdbc.queryForObject("""
                    SELECT worker_lease_until <= UTC_TIMESTAMP(6) FROM notification WHERE notification_id = ?
                    """, Boolean.class, id.toString());
            if (!Boolean.TRUE.equals(expired)) throw new IllegalStateException("Worker lease is active or absent");
        }
        // Return before any writes. Redis admission happens after this transaction releases its locks.
        // The next claim revalidates identity/generation/status/lease under the same lock order.
        if (task.attempts() < task.limit() && !sendPermitted) {
            return Optional.of(new Claim(notification, Disposition.NEEDS_PERMIT));
        }
        if (notification.status() == NotificationStatus.PROCESSING) {
            jdbc.update("""
                    UPDATE delivery_attempt SET outcome = 'UNKNOWN', error_code = 'OUTCOME_UNKNOWN',
                        completed_at = UTC_TIMESTAMP(6) WHERE task_id = ? AND outcome = 'STARTED'
                    """, task.id());
        }
        if (task.attempts() >= task.limit()) {
            jdbc.update("""
                    UPDATE notification SET status = 'INTERNAL_FAILURE', error_code = 'ATTEMPTS_EXHAUSTED',
                        completed_at = UTC_TIMESTAMP(6), worker_token = NULL, worker_lease_until = NULL
                    WHERE notification_id = ?
                    """, id.toString());
            jdbc.update("UPDATE delivery_task SET next_attempt_at = NULL WHERE task_id = ?", task.id());
            Notification exhausted = notifications.find(id).orElseThrow();
            deadLetter(exhausted, task);
            return Optional.of(new Claim(exhausted, Disposition.EXHAUSTED));
        }
        jdbc.update("""
                UPDATE notification SET status = 'PROCESSING', worker_token = ?, error_code = NULL,
                    worker_lease_until = TIMESTAMPADD(SECOND, 30, UTC_TIMESTAMP(6)) WHERE notification_id = ?
                """, token, id.toString());
        jdbc.update("UPDATE delivery_task SET attempt_count = attempt_count + 1, next_attempt_at = NULL WHERE task_id = ?", task.id());
        jdbc.update("""
                INSERT INTO delivery_attempt (task_id, attempt_no, lease_token, outcome, started_at)
                VALUES (?, ?, ?, 'STARTED', UTC_TIMESTAMP(6))
                """, task.id(), task.attempts() + 1, token);
        return Optional.of(new Claim(notifications.find(id).orElseThrow(), Disposition.SEND));
    }

    private Task task(UUID id) {
        return jdbc.queryForObject("""
                SELECT task_id, attempt_count, max_attempts, retry_generation
                FROM delivery_task WHERE notification_id = ? FOR UPDATE
                """, (rs, row) -> new Task(rs.getString(1), rs.getInt(2), rs.getInt(3), rs.getInt(4)), id.toString());
    }

    /** True means the failed attempt and its durable successor were committed together. */
    @Transactional
    public boolean complete(Notification result, String token) {
        Task task;
        boolean retry = false;
        if (guardedCampaignResultUpdate && result.status() == NotificationStatus.PROVIDER_ACCEPTED) {
            // The guarded update acquires the notification lock before the task lock.
            updateNotificationResult(result, token, false);
            task = task(result.notificationId());
        } else {
            lockOwnedNotification(result.notificationId(), token);
            task = task(result.notificationId());
            retry = retries.shouldRetry(result.status(), task.attempts(), task.limit());
            updateNotificationResult(result, token, retry);
        }
        int recorded = jdbc.update("""
                UPDATE delivery_attempt SET outcome = ?, error_code = ?, completed_at = ?
                WHERE task_id = ? AND lease_token = ? AND outcome = 'STARTED'
                """, result.status().name(), result.errorCode(), LocalDateTime.ofInstant(result.completedAt(), ZoneOffset.UTC),
                task.id(), token);
        if (recorded != 1) throw new IllegalStateException("Attempt history was not recorded");
        if (retry) {
            jdbc.update("""
                    UPDATE delivery_task SET retry_generation = retry_generation + 1,
                        next_attempt_at = TIMESTAMPADD(MICROSECOND, ?, UTC_TIMESTAMP(6)) WHERE task_id = ?
                    """, retries.delayMillis(task.attempts()) * 1000, task.id());
            String eventId = UUID.randomUUID().toString();
            jdbc.update("""
                    INSERT INTO outbox_event (event_id, notification_id, event_type, payload,
                        retry_generation, traffic_class, created_at, available_at)
                    SELECT ?, notification_id, 'NOTIFICATION_RETRY',
                        JSON_OBJECT('schemaVersion', 2, 'eventId', ?, 'notificationId', notification_id, 'taskId', task_id),
                        retry_generation, traffic_class, UTC_TIMESTAMP(6), next_attempt_at
                    FROM delivery_task JOIN notification USING(notification_id) WHERE task_id = ?
                    """, eventId, eventId, task.id());
        } else if (result.status() != NotificationStatus.PROVIDER_ACCEPTED) {
            deadLetter(result, task);
        }
        return retry;
    }

    private void lockOwnedNotification(UUID id, String token) {
        var owners = jdbc.queryForList("""
                SELECT worker_token FROM notification WHERE notification_id = ? AND status = 'PROCESSING' FOR UPDATE
                """, String.class, id.toString());
        if (owners.size() != 1 || !token.equals(owners.getFirst())) {
            throw new IllegalStateException("Worker ownership was lost");
        }
    }

    private void updateNotificationResult(Notification result, String token, boolean retry) {
        int changed = jdbc.update("""
                UPDATE notification SET status = ?, provider_message_id = ?, error_code = ?,
                    completed_at = ?, worker_token = NULL, worker_lease_until = NULL
                WHERE notification_id = ? AND status = 'PROCESSING' AND worker_token = CAST(? AS BINARY)
                """, retry ? "WAITING_RETRY" : result.status().name(), result.providerMessageId(), result.errorCode(),
                retry ? null : LocalDateTime.ofInstant(result.completedAt(), ZoneOffset.UTC),
                result.notificationId().toString(), token);
        if (changed != 1) throw new IllegalStateException("Worker ownership was lost");
    }

    // Called only inside the claim/completion transaction, before acknowledging the source record.
    private void deadLetter(Notification result, Task task) {
        String eventId = UUID.randomUUID().toString();
        int inserted = jdbc.update("""
                INSERT INTO outbox_event (event_id, notification_id, event_type, payload, traffic_class, created_at, available_at)
                SELECT ?, ?, 'NOTIFICATION_DEAD_LETTER',
                    JSON_OBJECT('schemaVersion', 1, 'eventType', 'NOTIFICATION_DEAD_LETTER',
                        'eventId', ?, 'notificationId', ?, 'taskId', ?,
                        'sourceEventId', event_id, 'retryGeneration', retry_generation,
                        'status', ?, 'errorCode', ?, 'attemptCount', ?, 'maxAttempts', ?),
                    traffic_class, UTC_TIMESTAMP(6), UTC_TIMESTAMP(6)
                FROM (
                    SELECT event_id, retry_generation, traffic_class FROM outbox_event
                    WHERE notification_id = ? AND retry_generation = ?
                        AND event_type IN ('NOTIFICATION_REQUESTED', 'NOTIFICATION_RETRY')
                    UNION ALL
                    SELECT o.event_id, o.retry_generation, o.traffic_class
                    FROM campaign_target c JOIN outbox_event o ON o.event_id=c.event_id
                    WHERE c.notification_id = ? AND o.retry_generation = ? AND o.event_type = 'CAMPAIGN_CHUNK_REQUESTED'
                ) source
                """, eventId, result.notificationId().toString(), eventId, result.notificationId().toString(), task.id(),
                result.status().name(), result.errorCode(), task.attempts(), task.limit(), result.notificationId().toString(),
                task.generation(), result.notificationId().toString(), task.generation());
        if (inserted != 1) throw new IllegalStateException("Dead-letter handoff was not recorded");
    }
}
