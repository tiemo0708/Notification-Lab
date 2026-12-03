package dev.jinhyeon.notificationlab.campaign.batch;

import com.fasterxml.jackson.databind.ObjectMapper;
import dev.jinhyeon.notificationexperiment.DelayedCampaignResponse;
import dev.jinhyeon.notificationmock.MockPushEndpoint;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.sql.DriverManager;
import java.time.Duration;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.jdbc.core.JdbcTemplate;

/** Aggregates only counts, offsets and comparisons. No recipient, notification or provider IDs are written. */
final class CampaignRetryEvidence {
    @FunctionalInterface
    interface Observation { Object read() throws Exception; }

    private final Map<String, Object> values = new LinkedHashMap<>();
    private final Map<String, String> errors = new LinkedHashMap<>();

    void capture(String name, Observation observation) {
        try {
            values.put(name, observation.read());
        } catch (Exception | AssertionError failure) {
            errors.put(name, failure.getClass().getSimpleName());
        }
    }

    Map<String, Object> save(ObjectMapper mapper, Path directory) throws Exception {
        values.put("captureErrors", errors);
        Path temp = Files.createTempFile(directory, "retry-evidence-", ".tmp");
        mapper.writerWithDefaultPrettyPrinter().writeValue(temp.toFile(), values);
        Files.move(temp, directory.resolve("retry-evidence.json"), StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        return values;
    }

    static LocalDateTime pendingDue(JdbcTemplate db, UUID target) {
        return db.query("""
                SELECT o.available_at FROM outbox_event o JOIN delivery_task t USING(notification_id)
                WHERE o.notification_id=? AND o.event_type='NOTIFICATION_RETRY' AND o.status='PENDING'
                  AND o.retry_generation=t.retry_generation AND o.available_at=t.next_attempt_at""",
                (rs, index) -> rs.getObject(1, LocalDateTime.class), target.toString()).stream().findFirst().orElse(null);
    }

    static Map<String, Object> database(JdbcTemplate db, UUID campaignId, DelayedCampaignResponse delay) {
        var ids = CampaignTargetIds.of(campaignId, DelayedCampaignResponse.ORDINAL);
        String nid = ids.notificationId().toString();
        String task = ids.taskId().toString();
        var result = new LinkedHashMap<String, Object>();
        result.put("campaignStatuses", db.queryForList("""
                SELECT n.status, COUNT(*) AS total FROM campaign_target c JOIN notification n USING(notification_id)
                WHERE c.campaign_id=? GROUP BY n.status ORDER BY n.status""", campaignId.toString()));
        result.put("attemptsPerTarget", db.queryForList("""
                SELECT t.attempt_count AS attempts, COUNT(*) AS total FROM campaign_target c JOIN delivery_task t USING(task_id)
                WHERE c.campaign_id=? GROUP BY t.attempt_count ORDER BY t.attempt_count""", campaignId.toString()));
        result.put("targetAttempts", db.queryForList("""
                SELECT attempt_no AS attempt, outcome, COALESCE(error_code,'') AS errorCode
                FROM delivery_attempt WHERE task_id=? ORDER BY attempt_no""", task));
        result.put("targetRetryOutbox", db.queryForList("""
                SELECT o.retry_generation AS generation, o.status,
                       TIMESTAMPDIFF(MICROSECOND, ?, o.published_at) AS publishedAfterDueUs,
                       TIMESTAMPDIFF(MICROSECOND, ?, a.started_at) AS secondAttemptAfterDueUs
                FROM outbox_event o LEFT JOIN delivery_attempt a ON a.task_id=? AND a.attempt_no=2
                WHERE o.notification_id=? AND o.event_type='NOTIFICATION_RETRY' ORDER BY o.retry_generation""",
                delay.originalDue(), delay.originalDue(), task, nid));
        result.put("campaignOutbox", db.queryForList("""
                SELECT event_type AS eventType, status, COUNT(*) AS total FROM outbox_event
                WHERE traffic_class='CAMPAIGN' GROUP BY event_type, status ORDER BY event_type, status"""));
        result.put("laneStatuses", db.queryForList("""
                SELECT traffic_class AS lane, status, COUNT(*) AS total FROM notification
                GROUP BY traffic_class,status ORDER BY traffic_class,status"""));
        result.put("totalAttempts", db.queryForObject("SELECT COUNT(*) FROM delivery_attempt", Long.class));
        var finalRows = db.queryForList("""
                SELECT n.status, n.provider_message_id, t.retry_generation FROM notification n JOIN delivery_task t USING(notification_id)
                WHERE n.notification_id=? AND t.task_id=?""", nid, task);
        if (!finalRows.isEmpty()) {
            var row = finalRows.getFirst();
            result.put("targetFinalStatus", row.get("status"));
            result.put("targetRetryGeneration", row.get("retry_generation"));
            result.put("dbReceiptMatchesFirstReply", delay.matchesDatabaseReceipt((String) row.get("provider_message_id")));
        }
        return result;
    }

    static Map<String, Object> mockStore(MockPushEndpoint mock, UUID target, DelayedCampaignResponse delay) throws Exception {
        String url = "jdbc:h2:file:" + Path.of(mock.config().idempotencyFile()).toAbsolutePath() + ";IFEXISTS=TRUE";
        try (var db = DriverManager.getConnection(url, "sa", "");
             var targetQuery = db.prepareStatement("SELECT provider_id FROM mock_acceptance WHERE notification_id=?");
             var total = db.createStatement(); var count = total.executeQuery("SELECT COUNT(*) FROM mock_acceptance")) {
            count.next();
            targetQuery.setObject(1, target);
            try (var rows = targetQuery.executeQuery()) {
                int found = 0;
                boolean matches = false;
                while (rows.next()) {
                    found++;
                    matches = delay.matchesDatabaseReceipt("http-mock-" + rows.getObject(1, UUID.class));
                }
                return Map.of("totalRows", count.getLong(1), "targetRows", found, "receiptMatchesFirstReply", found == 1 && matches);
            }
        }
    }

    static Map<String, Object> retryRecords(String bootstrap, String topic, UUID campaignId, JdbcTemplate db,
            ObjectMapper mapper) throws Exception {
        var ids = CampaignTargetIds.of(campaignId, DelayedCampaignResponse.ORDINAL);
        String target = ids.notificationId().toString();
        var dbEvents = new HashSet<>(db.queryForList("""
                SELECT event_id FROM outbox_event WHERE notification_id=? AND event_type='NOTIFICATION_RETRY'""",
                String.class, target));
        int records = 0;
        int matchingRecords = 0;
        var matchedEvents = new HashSet<String>();
        var locations = new ArrayList<Map<String, Object>>();
        try (var reader = new KafkaConsumer<>(Map.of("bootstrap.servers", bootstrap, "enable.auto.commit", false,
                "default.api.timeout.ms", 5000), new StringDeserializer(), new StringDeserializer())) {
            var partitions = reader.partitionsFor(topic).stream().map(p -> new TopicPartition(topic, p.partition())).toList();
            reader.assign(partitions);
            var starts = reader.beginningOffsets(partitions);
            var ends = reader.endOffsets(partitions);
            long expected = partitions.stream().mapToLong(p -> ends.get(p) - starts.get(p)).sum();
            if (expected > 1000) throw new IllegalStateException("Retry diagnostic record limit exceeded");
            starts.forEach(reader::seek);
            long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
            while (records < expected && System.nanoTime() < deadline) {
                for (var record : reader.poll(Duration.ofMillis(200))) {
                    if (record.offset() >= ends.get(new TopicPartition(topic, record.partition()))) continue;
                    records++;
                    var payload = mapper.readTree(record.value());
                    String event = payload.path("eventId").asText();
                    if (target.equals(record.key()) && target.equals(payload.path("notificationId").asText())
                            && ids.taskId().toString().equals(payload.path("taskId").asText()) && dbEvents.contains(event)) {
                        matchingRecords++;
                        matchedEvents.add(event);
                        locations.add(Map.of("partition", record.partition(), "offset", record.offset()));
                    }
                }
            }
            return Map.of("available", expected, "read", records, "matchingTargetAndOutbox", matchingRecords,
                    "matchedDistinctOutboxEvents", matchedEvents.size(), "matchingLocations", locations);
        }
    }
}
