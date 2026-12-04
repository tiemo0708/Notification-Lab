package dev.jinhyeon.notificationlab.campaign.batch;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import dev.jinhyeon.notificationlab.campaign.CampaignChunk;
import dev.jinhyeon.notificationlab.config.TrafficRouting;
import dev.jinhyeon.notificationmock.MockPushEndpoint;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.DriverManager;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.jdbc.core.JdbcTemplate;

/** Read-only checks after drain. Persist synthetic ordinals and offsets, never payloads or IDs. */
final class UnforcedCampaignEvidence {
    private static final int MAX_RECORDS = 20_000;
    private final JdbcTemplate db;
    private final String main;
    private final String warm;
    private final Map<String, Integer> probes = new HashMap<>();

    UnforcedCampaignEvidence(JdbcTemplate db, UUID main, UUID warm, List<String> probeIds) {
        this.db = db;
        this.main = main.toString();
        this.warm = warm.toString();
        for (int i = 0; i < probeIds.size(); i++) probes.put(probeIds.get(i), i + 1);
    }

    private record Target(String cohort, int ordinal) { }

    private Target target(String campaign, int ordinal, String notification) {
        if (main.equals(campaign)) return new Target("measured", ordinal);
        if (warm.equals(campaign)) return new Target("warm", ordinal);
        Integer probe = probes.get(notification);
        return campaign == null && probe != null ? new Target("realtime", probe) : new Target("unknown", 0);
    }

    Map<String, Object> deliveries(MockPushEndpoint mock) throws Exception {
        return deliveries(readReceipts(mock));
    }

    static Map<String, String> readReceipts(MockPushEndpoint mock) throws Exception {
        var receipts = new HashMap<String, String>();
        String url = "jdbc:h2:file:" + Path.of(mock.config().idempotencyFile()).toAbsolutePath() + ";IFEXISTS=TRUE";
        try (var connection = DriverManager.getConnection(url, "sa", "");
             var query = connection.prepareStatement("SELECT notification_id, provider_id FROM mock_acceptance");
             var rows = query.executeQuery()) {
            while (rows.next()) {
                String id = rows.getObject(1, UUID.class).toString();
                receipts.put(id, "http-mock-" + rows.getObject(2, UUID.class));
                if (receipts.size() > MAX_RECORDS) throw new IllegalStateException("Receipt limit exceeded");
            }
        }
        return receipts;
    }

    // The Mock has a 128 MiB heap. Export bounded PK pages after the drain and reconcile in the coordinator.
    static void exportReceipts(MockPushEndpoint mock, Path file) throws Exception {
        String url = "jdbc:h2:file:" + Path.of(mock.config().idempotencyFile()).toAbsolutePath() + ";IFEXISTS=TRUE";
        try (var db = DriverManager.getConnection(url, "sa", "");
             var first = db.prepareStatement("SELECT notification_id, provider_id FROM mock_acceptance ORDER BY notification_id LIMIT 1024");
             var next = db.prepareStatement("SELECT notification_id, provider_id FROM mock_acceptance WHERE notification_id > ? ORDER BY notification_id LIMIT 1024");
             var writer = Files.newBufferedWriter(file)) {
            UUID last = null;
            int count = 0;
            while (true) {
                var page = last == null ? first : next;
                if (last != null) page.setObject(1, last);
                try (var rows = page.executeQuery()) {
                    if (!rows.next()) break;
                    do {
                        if (++count > RECEIPT_LIMIT_100K) throw new IOException("Receipt export limit exceeded");
                        last = rows.getObject(1, UUID.class);
                        writer.write(last + "\t" + rows.getObject(2, UUID.class) + "\n");
                    } while (rows.next());
                }
            }
        }
    }

    private static final int RECEIPT_LIMIT_100K = 100_000 + 2400 + CampaignDeliveryBounds.forRun(true, 100_000).maxRealtimeProbes();

    static Map<String, String> exportedReceipts(Path file) throws IOException {
        var receipts = new HashMap<String, String>();
        try (var reader = Files.newBufferedReader(file)) {
            for (String line; (line = reader.readLine()) != null;) {
                if (line.length() != 73 || line.charAt(36) != '\t' || receipts.size() >= RECEIPT_LIMIT_100K
                        || receipts.put(line.substring(0, 36), "http-mock-" + line.substring(37)) != null) {
                    throw new IOException("Invalid receipt export");
                }
            }
        }
        return receipts;
    }

    Map<String, Object> deliveries(Map<String, String> receipts) {
        int stored = receipts.size();
        var counts = new TreeMap<String, Integer>();
        var multi = new ArrayList<Map<String, Object>>();
        int[] matched = {0};
        int[] mismatchedHistories = {0};
        int[] nonAccepted = {0};
        var histories = new HashMap<String, List<Map<String, Object>>>();
        db.query("""
                SELECT a.task_id, a.attempt_no, a.outcome, COALESCE(a.error_code,'') AS error_code
                FROM delivery_attempt a JOIN delivery_task t USING(task_id)
                WHERE t.attempt_count>1 OR t.retry_generation>0 ORDER BY a.task_id, a.attempt_no""", row -> {
            histories.computeIfAbsent(row.getString(1), id -> new ArrayList<>()).add(
                    Map.of("attempt", row.getInt(2), "outcome", row.getString(3), "errorCode", row.getString(4)));
        });
        db.query("""
                SELECT n.notification_id, n.status, n.provider_message_id, c.campaign_id, c.target_ordinal,
                       t.task_id, t.attempt_count, t.retry_generation, a.actual, a.successes, a.finished
                FROM notification n LEFT JOIN delivery_task t USING(notification_id)
                LEFT JOIN campaign_target c ON c.notification_id=n.notification_id
                LEFT JOIN (SELECT task_id, COUNT(*) actual, SUM(outcome='PROVIDER_ACCEPTED') successes,
                                  COUNT(completed_at) finished FROM delivery_attempt GROUP BY task_id) a ON a.task_id=t.task_id
                ORDER BY c.campaign_id, c.target_ordinal, n.notification_id""", row -> {
            String id = row.getString("notification_id");
            Target who = target(row.getString("campaign_id"), row.getInt("target_ordinal"), id);
            counts.merge(who.cohort(), 1, Integer::sum);
            String receipt = receipts.remove(id);
            boolean sameReceipt = receipt != null && receipt.equals(row.getString("provider_message_id"));
            if (sameReceipt) matched[0]++;
            if (!"PROVIDER_ACCEPTED".equals(row.getString("status"))) nonAccepted[0]++;
            int attempts = row.getInt("attempt_count");
            if (attempts == 0 || attempts != row.getInt("actual") || attempts != row.getInt("finished")
                    || row.getInt("successes") != 1) mismatchedHistories[0]++;
            int generation = row.getInt("retry_generation");
            if (attempts > 1 || generation > 0) {
                multi.add(Map.of("cohort", who.cohort(), "ordinal", who.ordinal(), "attempts", attempts,
                        "generation", generation, "receiptMatched", sameReceipt,
                        "history", histories.getOrDefault(row.getString("task_id"), List.of())));
            }
        });
        return Map.of("dbByCohort", counts, "h2Rows", stored, "matchedReceipts", matched[0],
                "h2WithoutNotification", receipts.size(), "nonAccepted", nonAccepted[0],
                "invalidAttemptHistories", mismatchedHistories[0], "multiAttemptTargets", multi,
                "attempts", db.queryForObject("SELECT COUNT(*) FROM delivery_attempt", Long.class));
    }

    private record Outbox(String topic, String key, String type, JsonNode payload, Target who,
                          int generation, boolean targetMatched, boolean published) { }

    Map<String, Object> events(String broker, TrafficRouting campaign, TrafficRouting realtime,
            ObjectMapper mapper) throws Exception {
        var events = new HashMap<String, Outbox>();
        // Keep production identifiers in memory only. Compare the complete serialized event against its Outbox row.
        for (var row : db.queryForList("""
                SELECT o.event_id, o.notification_id, o.event_type, o.payload, o.traffic_class, o.status,
                       o.retry_generation, c.campaign_id, c.target_ordinal, t.task_id
                FROM outbox_event o LEFT JOIN campaign_target c ON c.notification_id=o.notification_id
                LEFT JOIN delivery_task t ON t.notification_id=o.notification_id LIMIT 20001""")) {
            String nid = (String) row.get("notification_id");
            String id = (String) row.get("event_id");
            String type = (String) row.get("event_type");
            var payload = mapper.readTree((String) row.get("payload"));
            boolean chunk = type.equals(CampaignChunk.EVENT_TYPE);
            Target who = chunk ? target(payload.path("campaignId").asText(), payload.path("firstOrdinal").asInt(), null)
                    : target((String) row.get("campaign_id"), row.get("target_ordinal") instanceof Number n ? n.intValue() : 0, nid);
            var lane = "CAMPAIGN".equals(row.get("traffic_class")) ? campaign : realtime;
            boolean link = id.equals(payload.path("eventId").asText()) && !who.cohort().equals("unknown")
                    && (chunk ? nid == null && payload.path("targetCount").asInt() == CampaignChunk.SIZE
                              : nid != null && nid.equals(payload.path("notificationId").asText())
                                && payload.path("taskId").asText().equals(row.get("task_id")));
            events.put(id, new Outbox(lane.destination(type), chunk ? id : nid, type, payload, who,
                    ((Number) row.get("retry_generation")).intValue(), link, "PUBLISHED".equals(row.get("status"))));
        }
        if (events.size() > MAX_RECORDS) throw new IllegalStateException("Outbox limit exceeded");
        var topics = List.of(campaign.topic(), campaign.retryTopic(), campaign.deadLetterTopic(),
                realtime.topic(), realtime.retryTopic(), realtime.deadLetterTopic());
        var perTopic = new TreeMap<String, Integer>();
        topics.forEach(topic -> perTopic.put(topic, 0));
        var exceptionalTopics = Set.of(campaign.retryTopic(), realtime.retryTopic(), campaign.deadLetterTopic(), realtime.deadLetterTopic());
        var seen = new HashSet<String>();
        var details = new ArrayList<Map<String, Object>>();
        long records = 0, invalid = 0, repeated = 0, available;
        try (var reader = new KafkaConsumer<>(Map.of("bootstrap.servers", broker, "enable.auto.commit", false,
                "default.api.timeout.ms", 5000), new StringDeserializer(), new StringDeserializer())) {
            var parts = topics.stream().flatMap(topic -> reader.partitionsFor(topic).stream()
                    .map(p -> new TopicPartition(topic, p.partition()))).toList();
            reader.assign(parts);
            var starts = reader.beginningOffsets(parts);
            var ends = reader.endOffsets(parts);
            if (starts.values().stream().anyMatch(n -> n != 0)) throw new IllegalStateException("Topic prefix missing");
            available = ends.values().stream().mapToLong(Long::longValue).sum();
            if (available > MAX_RECORDS) throw new IllegalStateException("Kafka record limit exceeded");
            starts.forEach(reader::seek);
            long deadline = System.nanoTime() + Duration.ofSeconds(15).toNanos();
            while (records < available && System.nanoTime() < deadline) {
                for (var record : reader.poll(Duration.ofMillis(200))) {
                    if (record.offset() >= ends.get(new TopicPartition(record.topic(), record.partition()))) continue;
                    records++;
                    perTopic.merge(record.topic(), 1, Integer::sum);
                    var value = mapper.readTree(record.value());
                    String id = value.path("eventId").asText();
                    var event = events.get(id);
                    boolean matches = event != null && event.targetMatched() && event.topic().equals(record.topic())
                            && record.key() != null && record.key().equals(event.key()) && value.equals(event.payload());
                    boolean duplicate = matches && !seen.add(id);
                    if (!matches) invalid++;
                    if (duplicate) repeated++;
                    if (!matches || duplicate || exceptionalTopics.contains(record.topic())) {
                        var detail = new LinkedHashMap<String, Object>();
                        detail.put("topic", record.topic());
                        detail.put("partition", record.partition());
                        detail.put("offset", record.offset());
                        detail.put("matched", matches);
                        detail.put("repeatedEvent", duplicate);
                        if (event != null) {
                            detail.put("cohort", event.who().cohort());
                            detail.put("ordinal", event.who().ordinal());
                            detail.put("eventType", event.type());
                            detail.put("generation", event.generation());
                        }
                        details.add(detail);
                    }
                }
            }
        }
        return Map.of("outbox", events.size(), "unpublished", events.values().stream().filter(e -> !e.published()).count(),
                "available", available, "read", records, "distinctMatched", seen.size(),
                "unmatchedRecords", invalid, "repeatedEvents", repeated, "byTopic", perTopic, "details", details);
    }
}
