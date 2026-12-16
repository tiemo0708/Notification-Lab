package dev.jinhyeon.notificationlab.campaign.batch;

import com.fasterxml.jackson.databind.ObjectMapper;
import dev.jinhyeon.notificationlab.campaign.CampaignChunk;
import dev.jinhyeon.notificationlab.config.TrafficRouting;
import dev.jinhyeon.notificationlab.worker.WorkerAdmission;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.stream.IntStream;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.record.TimestampType;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.ConcurrentMessageListenerContainer;

import static org.assertj.core.api.Assertions.assertThat;

/** The load loop reads local state only. The independent broker reader and DB join run after the delivery audit. */
final class CampaignChunkWaitObservation {
    private static final long LONG_WAIT_MILLIS = 3000;
    private final String topic;
    private final List<Integer> partitionIds;
    private final WorkerAdmission admission;
    private final ConcurrentMessageListenerContainer<?, ?> listener;
    private final List<WorkerSample> samples = new ArrayList<>();

    CampaignChunkWaitObservation(ConfigurableApplicationContext campaign, int partitions) {
        topic = campaign.getBean(TrafficRouting.class).topic();
        partitionIds = IntStream.range(0, partitions).boxed().toList();
        admission = campaign.getBean(WorkerAdmission.class);
        listener = (ConcurrentMessageListenerContainer<?, ?>) campaign.getBean(KafkaListenerEndpointRegistry.class)
                .getListenerContainer("notification-worker");
    }

    void sample(double completedTargets) {
        var partitionsByOwner = assignments();
        int activeBefore = admission.active();
        long time = Instant.now().toEpochMilli();
        int activeAfter = admission.active();
        boolean stable = activeBefore == activeAfter && partitionsByOwner.equals(assignments())
                && partitionsByOwner.size() == 2 && partitionsByOwner.stream().noneMatch(List::isEmpty)
                && partitionsByOwner.stream().flatMap(List::stream).sorted().toList().equals(partitionIds);
        samples.add(new WorkerSample(time, (int) completedTargets, activeAfter, partitionsByOwner, stable));
    }

    private List<List<Integer>> assignments() {
        return listener.getContainers().stream().map(child -> child.getAssignedPartitions()).filter(Objects::nonNull)
                .map(partitions -> partitions.stream().filter(partition -> partition.topic().equals(topic))
                        .map(TopicPartition::partition).sorted().toList()).toList();
    }

    Map<String, Object> summarize(JdbcTemplate db, UUID campaignId, String bootstrapServers, int expectedChunks, int targets)
            throws Exception {
        var timings = readTimings(db, campaignId, expectedChunks, targets);
        var chunks = readChunks(bootstrapServers, timings, expectedChunks);
        var partitions = new LinkedHashMap<Integer, Map<String, Object>>();
        for (int partition : partitionIds) {
            partitions.put(partition, waitStats(chunks.stream().filter(chunk -> chunk.partition() == partition).toList()));
        }
        var eligible = samples.stream().filter(WorkerSample::stable).toList();
        var idlePeer = eligible.stream().filter(sample -> hasWaitingChunkAndIdlePeer(sample, chunks)).toList();
        long early = idlePeer.stream().filter(sample -> sample.completedTargets() < .9 * targets).count();
        return Map.of("records", chunks, "overall", waitStats(chunks), "partitions", partitions, "workerSamples", samples,
                "idlePeerObservation", Map.of("sampleCount", samples.size(), "stableSamples", eligible.size(),
                        "samplesWithLongWaitAndIdlePeer", idlePeer.size(), "before90Percent", early,
                        "from90Percent", idlePeer.size() - early, "longWaitMillis", LONG_WAIT_MILLIS,
                        "matchingSamples", idlePeer));
    }

    private Map<String, ChunkTiming> readTimings(JdbcTemplate db, UUID campaignId, int expectedChunks, int targets) {
        var timings = new LinkedHashMap<String, ChunkTiming>();
        db.query("""
                SELECT t.event_id, o.published_at, MIN(d.started_at) AS first_attempt, MAX(d.completed_at) AS last_completion,
                    COUNT(*) AS target_count
                FROM campaign_target t JOIN outbox_event o ON o.event_id=t.event_id
                    JOIN delivery_attempt d ON d.task_id=t.task_id AND d.attempt_no=1 AND d.outcome='PROVIDER_ACCEPTED'
                WHERE t.campaign_id=? AND o.status='PUBLISHED' AND o.event_type='CAMPAIGN_CHUNK_REQUESTED'
                GROUP BY t.event_id, o.published_at
                """, rs -> {
            var timing = new ChunkTiming(epochMillis(rs.getObject("published_at", LocalDateTime.class)),
                    epochMillis(rs.getObject("first_attempt", LocalDateTime.class)),
                    epochMillis(rs.getObject("last_completion", LocalDateTime.class)), rs.getInt("target_count"));
            assertThat(timings.put(rs.getString("event_id"), timing)).isNull();
        }, campaignId.toString());
        assertThat(timings).hasSize(expectedChunks);
        assertThat(timings.values().stream().mapToInt(ChunkTiming::targets).sum()).isEqualTo(targets);
        return timings;
    }

    private List<ChunkWait> readChunks(String bootstrapServers, Map<String, ChunkTiming> timings, int expectedChunks)
            throws Exception {
        var mapper = new ObjectMapper();
        var results = new ArrayList<ChunkWait>();
        var partitions = partitionIds.stream().map(partition -> new TopicPartition(topic, partition)).toList();
        try (var reader = new KafkaConsumer<>(Map.of("bootstrap.servers", bootstrapServers, "enable.auto.commit", false,
                "default.api.timeout.ms", 5000), new StringDeserializer(), new StringDeserializer())) {
            reader.assign(partitions);
            reader.seekToBeginning(partitions);
            long deadline = System.nanoTime() + Duration.ofSeconds(15).toNanos();
            while (results.size() < expectedChunks && System.nanoTime() < deadline) {
                for (var record : reader.poll(Duration.ofMillis(300))) {
                    assertThat(record.timestampType()).isEqualTo(TimestampType.CREATE_TIME);
                    var event = mapper.readTree(record.value());
                    assertThat(event.path("eventType").asText()).isEqualTo(CampaignChunk.EVENT_TYPE);
                    assertThat(record.key()).isEqualTo(event.path("eventId").asText());
                    var timing = timings.remove(record.key());
                    assertThat(timing).as("one audited DB chunk for each Kafka record").isNotNull();
                    assertThat(event.path("targetCount").asInt()).isEqualTo(timing.targets());
                    long wait = timing.firstAttemptMs() - record.timestamp();
                    assertThat(wait).isNotNegative();
                    assertThat(timing.lastCompletionMs()).isGreaterThanOrEqualTo(timing.firstAttemptMs());
                    results.add(new ChunkWait(record.partition(), record.offset(), record.timestamp(), timing.publishedMs(),
                            timing.firstAttemptMs(), timing.lastCompletionMs(), wait));
                }
            }
        }
        assertThat(results).hasSize(expectedChunks);
        assertThat(timings).isEmpty();
        return results;
    }

    private static Map<String, Object> waitStats(List<ChunkWait> chunks) {
        if (chunks.isEmpty()) return Map.of("count", 0);
        var waits = chunks.stream().mapToLong(ChunkWait::waitMs).sorted().toArray();
        return Map.of("count", waits.length, "p50Ms", percentile(waits, .50), "p95Ms", percentile(waits, .95),
                "p99Ms", percentile(waits, .99), "maxMs", waits[waits.length - 1],
                "atLeast1Second", chunks.stream().filter(chunk -> chunk.waitMs() >= 1000).count(),
                "atLeast3Seconds", chunks.stream().filter(chunk -> chunk.waitMs() >= LONG_WAIT_MILLIS).count());
    }

    private static boolean hasWaitingChunkAndIdlePeer(WorkerSample sample, List<ChunkWait> chunks) {
        if (sample.activeWorkers() != 1) return false;
        long time = sample.epochMs();
        var first = sample.partitionsByOwner().getFirst();
        var second = sample.partitionsByOwner().getLast();
        return waitingBehindActiveOwner(first, second, chunks, time) || waitingBehindActiveOwner(second, first, chunks, time);
    }

    private static boolean waitingBehindActiveOwner(List<Integer> busy, List<Integer> peer, List<ChunkWait> chunks, long time) {
        boolean busyOnChunk = chunks.stream().anyMatch(chunk -> busy.contains(chunk.partition())
                && chunk.firstAttemptMs() <= time && time < chunk.lastCompletionMs());
        boolean peerHasWork = chunks.stream().anyMatch(chunk -> peer.contains(chunk.partition())
                && chunk.publishedMs() <= time && time < chunk.lastCompletionMs());
        return busyOnChunk && !peerHasWork && chunks.stream().anyMatch(chunk -> busy.contains(chunk.partition())
                && chunk.publishedMs() <= time && time < chunk.firstAttemptMs() && time - chunk.createTimeMs() >= LONG_WAIT_MILLIS);
    }

    private static long percentile(long[] sorted, double quantile) {
        return sorted[(int) Math.ceil(sorted.length * quantile) - 1];
    }

    private static long epochMillis(LocalDateTime utc) { return utc.toInstant(ZoneOffset.UTC).toEpochMilli(); }

    record WorkerSample(long epochMs, int completedTargets, int activeWorkers, List<List<Integer>> partitionsByOwner, boolean stable) { }
    record ChunkTiming(long publishedMs, long firstAttemptMs, long lastCompletionMs, int targets) { }
    record ChunkWait(int partition, long offset, long createTimeMs, long publishedMs, long firstAttemptMs, long lastCompletionMs, long waitMs) { }
}
