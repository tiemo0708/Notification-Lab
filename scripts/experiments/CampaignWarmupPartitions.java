package dev.jinhyeon.notificationlab.campaign.batch;

import dev.jinhyeon.notificationlab.campaign.CampaignChunk;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.kafka.clients.producer.ProducerInterceptor;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;

/** Test-only warmup. Each assigned consumer receives the same chunk ordinals in both topologies. */
public final class CampaignWarmupPartitions implements ProducerInterceptor<String, String> {
    private record Plan(String topic, Map<String, Integer> byKey, AtomicInteger routed) { }
    private static volatile Plan active;

    static List<Integer> prepare(String topic, UUID warmId, int targets, Map<String, List<Integer>> owners) {
        var members = List.copyOf(new TreeMap<>(owners).values());
        if (members.isEmpty() || targets % (members.size() * CampaignChunk.SIZE) != 0 || active != null) {
            throw new IllegalArgumentException("Expected equal whole warmup chunks per consumer");
        }
        var partitions = new ArrayList<Integer>();
        var byKey = new HashMap<String, Integer>();
        for (int index = 0; index < targets / CampaignChunk.SIZE; index++) {
            var owned = members.get(index % members.size());
            int partition = owned.get((index / members.size()) % owned.size());
            var chunk = new CampaignChunk(warmId, 1L + (long) index * CampaignChunk.SIZE, CampaignChunk.SIZE);
            byKey.put(chunk.eventId().toString(), partition);
            partitions.add(partition);
        }
        active = new Plan(topic, Map.copyOf(byKey), new AtomicInteger());
        return List.copyOf(partitions);
    }

    static int finish() {
        var plan = active;
        active = null;
        if (plan == null || plan.routed().get() != plan.byKey().size()) {
            throw new IllegalStateException("Incomplete warmup routing");
        }
        return plan.routed().get();
    }

    @Override public ProducerRecord<String, String> onSend(ProducerRecord<String, String> record) {
        var plan = active;
        if (plan == null || !plan.topic().equals(record.topic()) || record.key() == null) return record;
        Integer partition = plan.byKey().get(record.key());
        if (partition == null) return record;
        plan.routed().incrementAndGet();
        return new ProducerRecord<>(record.topic(), partition, record.timestamp(), record.key(), record.value(), record.headers());
    }

    @Override public void configure(Map<String, ?> configs) { }
    @Override public void onAcknowledgement(RecordMetadata metadata, Exception exception) { }
    @Override public void close() { }
}
