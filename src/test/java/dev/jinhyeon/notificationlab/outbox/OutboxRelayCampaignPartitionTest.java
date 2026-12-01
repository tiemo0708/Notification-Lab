package dev.jinhyeon.notificationlab.outbox;

import static org.assertj.core.api.Assertions.assertThat;

import dev.jinhyeon.notificationlab.campaign.CampaignChunk;
import dev.jinhyeon.notificationlab.config.AsyncProperties;
import dev.jinhyeon.notificationlab.config.RelayProperties;
import dev.jinhyeon.notificationlab.config.TrafficProperties;
import dev.jinhyeon.notificationlab.config.TrafficRouting;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.stream.IntStream;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.PartitionInfo;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;

class OutboxRelayCampaignPartitionTest {
    private static final UUID CAMPAIGN_ID = UUID.fromString("f31a988a-05d2-4039-8ae7-f7bcf6e67e1e");

    @ParameterizedTest
    @ValueSource(ints = {1, 3})
    void distributesExistingChunksAndKeepsReclaimedEventOnTheSamePartition(int window) {
        var claims = IntStream.range(0, 5).mapToObj(index -> chunk(index, 1)).toList();
        var store = new RecordingStore(claims);
        var kafka = new RecordingKafka();
        var relay = relay(store, kafka, new RelayProperties(1, window, true));

        relay.relay();
        store.pending.add(chunk(3, 2));
        relay.relay();

        assertThat(kafka.sent).extracting(ProducerRecord::topic).containsOnly("requests.campaign");
        assertThat(kafka.sent).extracting(ProducerRecord::partition).containsExactly(0, 1, 2, 3, 0, 3);
        assertThat(kafka.sent).extracting(ProducerRecord::key).containsExactly(
                claims.get(0).eventId(), claims.get(1).eventId(), claims.get(2).eventId(), claims.get(3).eventId(),
                claims.get(4).eventId(), claims.get(3).eventId());
        assertThat(kafka.sent.getLast().value()).isEqualTo(claims.get(3).payload());
        assertThat(store.published).hasSize(6);
        assertThat(store.failed).isEmpty();
    }

    @Test
    void defaultAndOtherEventTypesKeepTheKeyBasedSendPath() {
        var store = new RecordingStore(List.of(chunk(1, 1)));
        var kafka = new RecordingKafka();
        relay(store, kafka, new RelayProperties(1)).relay();

        store.pending.addAll(List.of(notification("NOTIFICATION_REQUESTED"), notification("NOTIFICATION_RETRY"),
                notification("NOTIFICATION_DEAD_LETTER")));
        relay(store, kafka, new RelayProperties(1, 3, true)).relay();

        assertThat(kafka.metadataLookups).isZero();
        assertThat(kafka.sent).extracting(ProducerRecord::partition).containsOnlyNulls();
        assertThat(kafka.sent).extracting(ProducerRecord::topic)
                .containsExactly("requests.campaign", "requests.campaign", "retries.campaign", "dead.campaign");
        assertThat(kafka.sent.subList(1, 4)).extracting(ProducerRecord::key).containsOnly("notification-id");
    }

    @Test
    void invalidChunkIsFailedWithoutSubmittingOrMarkingItPublished() {
        var invalid = new OutboxStore.Claim("bad-event", null, "{}", "lease", 1, CampaignChunk.EVENT_TYPE);
        var store = new RecordingStore(List.of(invalid));
        var kafka = new RecordingKafka();

        relay(store, kafka, new RelayProperties(1, 1, true)).relay();

        assertThat(kafka.sent).isEmpty();
        assertThat(kafka.metadataLookups).isZero();
        assertThat(store.published).isEmpty();
        assertThat(store.failed).containsExactly(invalid);
    }

    private static OutboxRelay relay(RecordingStore store, RecordingKafka kafka, RelayProperties settings) {
        var async = new AsyncProperties("requests", "retries", "dead", "consumer", 5);
        var traffic = new TrafficProperties(TrafficProperties.Lane.CAMPAIGN, true, 2, 2);
        return new OutboxRelay(store, kafka, async, new SimpleMeterRegistry(),
                new TrafficRouting(async, traffic, true, true), settings);
    }

    private static OutboxStore.Claim chunk(int index, int attempt) {
        var chunk = new CampaignChunk(CAMPAIGN_ID, (long) index * CampaignChunk.SIZE + 1,
                index == 4 ? 17 : CampaignChunk.SIZE);
        var payload = """
                {"schemaVersion":1,"eventType":"%s","eventId":"%s","campaignId":"%s","firstOrdinal":%d,"targetCount":%d}
                """.formatted(CampaignChunk.EVENT_TYPE, chunk.eventId(), chunk.campaignId(),
                chunk.firstOrdinal(), chunk.targetCount());
        return new OutboxStore.Claim(chunk.eventId().toString(), null, payload, "lease-" + attempt, attempt,
                CampaignChunk.EVENT_TYPE);
    }

    private static OutboxStore.Claim notification(String eventType) {
        return new OutboxStore.Claim(eventType, "notification-id", "{}", "lease", 1, eventType);
    }

    private static final class RecordingStore extends OutboxStore {
        private final ArrayDeque<Claim> pending;
        private final List<Claim> published = new ArrayList<>();
        private final List<Claim> failed = new ArrayList<>();

        private RecordingStore(List<Claim> claims) {
            super(null, null);
            pending = new ArrayDeque<>(claims);
        }

        @Override public Optional<Claim> claim(int maxAttempts) { return Optional.ofNullable(pending.poll()); }
        @Override public boolean published(Claim claim) { return published.add(claim); }
        @Override public void failed(Claim claim, int maxAttempts) { failed.add(claim); }
    }

    private static final class RecordingKafka extends KafkaTemplate<String, String> {
        private final List<ProducerRecord<String, String>> sent = new ArrayList<>();
        private int metadataLookups;

        private RecordingKafka() {
            super(new DefaultKafkaProducerFactory<>(Map.of()));
        }

        @Override public List<PartitionInfo> partitionsFor(String topic) {
            metadataLookups++;
            return IntStream.range(0, 4).mapToObj(partition ->
                    new PartitionInfo(topic, partition, Node.noNode(), new Node[0], new Node[0])).toList();
        }

        @Override public CompletableFuture<SendResult<String, String>> send(String topic, String key, String data) {
            sent.add(new ProducerRecord<>(topic, key, data));
            return CompletableFuture.completedFuture(null);
        }

        @Override public CompletableFuture<SendResult<String, String>> send(String topic, Integer partition,
                                                                            String key, String data) {
            sent.add(new ProducerRecord<>(topic, partition, key, data));
            return CompletableFuture.completedFuture(null);
        }
    }
}
