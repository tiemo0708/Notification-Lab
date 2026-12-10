package dev.jinhyeon.notificationlab.campaign.prepared;

import dev.jinhyeon.notificationlab.provider.HttpPushProvider;
import dev.jinhyeon.notificationprotocol.PreparedPushBatch;
import java.time.Instant;
import java.util.ArrayList;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.KafkaException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.autoconfigure.kafka.ConcurrentKafkaListenerContainerFactoryConfigurer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.CommonContainerStoppingErrorHandler;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.kafka.support.SendResult;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.scheduling.annotation.Scheduled;

@Configuration(proxyBeanMethods = false)
@Profile("!memory & !sync")
@ConditionalOnProperty(name = "app.traffic.lane", havingValue = "CAMPAIGN")
@ConditionalOnProperty(name = "app.campaign.prepared.enabled", havingValue = "true")
@ConditionalOnProperty(name = "app.provider.mode", havingValue = "HTTP")
class PreparedCampaignDelivery {
    static final String TOPIC = "notification.campaign.prepared.v1";
    static final String GROUP = "notification-campaign-prepared-v1";
    static final int PARTITIONS = 8;
    static final int BATCHES_PER_POLL = 2;
    static final int POLL_DELAY_MS = 50;

    @Bean
    NewTopic preparedCampaignTopic() {
        return TopicBuilder.name(TOPIC).partitions(PARTITIONS).replicas(1).build();
    }

    @Bean
    @ConditionalOnProperty(name = "app.async.relay-enabled", havingValue = "true", matchIfMissing = true)
    Publisher preparedCampaignPublisher(PreparedCampaignBatches batches, KafkaTemplate<String, String> kafka) {
        return new Publisher(batches, kafka);
    }

    @Bean
    @ConditionalOnProperty(name = "app.async.worker-enabled", havingValue = "true", matchIfMissing = true)
    Worker preparedCampaignWorker(PreparedCampaignBatches batches, HttpPushProvider provider) {
        return new Worker(batches, provider);
    }

    @Bean
    ConcurrentKafkaListenerContainerFactory<Object, Object> preparedCampaignListenerFactory(
            ConcurrentKafkaListenerContainerFactoryConfigurer configurer, ConsumerFactory<Object, Object> consumers) {
        var factory = new ConcurrentKafkaListenerContainerFactory<Object, Object>();
        configurer.configure(factory, consumers);
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.RECORD);
        // A failed record stays uncommitted. Resuming the worker starts from the last successful record.
        factory.setCommonErrorHandler(new CommonContainerStoppingErrorHandler());
        return factory;
    }

    static class Publisher {
        private static final Logger log = LoggerFactory.getLogger(Publisher.class);
        private final PreparedCampaignBatches batches;
        private final KafkaTemplate<String, String> kafka;

        Publisher(PreparedCampaignBatches batches, KafkaTemplate<String, String> kafka) {
            this.batches = batches;
            this.kafka = kafka;
        }

        private record Publication(PreparedCampaignBatches.Key key, CompletableFuture<SendResult<String, String>> ack) { }

        @Scheduled(fixedDelay = POLL_DELAY_MS)
        void publishDue() {
            var sent = new ArrayList<Publication>(BATCHES_PER_POLL);
            for (var key : batches.due(BATCHES_PER_POLL)) {
                try {
                    sent.add(new Publication(key, kafka.send(TOPIC, key.batch() % PARTITIONS,
                            key.campaignId().toString(), Integer.toString(key.batch()))));
                } catch (KafkaException | org.springframework.kafka.KafkaException unavailable) {
                    failed(key);
                }
            }
            for (var publication : sent) {
                try {
                    publication.ack().join();
                } catch (CompletionException unavailable) {
                    failed(publication.key());
                    continue;
                }
                batches.published(publication.key());
            }
        }

        private void failed(PreparedCampaignBatches.Key key) {
            batches.publishFailed(key);
            log.warn("Prepared campaign batch publish failed");
        }
    }

    static class Worker {
        private final PreparedCampaignBatches batches;
        private final HttpPushProvider provider;

        Worker(PreparedCampaignBatches batches, HttpPushProvider provider) {
            this.batches = batches;
            this.provider = provider;
        }

        @KafkaListener(id = GROUP, topics = TOPIC, containerFactory = "preparedCampaignListenerFactory",
                concurrency = "${app.provider.http.max-connections:2}")
        void deliver(@Header(KafkaHeaders.RECEIVED_KEY) String campaign, String batchNumber) {
            var key = new PreparedCampaignBatches.Key(UUID.fromString(campaign), Integer.parseInt(batchNumber));
            var batch = batches.read(key);
            if (batch.completed()) return;
            var accepted = provider.sendPrepared(batch.payload(), batch.plan().targets());
            if (!PreparedPushBatch.validReceipt(batch.plan(), key.batch(), batch.digest(), accepted.receipt())) {
                throw new IllegalStateException("Prepared Mock returned an invalid receipt");
            }
            batches.complete(key, Instant.now(), accepted.receipt(), accepted.replayed());
        }
    }
}
