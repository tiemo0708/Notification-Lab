package dev.jinhyeon.notificationlab.campaign.prepared;

import com.fasterxml.jackson.databind.ObjectMapper;
import dev.jinhyeon.notificationlab.campaign.prepared.PreparedCampaignBatches.DeliveryStatus;
import dev.jinhyeon.notificationlab.campaign.prepared.PreparedCampaignBatches.FcmReceipt;
import dev.jinhyeon.notificationlab.campaign.prepared.PreparedFcmAcceptancePause.AwaitingFcm;
import dev.jinhyeon.notificationlab.config.FcmLabProperties;
import dev.jinhyeon.notificationlab.config.ProviderProperties;
import dev.jinhyeon.notificationlab.provider.FcmPushProvider;
import dev.jinhyeon.notificationlab.provider.HttpPushProvider;
import dev.jinhyeon.notificationlab.provider.PushRequest;
import dev.jinhyeon.notificationlab.provider.PushResult;
import dev.jinhyeon.notificationprotocol.PreparedPushBatch;
import java.io.IOException;
import java.security.MessageDigest;
import java.time.Instant;
import java.util.ArrayList;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.KafkaException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.autoconfigure.kafka.ConcurrentKafkaListenerContainerFactoryConfigurer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Condition;
import org.springframework.context.annotation.ConditionContext;
import org.springframework.context.annotation.Conditional;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;
import org.springframework.core.type.AnnotatedTypeMetadata;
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
@Conditional(PreparedCampaignDelivery.SupportedProvider.class)
class PreparedCampaignDelivery {
    static final String TOPIC = "notification.campaign.prepared.v1";
    static final String GROUP = "notification-campaign-prepared-v1";
    static final String FCM_TOPIC = "notification.campaign.prepared.fcm-lab.v1";
    static final String FCM_GROUP = "notification-campaign-prepared-fcm-lab-v1";
    static final int PARTITIONS = 8;
    static final int BATCHES_PER_POLL = 2;
    static final int POLL_DELAY_MS = 50;

    static class SupportedProvider implements Condition {
        @Override
        public boolean matches(ConditionContext context, AnnotatedTypeMetadata metadata) {
            String mode = context.getEnvironment().getProperty("app.provider.mode");
            return "HTTP".equalsIgnoreCase(mode) || "FCM".equalsIgnoreCase(mode);
        }
    }

    private static String topic(ProviderProperties.Mode mode) {
        return mode == ProviderProperties.Mode.FCM ? FCM_TOPIC : TOPIC;
    }

    @Bean
    NewTopic preparedCampaignTopic(ProviderProperties provider) {
        return TopicBuilder.name(topic(provider.mode()))
                .partitions(provider.mode() == ProviderProperties.Mode.FCM ? 1 : PARTITIONS).replicas(1).build();
    }

    @Bean
    @ConditionalOnProperty(name = "app.async.relay-enabled", havingValue = "true", matchIfMissing = true)
    Publisher preparedCampaignPublisher(PreparedCampaignBatches batches, KafkaTemplate<String, String> kafka,
                                       ProviderProperties provider) {
        return new Publisher(batches, kafka, provider.mode());
    }

    @Bean
    @ConditionalOnProperty(name = "app.async.worker-enabled", havingValue = "true", matchIfMissing = true)
    @ConditionalOnProperty(name = "app.provider.mode", havingValue = "HTTP")
    Worker preparedCampaignWorker(PreparedCampaignBatches batches, HttpPushProvider provider) {
        return new Worker(batches, provider);
    }

    @Bean
    @ConditionalOnProperty(name = "app.async.worker-enabled", havingValue = "true", matchIfMissing = true)
    @ConditionalOnProperty(name = "app.provider.mode", havingValue = "FCM")
    FcmWorker preparedCampaignFcmWorker(PreparedCampaignBatches batches, FcmPushProvider provider,
                                        FcmLabProperties config, ObjectMapper mapper) {
        return new FcmWorker(batches, provider, config.projectId(), mapper);
    }

    @Bean
    @ConditionalOnProperty(name = "app.async.worker-enabled", havingValue = "true", matchIfMissing = true)
    @ConditionalOnProperty(name = "app.provider.mode", havingValue = "FCM")
    PreparedFcmAcceptancePause preparedFcmAcceptancePause(PreparedCampaignBatches batches) {
        return new PreparedFcmAcceptancePause(batches);
    }

    @Bean
    ConcurrentKafkaListenerContainerFactory<Object, Object> preparedCampaignListenerFactory(
            ConcurrentKafkaListenerContainerFactoryConfigurer configurer, ConsumerFactory<Object, Object> consumers,
            ObjectProvider<PreparedFcmAcceptancePause> receiptPause) {
        var factory = new ConcurrentKafkaListenerContainerFactory<Object, Object>();
        configurer.configure(factory, consumers);
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.RECORD);
        var pause = receiptPause.getIfAvailable();
        factory.setCommonErrorHandler(pause == null ? new CommonContainerStoppingErrorHandler() : pause.errorHandler());
        return factory;
    }

    static class Publisher {
        private static final Logger log = LoggerFactory.getLogger(Publisher.class);
        private final PreparedCampaignBatches batches;
        private final KafkaTemplate<String, String> kafka;
        private final ProviderProperties.Mode provider;

        Publisher(PreparedCampaignBatches batches, KafkaTemplate<String, String> kafka, ProviderProperties.Mode provider) {
            this.batches = batches;
            this.kafka = kafka;
            this.provider = provider;
        }

        private record Publication(PreparedCampaignBatches.Key key, CompletableFuture<SendResult<String, String>> ack) { }

        @Scheduled(fixedDelay = POLL_DELAY_MS)
        void publishDue() {
            var sent = new ArrayList<Publication>(BATCHES_PER_POLL);
            for (var key : batches.due(provider, BATCHES_PER_POLL)) {
                try {
                    sent.add(new Publication(key, kafka.send(topic(provider), key.batch() % PARTITIONS,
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
            var batch = batches.read(key, ProviderProperties.Mode.HTTP);
            if (batch.status() == DeliveryStatus.ACCEPTED) return;
            var accepted = provider.sendPrepared(batch.payload(), batch.plan().targets());
            if (!PreparedPushBatch.validReceipt(batch.plan(), key.batch(), batch.digest(), accepted.receipt())) {
                throw new IllegalStateException("Prepared Mock returned an invalid receipt");
            }
            batches.complete(key, Instant.now(), accepted.receipt(), accepted.replayed());
        }
    }

    static class FcmWorker {
        private final PreparedCampaignBatches batches;
        private final FcmPushProvider provider;
        private final String projectId;
        private final ObjectMapper mapper;

        FcmWorker(PreparedCampaignBatches batches, FcmPushProvider provider, String projectId, ObjectMapper mapper) {
            this.batches = batches;
            this.provider = provider;
            this.projectId = projectId;
            this.mapper = mapper;
        }

        @KafkaListener(id = FCM_GROUP, topics = FCM_TOPIC, containerFactory = "preparedCampaignListenerFactory",
                concurrency = "1")
        void deliver(@Header(KafkaHeaders.RECEIVED_KEY) String campaign, String batchNumber) throws IOException {
            var key = new PreparedCampaignBatches.Key(UUID.fromString(campaign), Integer.parseInt(batchNumber));
            var batch = batches.read(key, ProviderProperties.Mode.FCM);
            if (batch.status() == DeliveryStatus.ACCEPTED || batch.status() == DeliveryStatus.QUARANTINED) return;
            if (batch.plan().targets() != 1 || key.batch() != 0) {
                throw new IllegalStateException("Prepared FCM lab user count must be one");
            }
            var payload = PreparedPushBatch.parse(batch.plan(), batch.payload());
            if (payload.batch() != key.batch() || !MessageDigest.isEqual(payload.digest(), batch.digest())) {
                throw new IllegalStateException("Prepared FCM payload does not match the saved batch");
            }
            if (batch.status() == DeliveryStatus.REJECTED) {
                quarantineIfExhausted(key, batch.fcmRejections());
                return;
            }
            UUID notificationId = batch.plan().notificationId(0);
            var receiptFile = new PreparedFcmReceiptFile(provider.markerFor(notificationId), projectId, mapper);
            var saved = receiptFile.read(notificationId);
            if (saved != null) {
                complete(key, saved);
                return;
            }
            if (batch.status() == DeliveryStatus.ACCEPTANCE_UNKNOWN) throw AwaitingFcm.receipt(key);
            if (batch.status() == DeliveryStatus.RETRY_WAIT && !batch.fcmRetryDue()) throw AwaitingFcm.retry(key);
            int previousRejections = batch.fcmRejections();
            if (!batches.claimFcmSend(key, previousRejections)) {
                // Another host may have sent it without persisting a receipt. Never infer acceptance.
                batches.recordFcmAcceptanceUnknown(key, previousRejections);
                throw AwaitingFcm.receipt(key);
            }
            var attempt = provider.sendPrepared(new PushRequest(notificationId, FcmPushProvider.LAB_RECIPIENT,
                    "Notification Lab", "Synthetic campaign"), previousRejections);
            if (attempt.rejection() != null) {
                batches.recordFcmRejection(key, previousRejections, attempt.rejection());
                if (!attempt.rejection().retryDelay().isZero()) throw AwaitingFcm.retry(key);
                quarantineIfExhausted(key, previousRejections + 1);
                return;
            }
            var result = attempt.result();
            if (result.outcome() != PushResult.Outcome.ACCEPTED || result.providerMessageId() == null) {
                if (provider.isAcceptanceUnknown(notificationId, result)) {
                    batches.recordFcmAcceptanceUnknown(key, previousRejections);
                    throw AwaitingFcm.receipt(key);
                }
                throw new IllegalStateException("Prepared FCM lab delivery did not return an acceptance (" + result.errorCode() + ")");
            }
            complete(key, receiptFile.save(new FcmReceipt(notificationId, result.providerMessageId())));
        }

        private void quarantineIfExhausted(PreparedCampaignBatches.Key key, int rejections) {
            if (!provider.exhaustedMockRetries(rejections)) {
                throw new IllegalStateException("Prepared FCM lab rejection has no remaining attempts");
            }
            batches.quarantineExhaustedFcm(key);
        }

        private void complete(PreparedCampaignBatches.Key key, PreparedFcmReceiptFile.Entry acceptance) throws IOException {
            batches.complete(key, acceptance.acceptedAt(), mapper.writeValueAsBytes(acceptance.receipt()), false);
        }
    }
}
