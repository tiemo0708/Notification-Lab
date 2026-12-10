package dev.jinhyeon.notificationlab.worker;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.github.dockerjava.api.model.PortBinding;
import com.github.dockerjava.api.model.Ports;
import dev.jinhyeon.notificationlab.campaign.CampaignChunk;
import dev.jinhyeon.notificationlab.campaign.CampaignRequest;
import dev.jinhyeon.notificationlab.campaign.CampaignStore;
import dev.jinhyeon.notificationlab.campaign.SyntheticCampaignAudience;
import dev.jinhyeon.notificationlab.campaign.batch.CampaignTargetWriter;
import dev.jinhyeon.notificationlab.campaign.prepared.PreparedCampaignBatches;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Clock;
import java.time.Instant;
import java.util.Comparator;
import java.util.UUID;
import java.util.stream.IntStream;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.batch.item.Chunk;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.jdbc.support.JdbcTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.containers.MySQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import static org.assertj.core.api.Assertions.assertThat;

@Testcontainers
class CampaignTargetPreloaderTest {
    @Container
    static final MySQLContainer<?> MYSQL = new MySQLContainer<>("mysql:8.4.8")
            .withDatabaseName("notification_lab").withUsername("notification_test")
            .withPassword(UUID.randomUUID().toString()).withCommand("--default-time-zone=+00:00")
            .withUrlParam("connectionTimeZone", "UTC").withUrlParam("forceConnectionTimeZoneToSession", "true")
            .withCreateContainerCmdModifier(cmd -> cmd.getHostConfig().withPortBindings(
                    new PortBinding(Ports.Binding.bindIpAndPort("127.0.0.1", 0), cmd.getExposedPorts()[0])));

    @Test
    @Timeout(120)
    void preloadsFirstTwoHundredOutboxEventsIncludingAnEarlierPartialChunk() {
        var source = new DriverManagerDataSource(MYSQL.getJdbcUrl(), MYSQL.getUsername(), MYSQL.getPassword());
        Flyway.configure().dataSource(source).load().migrate();
        var db = new JdbcTemplate(source);
        var transactions = new TransactionTemplate(new JdbcTransactionManager(source));
        var campaigns = new CampaignStore(db, new PreparedCampaignBatches(db, new ObjectMapper()));
        int targetCount = 200 * CampaignChunk.SIZE + 1;
        var created = campaigns.create(new CampaignRequest("preload-order", "Synthetic", "Synthetic", targetCount,
                Instant.now().plusSeconds(140)), "preload-order", null);
        var campaign = transactions.execute(status -> campaigns.start(created.campaignId(), null).campaign());
        var writer = new CampaignTargetWriter(campaign, db, 3, true);
        transactions.executeWithoutResult(status -> {
            for (int after = 0; after < targetCount; after += CampaignChunk.SIZE) {
                writer.write(new Chunk<>(SyntheticCampaignAudience.read(campaign, after, CampaignChunk.SIZE).items()));
            }
        });

        var partial = new CampaignChunk(campaign.campaignId(), targetCount, 1);
        assertThat(db.update("UPDATE outbox_event SET available_at=TIMESTAMPADD(SECOND, -1, available_at) WHERE event_id=?",
                partial.eventId().toString())).isOne();
        var fullChunks = IntStream.range(0, 200)
                .mapToObj(i -> new CampaignChunk(campaign.campaignId(), i * CampaignChunk.SIZE + 1L, CampaignChunk.SIZE))
                .sorted(Comparator.comparing(chunk -> chunk.eventId().toString())).toList();

        var preloader = new CampaignTargetPreloader(db, Clock.systemUTC(), new SimpleMeterRegistry());
        preloader.preloadUpcoming();
        assertThat(preloader.take(partial)).singleElement()
                .satisfies(target -> assertThat(target.ordinal()).isEqualTo(targetCount));
        assertThat(preloader.take(fullChunks.getLast())).isNull();
        for (var chunk : fullChunks.subList(0, fullChunks.size() - 1)) {
            assertThat(preloader.take(chunk)).hasSize(CampaignChunk.SIZE);
        }
        assertThat(db.queryForObject("SELECT COUNT(*) FROM outbox_event WHERE status='PENDING' AND attempt_count=0", Integer.class))
                .isEqualTo(201);
    }
}
