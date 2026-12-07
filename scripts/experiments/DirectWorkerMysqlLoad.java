package dev.jinhyeon.notificationlab.worker;

import com.fasterxml.jackson.databind.ObjectMapper;
import dev.jinhyeon.notificationlab.campaign.Campaign;
import dev.jinhyeon.notificationlab.campaign.CampaignAudiencePage.Target;
import dev.jinhyeon.notificationlab.campaign.CampaignChunk;
import dev.jinhyeon.notificationlab.campaign.batch.CampaignTargetIds;
import dev.jinhyeon.notificationlab.campaign.batch.CampaignTargetWriter;
import dev.jinhyeon.notificationlab.campaign.batch.DirectReceiptFeed;
import dev.jinhyeon.notificationlab.config.DeliveryProperties;
import dev.jinhyeon.notificationlab.config.TrafficProperties;
import dev.jinhyeon.notificationlab.notification.JdbcNotificationStore;
import dev.jinhyeon.notificationlab.notification.NotificationStatus;
import java.io.BufferedOutputStream;
import java.io.DataOutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.ResultSet;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.Executors;
import org.flywaydb.core.Flyway;
import org.springframework.batch.item.Chunk;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.SingleConnectionDataSource;
import org.springframework.transaction.support.DefaultTransactionStatus;
import org.springframework.transaction.support.TransactionTemplate;
import static dev.jinhyeon.notificationlab.campaign.batch.DirectReceiptFeed.*;

/** The direct HTTP clients never join these transactions. All inputs and stores are disposable. */
public final class DirectWorkerMysqlLoad {
    private static final int BATCH = 5;
    private static final String URL = "jdbc:mysql://127.0.0.1:3306/notification_lab?connectionTimeZone=UTC&sslMode=DISABLED&allowPublicKeyRetrieval=true";
    private static final String USER = "notification_test";
    private static final String PASSWORD = System.getenv("MYSQL_PASSWORD");

    public static void main(String[] args) throws Exception {
        try {
            execute(UUID.fromString(Files.readString(Path.of("/campaign-id")).strip()));
        } catch (Exception | Error problem) {
            Files.writeString(Path.of("/lab/shared/mock-failed"), "Worker MySQL load failed");
            throw problem;
        }
    }

    private static void execute(UUID campaign) throws Exception {
        Flyway.configure().dataSource(URL, USER, PASSWORD).load().migrate();
        try (var db = connect()) {
            prepare(db, WARM_ID, WARM, "WARMUP");
            prepare(db, campaign, TARGETS, "CAMPAIGN");
        }
        signal("db-prepared");
        // The runner performs a clean MySQL stop/start to flush preparation writes before warm-up.
        awaitSignal("db-resumed");
        var feeds = new ArrayList<DirectReceiptFeed>();
        for (int lane = 0; lane < LANES; lane++) feeds.add(DirectReceiptFeed.open(lane, true));
        signal("db-ready");
        var lanes = new ArrayList<LaneResult>();
        try (var pool = Executors.newFixedThreadPool(LANES)) {
            var jobs = new ArrayList<Callable<LaneResult>>();
            for (int lane = 0; lane < LANES; lane++) {
                int index = lane;
                jobs.add(() -> runLane(index, feeds.get(index), campaign));
            }
            for (var result : pool.invokeAll(jobs)) lanes.add(result.get());
        }
        var report = new LinkedHashMap<String, Object>();
        try (var db = connect()) {
            var jdbc = new JdbcTemplate(db);
            report.put("mysql", jdbc.queryForMap("""
                    SELECT VERSION() AS version, @@innodb_flush_log_at_trx_commit AS flushAtCommit,
                        @@sync_binlog AS syncBinlog, @@log_bin AS logBin, @@innodb_buffer_pool_size AS bufferPoolBytes
                    """));
            report.put("matchedWarm", verify(db, feeds, WARM_ID, WARM, 0));
            report.put("matchedCampaign", verify(db, feeds, campaign, TARGETS, WARM / LANES));
            var attempts = jdbc.queryForObject("SELECT COUNT(*) FROM delivery_attempt", Integer.class);
            require(attempts == WARM + TARGETS, "Unexpected attempt ledger count");
            report.put("totalAttempts", attempts);
        }
        report.put("sessionComCommitDeltas", lanes.stream().map(LaneResult::commits).toList());
        report.put("batchSize", BATCH);
        try (var out = new DataOutputStream(new BufferedOutputStream(Files.newOutputStream(Path.of("db-commits.bin"))))) {
            out.writeBytes("NDC1");
            out.writeInt(LANES);
            for (var lane : lanes) {
                out.writeInt(lane.commits);
                for (int i = 0; i < lane.commits; i++) {
                    out.writeLong(lane.trace.finished[i]);
                    out.writeLong(lane.trace.duration[i]);
                }
            }
        }
        new ObjectMapper().writeValue(Path.of("db-report.json").toFile(), report);
    }

    private static SingleConnectionDataSource connect() {
        return new SingleConnectionDataSource(URL, USER, PASSWORD, true);
    }

    private static void prepare(SingleConnectionDataSource db, UUID id, int size, String title) {
        var jdbc = new JdbcTemplate(db);
        var tx = new TransactionTemplate(new DataSourceTransactionManager(db));
        var campaign = new Campaign(id, "direct-synthetic", title, "synthetic body", "SYNTHETIC_V1",
                size, Campaign.Status.START_REQUESTED, Instant.now(), Instant.now());
        jdbc.update("""
                INSERT INTO campaign (campaign_id, idempotency_key, name, title, body, audience, target_count,
                    status, created_at, start_requested_at) VALUES (?, ?, ?, ?, ?, ?, ?, 'START_REQUESTED',
                    UTC_TIMESTAMP(6), UTC_TIMESTAMP(6))
                """, id.toString(), id.toString(), campaign.name(), title, campaign.body(), campaign.audience(), size);
        var writer = new CampaignTargetWriter(campaign, jdbc, 3, true);
        for (int start = 1; start <= size; start += CampaignChunk.SIZE) {
            var chunk = new Chunk<Target>();
            for (int ordinal = start; ordinal < start + CampaignChunk.SIZE; ordinal++) {
                chunk.add(new Target(ordinal, "synthetic-v1-" + ordinal));
            }
            tx.executeWithoutResult(ignored -> writer.write(chunk));
        }
    }

    private static final class CommitTrace extends DataSourceTransactionManager {
        final long[] finished = new long[2 * TARGETS / LANES / BATCH];
        final long[] duration = new long[finished.length];
        int count;
        boolean armed;
        CommitTrace(SingleConnectionDataSource db) { super(db); }
        @Override protected void doCommit(DefaultTransactionStatus status) {
            if (!armed) { super.doCommit(status); return; }
            long start = System.nanoTime();
            super.doCommit(status);
            long elapsed = System.nanoTime() - start;
            Instant end = Instant.now();
            finished[count] = end.getEpochSecond() * 1_000_000_000L + end.getNano();
            duration[count++] = elapsed;
        }
    }

    private record LaneResult(int commits, CommitTrace trace) { }

    private static LaneResult runLane(int lane, DirectReceiptFeed feed, UUID campaign) throws Exception {
        try (var db = connect()) {
            var jdbc = new JdbcTemplate(db);
            var trace = new CommitTrace(db);
            var tx = new TransactionTemplate(trace);
            var store = new WorkerStore(jdbc, new JdbcNotificationStore(jdbc), new RetryPolicy(new DeliveryProperties(3, 100, 1000)),
                    new TrafficProperties(TrafficProperties.Lane.CAMPAIGN, true, 1000, 10), true, false, false);
            phase(lane, feed, WARM_ID, WARM, 0, store, tx);
            long before = commits(jdbc);
            signal("db-warm-" + lane);
            awaitSignal("send");
            trace.armed = true;
            phase(lane, feed, campaign, TARGETS, WARM / LANES, store, tx);
            trace.armed = false;
            long actual = commits(jdbc) - before;
            require(actual == trace.count && actual == trace.finished.length, "MySQL commit counter mismatch");
            return new LaneResult(trace.count, trace);
        }
    }

    private static long commits(JdbcTemplate jdbc) {
        return jdbc.queryForObject("SHOW SESSION STATUS LIKE 'Com_commit'", (rs, row) -> rs.getLong(2));
    }

    private static void phase(int lane, DirectReceiptFeed feed, UUID campaign, int size, int offset,
                              WorkerStore store, TransactionTemplate tx) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofMinutes(10).toNanos();
        for (int i = 0; i < size / LANES; i += BATCH) {
            int ordinal = lane + 1 + i * LANES;
            int chunkStart = 1 + (ordinal - 1) / CampaignChunk.SIZE * CampaignChunk.SIZE;
            var event = new CampaignChunk(campaign, chunkStart, CampaignChunk.SIZE).eventId();
            var requests = new ArrayList<WorkerStore.CampaignClaimRequest>(BATCH);
            for (int j = 0; j < BATCH; j++) {
                var ids = CampaignTargetIds.of(campaign, ordinal + j * LANES);
                requests.add(new WorkerStore.CampaignClaimRequest(ids.notificationId(), ids.taskId(), UUID.randomUUID().toString()));
            }
            var claims = tx.execute(ignored -> store.claimCampaignBatch(event, requests));
            feed.await(offset + i + BATCH, deadline); // No DB transaction open while HTTP receipts are outstanding.
            int first = offset + i;
            tx.executeWithoutResult(ignored -> {
                for (int j = 0; j < BATCH; j++) {
                    var claim = claims.get(j).orElseThrow();
                    require(claim.send(), "Unsendable synthetic claim");
                    var accepted = claim.notification().completed(NotificationStatus.PROVIDER_ACCEPTED,
                            "http-mock-" + feed.receipt(first + j), null, Instant.now());
                    require(!store.complete(accepted, requests.get(j).token()), "Unexpected retry");
                }
            });
        }
    }

    private static int verify(SingleConnectionDataSource db, List<DirectReceiptFeed> feeds,
                              UUID campaign, int size, int offset) throws Exception {
        try (var select = db.getConnection().prepareStatement("""
                SELECT c.target_ordinal, n.provider_message_id FROM campaign_target c
                JOIN notification n ON n.notification_id=c.notification_id JOIN delivery_task t ON t.task_id=c.task_id
                JOIN delivery_attempt a ON a.task_id=t.task_id WHERE c.campaign_id=? AND n.status='PROVIDER_ACCEPTED'
                AND n.worker_token IS NULL AND t.attempt_count=1 AND a.attempt_no=1 AND a.outcome=n.status
                AND a.completed_at IS NOT NULL ORDER BY c.target_ordinal
                """, ResultSet.TYPE_FORWARD_ONLY, ResultSet.CONCUR_READ_ONLY)) {
            select.setFetchSize(Integer.MIN_VALUE);
            select.setString(1, campaign.toString());
            int count = 0;
            try (var rows = select.executeQuery()) {
                while (rows.next()) {
                    int index = count++;
                    require(rows.getInt(1) == index + 1 && rows.getString(2).equals(
                            "http-mock-" + feeds.get(index % LANES).receipt(offset + index / LANES)),
                            "Unexpected MySQL target or receipt");
                }
            }
            require(count == size, "Missing MySQL results");
            return count;
        }
    }

    private static void require(boolean ok, String message) {
        if (!ok) throw new IllegalStateException(message);
    }
}
