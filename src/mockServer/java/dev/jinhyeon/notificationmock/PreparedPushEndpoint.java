package dev.jinhyeon.notificationmock;

import dev.jinhyeon.notificationprotocol.PreparedPushBatch;
import jakarta.annotation.PreDestroy;
import jakarta.servlet.http.HttpServletRequest;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.security.MessageDigest;
import java.util.Arrays;
import java.util.UUID;
import java.util.concurrent.Semaphore;
import java.util.stream.IntStream;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RestController;

/** Optional loopback bulk endpoint. A successful response follows the file and directory syncs. */
@RestController
@ConditionalOnProperty(name = "mock.prepared.enabled", havingValue = "true")
class PreparedPushEndpoint {
    private final Semaphore slots = new Semaphore(8);
    private final Object[] stripes = IntStream.range(0, 64).mapToObj(i -> new Object()).toArray();
    private final Object[] planLocks = IntStream.range(0, 16).mapToObj(i -> new Object()).toArray();
    private final PreparedPushBatch.Plan configuredPlan;
    private final Path journal;
    private final FileChannel leaseChannel;
    private final FileLock lease;

    PreparedPushEndpoint(@Value("${mock.prepared.campaign:}") String campaign,
                         @Value("${mock.prepared.targets:0}") int targets,
                         @Value("${mock.prepared.page-size:1000}") int pageSize,
                         @Value("${mock.prepared.journal}") String path) throws IOException {
        configuredPlan = campaign.isEmpty() ? null
                : new PreparedPushBatch.Plan(UUID.fromString(campaign), targets, pageSize);
        journal = Path.of(path).toAbsolutePath().normalize();
        createDurableDirectory(journal);
        var channel = FileChannel.open(journal.resolve(".owner"), StandardOpenOption.CREATE, StandardOpenOption.WRITE);
        try {
            lease = channel.tryLock();
            if (lease == null) throw new IOException("Prepared receipt journal is already in use");
            syncDirectory(journal.getParent());
            leaseChannel = channel;
        } catch (IOException | RuntimeException failure) {
            channel.close();
            throw failure;
        }
    }

    @PostMapping(path = PreparedPushBatch.PATH, consumes = MediaType.APPLICATION_OCTET_STREAM_VALUE,
            produces = MediaType.APPLICATION_OCTET_STREAM_VALUE)
    ResponseEntity<byte[]> accept(HttpServletRequest request) throws IOException {
        if (request.getContentLengthLong() > PreparedPushBatch.MAX_REQUEST_BYTES) return ResponseEntity.status(413).build();
        if (!slots.tryAcquire()) return ResponseEntity.status(503).build();
        try {
            byte[] body = request.getInputStream().readNBytes(PreparedPushBatch.MAX_REQUEST_BYTES + 1);
            if (body.length > PreparedPushBatch.MAX_REQUEST_BYTES) return ResponseEntity.status(413).build();
            PreparedPushBatch.Plan plan;
            PreparedPushBatch.Request batch;
            try {
                plan = configuredPlan == null ? new PreparedPushBatch.Plan(PreparedPushBatch.campaignId(body),
                        Integer.parseInt(request.getHeader(PreparedPushBatch.TARGET_COUNT_HEADER)), PreparedPushBatch.PAGE_SIZE)
                        : configuredPlan;
                batch = PreparedPushBatch.parse(plan, body);
            } catch (IllegalArgumentException invalid) {
                return ResponseEntity.badRequest().build();
            }
            try {
                Path directory = campaignDirectory(plan);
                if (directory == null) return ResponseEntity.status(409).build();
                int stripe = Math.floorMod(31 * plan.campaign().hashCode() + batch.batch(), stripes.length);
                synchronized (stripes[stripe]) {
                    return record(plan, directory, batch);
                }
            } catch (IOException unavailable) {
                return ResponseEntity.status(503).build();
            }
        } finally {
            slots.release();
        }
    }

    private Path campaignDirectory(PreparedPushBatch.Plan plan) throws IOException {
        Path directory = journal.resolve(plan.campaign().toString());
        synchronized (planLocks[Math.floorMod(plan.campaign().hashCode(), planLocks.length)]) {
            createDurableDirectory(directory);
            // All later requests for this ID must use the same ordinal space, including after restart.
            Path manifest = directory.resolve("plan");
            byte[] expected = ByteBuffer.allocate(8).putInt(plan.targets()).putInt(plan.pageSize()).array();
            if (Files.exists(manifest)) {
                if (Files.size(manifest) != expected.length || !Arrays.equals(Files.readAllBytes(manifest), expected)) {
                    return null;
                }
            } else {
                writeDurably(manifest, expected);
            }
            return directory;
        }
    }

    private ResponseEntity<byte[]> record(PreparedPushBatch.Plan plan, Path directory,
                                          PreparedPushBatch.Request request) throws IOException {
        Path destination = directory.resolve(request.batch() + ".receipt");
        if (Files.exists(destination)) {
            if (Files.size(destination) > PreparedPushBatch.MAX_RESPONSE_BYTES) return ResponseEntity.status(503).build();
            byte[] existing = Files.readAllBytes(destination);
            if (existing.length < PreparedPushBatch.RESPONSE_HEADER) return ResponseEntity.status(503).build();
            if (!MessageDigest.isEqual(request.digest(), PreparedPushBatch.receiptDigest(existing))) {
                return ResponseEntity.status(409).build();
            }
            if (!PreparedPushBatch.validReceipt(plan, request.batch(), request.digest(), existing)) {
                return ResponseEntity.status(503).build();
            }
            // A rename that survived an interrupted response must also pass the directory sync.
            syncDirectory(directory);
            return accepted(existing, true);
        }
        byte[] receipt = PreparedPushBatch.receipt(plan, request);
        writeDurably(destination, receipt);
        return accepted(receipt, false);
    }

    private static void writeDurably(Path destination, byte[] bytes) throws IOException {
        Path directory = destination.getParent();
        Path pending = Files.createTempFile(directory, ".pending-", ".tmp");
        try {
            try (var file = FileChannel.open(pending, StandardOpenOption.WRITE)) {
                var data = ByteBuffer.wrap(bytes);
                while (data.hasRemaining()) file.write(data);
                file.force(true);
            }
            Files.move(pending, destination, StandardCopyOption.ATOMIC_MOVE);
            syncDirectory(directory);
        } finally {
            Files.deleteIfExists(pending);
        }
    }

    private static ResponseEntity<byte[]> accepted(byte[] receipt, boolean replayed) {
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_OCTET_STREAM);
        headers.set(PreparedPushBatch.REPLAY_HEADER, Boolean.toString(replayed));
        return ResponseEntity.accepted().headers(headers).body(receipt);
    }

    private static void syncDirectory(Path path) throws IOException {
        try (var directory = FileChannel.open(path, StandardOpenOption.READ)) {
            directory.force(true);
        }
    }

    private static void createDurableDirectory(Path path) throws IOException {
        if (Files.isDirectory(path)) return;
        Path parent = path.getParent();
        if (parent == null) throw new IOException("Prepared journal has no usable parent");
        createDurableDirectory(parent);
        try {
            Files.createDirectory(path);
        } catch (FileAlreadyExistsException concurrentCreate) {
            if (!Files.isDirectory(path)) throw concurrentCreate;
        }
        syncDirectory(parent);
    }

    @PreDestroy
    void close() throws IOException {
        try (leaseChannel) {
            lease.release();
        }
    }
}
