package dev.jinhyeon.notificationmock;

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
    private final PreparedPushBatch.Plan plan;
    private final Path journal;
    private final FileChannel leaseChannel;
    private final FileLock lease;

    PreparedPushEndpoint(@Value("${mock.prepared.campaign}") String campaign,
                         @Value("${mock.prepared.targets}") int targets,
                         @Value("${mock.prepared.page-size}") int pageSize,
                         @Value("${mock.prepared.journal}") String path) throws IOException {
        plan = new PreparedPushBatch.Plan(UUID.fromString(campaign), targets, pageSize);
        journal = Path.of(path).toAbsolutePath().normalize().resolve(plan.campaign().toString());
        createDurableDirectory(journal);
        var channel = FileChannel.open(journal.resolve(".owner"), StandardOpenOption.CREATE, StandardOpenOption.WRITE);
        try {
            lease = channel.tryLock();
            if (lease == null) throw new IOException("Prepared receipt journal is already in use");
            // The campaign directory also needs a durable parent entry.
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
            PreparedPushBatch.Request batch;
            try {
                batch = PreparedPushBatch.parse(plan, body);
            } catch (IllegalArgumentException invalid) {
                return ResponseEntity.badRequest().build();
            }
            try {
                synchronized (stripes[batch.batch() % stripes.length]) {
                    return record(batch);
                }
            } catch (IOException unavailable) {
                return ResponseEntity.status(503).build();
            }
        } finally {
            slots.release();
        }
    }

    private ResponseEntity<byte[]> record(PreparedPushBatch.Request request) throws IOException {
        Path destination = journal.resolve(request.batch() + ".receipt");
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
            syncDirectory(journal);
            return accepted(existing, true);
        }
        byte[] receipt = PreparedPushBatch.receipt(plan, request);
        Path pending = Files.createTempFile(journal, ".pending-", ".receipt");
        try {
            try (var file = FileChannel.open(pending, StandardOpenOption.WRITE)) {
                var data = ByteBuffer.wrap(receipt);
                while (data.hasRemaining()) file.write(data);
                file.force(true);
            }
            Files.move(pending, destination, StandardCopyOption.ATOMIC_MOVE);
            syncDirectory(journal);
            return accepted(receipt, false);
        } finally {
            Files.deleteIfExists(pending);
        }
    }

    private static ResponseEntity<byte[]> accepted(byte[] receipt, boolean replayed) {
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_OCTET_STREAM);
        headers.set("X-Idempotent-Replay", Boolean.toString(replayed));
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
