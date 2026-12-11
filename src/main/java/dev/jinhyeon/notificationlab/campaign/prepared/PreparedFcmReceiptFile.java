package dev.jinhyeon.notificationlab.campaign.prepared;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import dev.jinhyeon.notificationlab.campaign.prepared.PreparedCampaignBatches.FcmReceipt;
import dev.jinhyeon.notificationlab.config.FcmLabProperties;
import dev.jinhyeon.notificationlab.provider.FcmMessageName;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.UUID;

/** Keeps the acceptance from the single permitted FCM send across Worker restarts. */
final class PreparedFcmReceiptFile {
    private static final int MAX_BYTES = 1024;

    record Entry(String projectId, Instant acceptedAt, FcmReceipt receipt) { }

    private final Path file;
    private final String projectId;
    private final ObjectMapper mapper;

    PreparedFcmReceiptFile(FcmLabProperties config, ObjectMapper mapper) {
        Path marker = config.sendMarker().toAbsolutePath();
        this.file = marker.resolveSibling(marker.getFileName() + ".receipt.json");
        this.projectId = config.projectId();
        this.mapper = mapper;
    }

    Entry read(UUID notificationId) throws IOException {
        byte[] contents;
        try (var input = Files.newInputStream(file)) {
            contents = input.readNBytes(MAX_BYTES + 1);
        } catch (NoSuchFileException missing) {
            return null;
        }
        if (contents.length > MAX_BYTES) throw new IOException("Prepared FCM receipt file is too large");
        Entry saved = mapper.readerFor(Entry.class)
                .with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS).readValue(contents);
        if (saved == null || saved.acceptedAt() == null || saved.projectId() == null || saved.receipt() == null
                || saved.receipt().notificationId() == null
                || !FcmMessageName.matchesProject(saved.receipt().providerMessageId(), saved.projectId())) {
            throw new IOException("Invalid prepared FCM receipt file");
        }
        return projectId.equals(saved.projectId()) && notificationId.equals(saved.receipt().notificationId())
                ? saved : null;
    }

    Entry save(FcmReceipt receipt) throws IOException {
        var entry = new Entry(projectId, Instant.now().truncatedTo(ChronoUnit.MICROS), receipt);
        byte[] contents = mapper.writeValueAsBytes(entry);
        Path temporary = Files.createTempFile(file.getParent(), ".prepared-fcm-receipt-", ".tmp");
        try {
            Files.write(temporary, contents, StandardOpenOption.WRITE, StandardOpenOption.TRUNCATE_EXISTING,
                    StandardOpenOption.SYNC);
            Files.move(temporary, file, StandardCopyOption.ATOMIC_MOVE);
        } finally {
            Files.deleteIfExists(temporary);
        }
        return entry;
    }
}
