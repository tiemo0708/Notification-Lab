package dev.jinhyeon.notificationlab.campaign.batch;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.time.Instant;

/** First observed HTTP 202 for each measured target, inclusive of the client-side timeout instant. */
record CampaignAcceptanceCheckpoint(String cutoffUtc, int targets, int uniqueCampaignAccepted, String lastAcceptedAtUtc) {
    static CampaignAcceptanceCheckpoint at(Instant cutoff, Instant[] firstAcceptedByOrdinal) {
        int count = 0;
        Instant last = null;
        for (int ordinal = 1; ordinal < firstAcceptedByOrdinal.length; ordinal++) {
            Instant accepted = firstAcceptedByOrdinal[ordinal];
            if (accepted != null && !accepted.isAfter(cutoff)) {
                count++;
                if (last == null || accepted.isAfter(last)) last = accepted;
            }
        }
        return new CampaignAcceptanceCheckpoint(cutoff.toString(), firstAcceptedByOrdinal.length - 1,
                count, last == null ? null : last.toString());
    }

    void save(ObjectMapper mapper, Path directory) throws IOException {
        Path tmp = Files.createTempFile(directory, "partial-mock-acceptance-", ".tmp");
        try {
            mapper.writerWithDefaultPrettyPrinter().writeValue(tmp.toFile(), this);
            Files.move(tmp, directory.resolve("partial-mock-acceptance.json"), StandardCopyOption.ATOMIC_MOVE);
        } finally {
            Files.deleteIfExists(tmp);
        }
    }
}
