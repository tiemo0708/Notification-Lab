package dev.jinhyeon.notificationlab.provider;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.List;
import java.util.Map;

/** One append-only file per isolated trial. Only ordinals, counters and relative times leave the test. */
final class RealtimeTrialJournal {
    private static final ObjectMapper JSON = new ObjectMapper();
    private final Path file;

    RealtimeTrialJournal(Path fallback) throws IOException {
        this(Path.of(System.getProperty("preparedFcm.realtimeProgress", fallback.toString())), "trial-");
    }

    RealtimeTrialJournal(Path directory, String prefix) throws IOException {
        file = Files.createTempFile(Files.createDirectories(directory), prefix, ".jsonl");
    }

    Path file() { return file; }

    record Entry(String phase, String state, int phaseSize, int verifiedThrough, int confirmed202,
                 Integer unconfirmedPost, int phaseNotSent, int calls, int receipts, int replayCalls,
                 List<Long> apiUs, Map<String, Object> evidence) {
        Entry {
            if (verifiedThrough < 0 || verifiedThrough > confirmed202 || phaseNotSent < 0
                    || phaseNotSent + apiUs.size() + (unconfirmedPost == null ? 0 : 1) != phaseSize
                    || (unconfirmedPost != null && unconfirmedPost != confirmed202 + 1)) {
                throw new IllegalArgumentException("Inconsistent realtime progress");
            }
            apiUs = List.copyOf(apiUs);
            evidence = Map.copyOf(evidence);
        }
    }

    void write(Entry entry) throws IOException {
        String line = JSON.writeValueAsString(entry);
        System.out.println("FCM_PROGRESS " + line);
        Files.writeString(file, line + "\n", StandardOpenOption.WRITE, StandardOpenOption.APPEND,
                StandardOpenOption.SYNC);
    }
}
