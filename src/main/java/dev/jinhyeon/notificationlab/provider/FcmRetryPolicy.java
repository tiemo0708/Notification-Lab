package dev.jinhyeon.notificationlab.provider;

import java.time.Duration;
import java.time.Instant;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.util.concurrent.ThreadLocalRandom;

/** Delays for explicit rejections from the loopback FCM test server only. */
final class FcmRetryPolicy {
    static final int MAX_ATTEMPTS = 3;
    private static final long MAX_SECONDS = 3600;

    private FcmRetryPolicy() { }

    // Zero means no further attempt. Never shorten a server's delay to fit the lab budget.
    static Duration delay(int status, int attempt, String retryAfter, Instant now) {
        if (attempt < 1 || attempt >= MAX_ATTEMPTS || (status != 429 && status != 503)) return Duration.ZERO;
        long requested = requestedSeconds(retryAfter, now);
        if (requested > MAX_SECONDS) return Duration.ZERO;
        long base = (status == 429 ? 60L : 10L) << (attempt - 1);
        long floor = Math.max(base, requested);
        long jitter = status == 503 ? ThreadLocalRandom.current().nextLong(base * 200 + 1) : 0;
        return Duration.ofMillis(Math.min(MAX_SECONDS * 1000, floor * 1000 + jitter));
    }

    private static long requestedSeconds(String value, Instant now) {
        if (value == null || value.isBlank()) return 0;
        String header = value.strip();
        if (header.matches("[0-9]+")) {
            try {
                return Long.parseLong(header);
            } catch (NumberFormatException overflow) {
                return MAX_SECONDS + 1;
            }
        }
        try {
            Instant due = ZonedDateTime.parse(header, DateTimeFormatter.RFC_1123_DATE_TIME).toInstant();
            return Math.max(0, due.getEpochSecond() - now.getEpochSecond());
        } catch (DateTimeParseException invalid) {
            return 0;
        }
    }
}
