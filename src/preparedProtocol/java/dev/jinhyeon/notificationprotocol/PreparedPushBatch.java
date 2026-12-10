package dev.jinhyeon.notificationprotocol;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Arrays;
import java.util.UUID;

/** Bounded wire format for a single synthetic campaign with one shared message body. */
public final class PreparedPushBatch {
    public static final String PATH = "/prepared-campaign/pushes";
    public static final String TARGET_COUNT_HEADER = "X-Campaign-Target-Count";
    public static final String REPLAY_HEADER = "X-Idempotent-Replay";
    public static final int PAGE_SIZE = 1000;
    public static final int MAX_ITEMS = 1024;
    private static final int CONTENT_LIMIT = 4096;
    private static final int REQUEST_HEADER = 28;
    public static final int RESPONSE_HEADER = 56;
    private static final int REQUEST_ITEM = 20;
    private static final int RECEIPT_ITEM = 32;
    public static final int MAX_REQUEST_BYTES = REQUEST_HEADER + CONTENT_LIMIT + MAX_ITEMS * REQUEST_ITEM;
    public static final int MAX_RESPONSE_BYTES = RESPONSE_HEADER + MAX_ITEMS * RECEIPT_ITEM;

    public record Plan(UUID campaign, int targets, int pageSize) {
        public Plan {
            if (campaign == null || targets < 1 || targets > 1_000_000 || pageSize < 1 || pageSize > MAX_ITEMS) {
                throw new IllegalArgumentException("Invalid prepared campaign plan");
            }
        }

        public int batches() {
            return Math.ceilDiv(targets, pageSize);
        }

        public int first(int batch) {
            if (batch < 0 || batch >= batches()) throw new IllegalArgumentException("Invalid prepared batch");
            return batch * pageSize;
        }

        public int count(int batch) {
            return Math.min(pageSize, targets - first(batch));
        }

        public UUID notificationId(int ordinal) {
            return new UUID(campaign.getMostSignificantBits(), campaign.getLeastSignificantBits() + ordinal);
        }
    }

    public record Request(int batch, byte[] digest) { }

    private PreparedPushBatch() { }

    public static byte[] request(Plan plan, int batch, String message) {
        byte[] content = message.getBytes(StandardCharsets.UTF_8);
        if (content.length == 0 || content.length > CONTENT_LIMIT) throw new IllegalArgumentException("Invalid message size");
        int count = plan.count(batch);
        var out = ByteBuffer.allocate(REQUEST_HEADER + content.length + count * REQUEST_ITEM);
        putUuid(out, plan.campaign());
        out.putInt(batch).putInt(count).putInt(content.length).put(content);
        int first = plan.first(batch);
        for (int offset = 0; offset < count; offset++) {
            int ordinal = first + offset;
            out.putInt(ordinal);
            putUuid(out, plan.notificationId(ordinal));
        }
        return out.array();
    }

    public static UUID campaignId(byte[] request) {
        if (request.length < REQUEST_HEADER || request.length > MAX_REQUEST_BYTES) {
            throw new IllegalArgumentException("Invalid request length");
        }
        return getUuid(ByteBuffer.wrap(request));
    }

    public static Request parse(Plan plan, byte[] request) {
        if (request.length < REQUEST_HEADER || request.length > MAX_REQUEST_BYTES) {
            throw new IllegalArgumentException("Invalid request length");
        }
        var data = ByteBuffer.wrap(request);
        UUID campaign = getUuid(data);
        int batch = data.getInt();
        int count = data.getInt();
        int length = data.getInt();
        if (!plan.campaign().equals(campaign) || count != plan.count(batch)
                || length < 1 || length > CONTENT_LIMIT || data.remaining() != length + count * REQUEST_ITEM) {
            throw new IllegalArgumentException("Invalid prepared batch header");
        }
        data.position(data.position() + length);
        int first = plan.first(batch);
        for (int offset = 0; offset < count; offset++) {
            int ordinal = first + offset;
            if (data.getInt() != ordinal || !getUuid(data).equals(plan.notificationId(ordinal))) {
                throw new IllegalArgumentException("Unexpected prepared recipient");
            }
        }
        return new Request(batch, hash(request));
    }

    public static byte[] hash(byte[] bytes) {
        try {
            return MessageDigest.getInstance("SHA-256").digest(bytes);
        } catch (NoSuchAlgorithmException impossible) {
            throw new IllegalStateException(impossible);
        }
    }

    public static byte[] receipt(Plan plan, Request request) {
        int batch = request.batch();
        int count = plan.count(batch);
        var data = ByteBuffer.allocate(RESPONSE_HEADER + count * RECEIPT_ITEM);
        putUuid(data, plan.campaign());
        data.putInt(batch).putInt(count).put(request.digest());
        int first = plan.first(batch);
        for (int offset = 0; offset < count; offset++) {
            UUID notification = plan.notificationId(first + offset);
            putUuid(data, notification);
            putUuid(data, providerReceipt(notification));
        }
        return data.array();
    }

    public static boolean validReceipt(Plan plan, int batch, byte[] digest, byte[] response) {
        int count = plan.count(batch);
        if (response.length != RESPONSE_HEADER + count * RECEIPT_ITEM || !Arrays.equals(digest, receiptDigest(response))) {
            return false;
        }
        var data = ByteBuffer.wrap(response);
        if (!plan.campaign().equals(getUuid(data)) || batch != data.getInt() || count != data.getInt()) return false;
        data.position(RESPONSE_HEADER);
        int first = plan.first(batch);
        for (int offset = 0; offset < count; offset++) {
            UUID notification = plan.notificationId(first + offset);
            if (!getUuid(data).equals(notification) || !getUuid(data).equals(providerReceipt(notification))) return false;
        }
        return true;
    }

    public static byte[] receiptDigest(byte[] response) {
        if (response.length < RESPONSE_HEADER) throw new IllegalArgumentException("Incomplete prepared receipt");
        return Arrays.copyOfRange(response, RESPONSE_HEADER - 32, RESPONSE_HEADER);
    }

    private static UUID providerReceipt(UUID notification) {
        return new UUID(notification.getMostSignificantBits() ^ 0x7f3b8b0abf00471fL,
                notification.getLeastSignificantBits() ^ 0x95c1fbb072aef9a9L);
    }

    private static void putUuid(ByteBuffer out, UUID value) {
        out.putLong(value.getMostSignificantBits()).putLong(value.getLeastSignificantBits());
    }

    private static UUID getUuid(ByteBuffer in) {
        return new UUID(in.getLong(), in.getLong());
    }
}
