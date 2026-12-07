package dev.jinhyeon.notificationlab.campaign.batch;

import java.io.IOException;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.util.UUID;

/** One HTTP sender publishes into one bounded Linux tmpfs page range. It never waits for MySQL. */
public final class DirectReceiptFeed {
    public static final int LANES = 4;
    public static final int TARGETS = 100_000;
    public static final int WARM = DirectMockAcceptance.WARM;
    public static final UUID WARM_ID = DirectMockAcceptance.WARM_ID;
    private static final int CAPACITY = (WARM + TARGETS) / LANES;
    private static final VarHandle COUNT = MethodHandles.byteBufferViewVarHandle(int[].class, ByteOrder.nativeOrder());
    private final ByteBuffer data;
    private int published;

    private DirectReceiptFeed(ByteBuffer data) { this.data = data; }

    public static DirectReceiptFeed open(int lane, boolean create) throws IOException {
        Path path = Path.of("/dev/shm", "direct-receipts-" + lane);
        var options = create ? new StandardOpenOption[]{StandardOpenOption.CREATE_NEW, StandardOpenOption.READ, StandardOpenOption.WRITE}
                : new StandardOpenOption[]{StandardOpenOption.READ, StandardOpenOption.WRITE};
        try (var file = FileChannel.open(path, options)) {
            long bytes = 8L + 16L * CAPACITY;
            if (!create && file.size() != bytes) throw new IOException("Unexpected receipt buffer size");
            return new DirectReceiptFeed(file.map(FileChannel.MapMode.READ_WRITE, 0, bytes));
        }
    }

    void publish(UUID receipt) {
        if (published >= CAPACITY) throw new IllegalStateException("Receipt buffer full");
        int address = 8 + 16 * published;
        data.putLong(address, receipt.getMostSignificantBits());
        data.putLong(address + 8, receipt.getLeastSignificantBits());
        COUNT.setRelease(data, 0, ++published);
    }

    public void await(int count, long deadline) throws InterruptedException {
        while ((int) COUNT.getAcquire(data, 0) < count) {
            if (System.nanoTime() >= deadline) throw new IllegalStateException("Timed out waiting for HTTP receipts");
            Thread.sleep(Duration.ofMillis(1));
        }
    }

    /** Zero-based offset; caller has already acquired a published count greater than offset. */
    public UUID receipt(int offset) {
        int address = 8 + 16 * offset;
        return new UUID(data.getLong(address), data.getLong(address + 8));
    }

    public static void signal(String name) throws IOException { IsolatedCampaignMock.post(name, true); }

    public static void awaitSignal(String name) throws Exception {
        if (!IsolatedCampaignMock.receive(name, Boolean.class, Duration.ofMinutes(10)))
            throw new IllegalStateException("Invalid trial signal");
    }
}
