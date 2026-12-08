package dev.jinhyeon.notificationlab.campaign.batch;

import java.util.Arrays;

/** Measures campaign-only servlet overlap in the Mock JVM, across both client JVMs. */
final class CampaignMockHttpWindows {
    private final int capacity;
    private long[] starts;
    private long[] ends;
    private int observed;

    CampaignMockHttpWindows(int targets) {
        capacity = Math.multiplyExact(targets, 4);
        starts = new long[targets];
        ends = new long[targets];
    }

    void record(long start, long end) {
        if (end <= start || observed == capacity) {
            throw new IllegalStateException("Invalid or excess Mock HTTP samples");
        }
        if (observed == starts.length) {
            int size = Math.min(capacity, observed * 2);
            starts = Arrays.copyOf(starts, size);
            ends = Arrays.copyOf(ends, size);
        }
        starts[observed] = start;
        ends[observed++] = end;
    }

    int observed() {
        return observed;
    }

    int peak() {
        long[] arrivals = Arrays.copyOf(starts, observed);
        long[] departures = Arrays.copyOf(ends, observed);
        Arrays.sort(arrivals);
        Arrays.sort(departures);
        int ended = 0;
        int peak = 0;
        for (int i = 0; i < observed; i++) {
            while (ended < observed && departures[ended] <= arrivals[i]) ended++;
            peak = Math.max(peak, i + 1 - ended);
        }
        return peak;
    }
}
