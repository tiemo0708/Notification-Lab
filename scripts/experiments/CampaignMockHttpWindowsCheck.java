package dev.jinhyeon.notificationlab.campaign.batch;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;

import org.junit.Test;

public class CampaignMockHttpWindowsCheck {
    @Test
    public void countsOverlapsRegardlessOfCompletionOrderWithoutCountingTouchingWindowsTwice() {
        var window = new CampaignMockHttpWindows(2);
        window.record(20, 25);
        window.record(10, 20);
        assertEquals(1, window.peak());
        window.record(19, 30);
        window.record(20, 22);
        assertEquals(4, window.observed());
        assertEquals(3, window.peak());
        assertThrows(IllegalStateException.class, () -> window.record(40, 40));
    }
}
