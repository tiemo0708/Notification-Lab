package dev.jinhyeon.notificationlab.campaign;

public class InvalidPreparedCampaignSizeException extends RuntimeException {
    public InvalidPreparedCampaignSizeException() {
        super("Prepared FCM lab campaigns require exactly one synthetic target");
    }
}
