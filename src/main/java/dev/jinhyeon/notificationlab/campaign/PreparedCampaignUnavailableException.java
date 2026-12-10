package dev.jinhyeon.notificationlab.campaign;

public class PreparedCampaignUnavailableException extends RuntimeException {
    public PreparedCampaignUnavailableException() {
        super("Prepared campaign delivery is disabled");
    }
}
