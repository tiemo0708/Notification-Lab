-- A prepared FCM campaign has exactly one target. A confirmed rejection opens the next attempt.
CREATE TABLE prepared_fcm_send_claim (
    campaign_id CHAR(36) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    attempt_no TINYINT UNSIGNED NOT NULL,
    claimed_at DATETIME(6) NOT NULL,
    PRIMARY KEY (campaign_id, attempt_no),
    CONSTRAINT chk_prepared_fcm_attempt_no CHECK (attempt_no BETWEEN 1 AND 3),
    CONSTRAINT fk_prepared_fcm_send_campaign FOREIGN KEY (campaign_id)
        REFERENCES campaign(campaign_id) ON DELETE CASCADE
) ENGINE=InnoDB;
