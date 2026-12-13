-- A local mock campaign must never be released to the live FCM worker (or vice versa).
ALTER TABLE prepared_campaign_batch
    ADD COLUMN fcm_mock_only BOOLEAN NOT NULL DEFAULT FALSE,
    ADD CONSTRAINT chk_prepared_fcm_mock CHECK (
        fcm_mock_only = FALSE OR (fcm_mock_only = TRUE AND provider_kind = 'FCM'));

-- Each source can produce one new single-target campaign. Keep both batches for audit.
CREATE TABLE prepared_fcm_redrive (
    source_campaign_id CHAR(36) CHARACTER SET ascii COLLATE ascii_bin NOT NULL PRIMARY KEY,
    target_campaign_id CHAR(36) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    batch_no INT NOT NULL DEFAULT 0,
    reason VARCHAR(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    acknowledged BOOLEAN NOT NULL,
    requested_at DATETIME(6) NOT NULL,
    CONSTRAINT uk_prepared_fcm_redrive_target UNIQUE (target_campaign_id),
    CONSTRAINT chk_prepared_fcm_redrive CHECK (
        source_campaign_id <> target_campaign_id AND batch_no = 0 AND acknowledged = TRUE
        AND reason IN ('PROVIDER_RECOVERED', 'CONFIGURATION_FIXED', 'MANUAL_REVIEW')),
    CONSTRAINT fk_prepared_fcm_redrive_source FOREIGN KEY (source_campaign_id, batch_no)
        REFERENCES prepared_campaign_batch(campaign_id, batch_no),
    CONSTRAINT fk_prepared_fcm_redrive_target FOREIGN KEY (target_campaign_id, batch_no)
        REFERENCES prepared_campaign_batch(campaign_id, batch_no)
) ENGINE=InnoDB;
