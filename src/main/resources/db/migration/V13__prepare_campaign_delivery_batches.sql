ALTER TABLE campaign
    ADD COLUMN delivery_mode VARCHAR(16) CHARACTER SET ascii COLLATE ascii_bin NOT NULL DEFAULT 'STANDARD',
    ADD CONSTRAINT chk_campaign_delivery_mode CHECK (delivery_mode IN ('STANDARD', 'PREPARED')),
    DROP CHECK chk_campaign_prepared,
    ADD CONSTRAINT chk_campaign_prepared CHECK (
        prepared_at IS NULL OR
        (delivery_mode = 'STANDARD' AND status = 'PREPARATION_REQUESTED' AND prepared_at >= start_requested_at) OR
        (delivery_mode = 'PREPARED' AND prepared_at >= created_at));

CREATE TABLE prepared_campaign_batch (
    campaign_id CHAR(36) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    batch_no INT NOT NULL,
    payload BLOB NOT NULL,
    request_hash BINARY(32) NOT NULL,
    published_at DATETIME(6),
    publish_failures INT NOT NULL DEFAULT 0,
    accepted_at DATETIME(6),
    receipt BLOB,
    replayed BOOLEAN,
    PRIMARY KEY (campaign_id, batch_no),
    INDEX idx_prepared_campaign_unpublished (published_at, campaign_id, batch_no),
    CONSTRAINT fk_prepared_campaign_batch_campaign FOREIGN KEY (campaign_id) REFERENCES campaign(campaign_id) ON DELETE CASCADE,
    CONSTRAINT chk_prepared_campaign_batch_no CHECK (batch_no BETWEEN 0 AND 999),
    CONSTRAINT chk_prepared_campaign_batch_receipt CHECK (
        (accepted_at IS NULL AND receipt IS NULL AND replayed IS NULL) OR
        (accepted_at IS NOT NULL AND receipt IS NOT NULL AND replayed IS NOT NULL))
) ENGINE=InnoDB;
