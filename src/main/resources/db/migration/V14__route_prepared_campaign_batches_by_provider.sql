ALTER TABLE prepared_campaign_batch
    ADD COLUMN provider_kind VARCHAR(4) CHARACTER SET ascii COLLATE ascii_bin NOT NULL DEFAULT 'HTTP',
    ADD CONSTRAINT chk_prepared_campaign_batch_provider CHECK (
        provider_kind = 'HTTP' OR (provider_kind = 'FCM' AND batch_no = 0)),
    DROP INDEX idx_prepared_campaign_unpublished,
    ADD INDEX idx_prepared_campaign_unpublished (provider_kind, published_at, campaign_id, batch_no);
