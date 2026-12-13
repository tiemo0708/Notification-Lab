ALTER TABLE prepared_campaign_batch
    ADD COLUMN fcm_quarantined_at DATETIME(6),
    MODIFY COLUMN delivery_status VARCHAR(18) CHARACTER SET ascii COLLATE ascii_bin GENERATED ALWAYS AS (
        CASE
            WHEN accepted_at IS NOT NULL THEN 'ACCEPTED'
            WHEN fcm_acceptance_unknown_at IS NOT NULL THEN 'ACCEPTANCE_UNKNOWN'
            WHEN fcm_quarantined_at IS NOT NULL THEN 'QUARANTINED'
            WHEN fcm_retry_at IS NOT NULL THEN 'RETRY_WAIT'
            WHEN fcm_rejections > 0 THEN 'REJECTED'
            ELSE 'PENDING'
        END) VIRTUAL,
    ADD CONSTRAINT chk_prepared_fcm_quarantine CHECK (
        fcm_quarantined_at IS NULL OR
        (provider_kind = 'FCM' AND fcm_rejections = 3 AND fcm_retry_at IS NULL
            AND accepted_at IS NULL AND fcm_acceptance_unknown_at IS NULL));
