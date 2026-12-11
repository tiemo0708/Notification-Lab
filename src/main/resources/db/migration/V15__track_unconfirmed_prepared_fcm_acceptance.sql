ALTER TABLE prepared_campaign_batch
    ADD COLUMN fcm_acceptance_unknown_at DATETIME(6),
    ADD COLUMN delivery_status VARCHAR(18) CHARACTER SET ascii COLLATE ascii_bin GENERATED ALWAYS AS (
        CASE
            WHEN accepted_at IS NOT NULL THEN 'ACCEPTED'
            WHEN fcm_acceptance_unknown_at IS NOT NULL THEN 'ACCEPTANCE_UNKNOWN'
            ELSE 'PENDING'
        END) VIRTUAL,
    ADD CONSTRAINT chk_prepared_campaign_batch_fcm_unknown CHECK (
        fcm_acceptance_unknown_at IS NULL OR provider_kind = 'FCM');
