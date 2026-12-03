-- Upsert this run's staged rows into the target, keyed on record_id.
--
-- Ports to Snowflake almost unchanged. Differences (see LEARNING.md, Phase 4):
--   * Snowflake can dedupe with QUALIFY ROW_NUMBER() ... = 1 instead of the subquery.
--   * Snowflake does NOT enforce PRIMARY KEY constraints: this statement is what keeps
--     record_id unique there, which is why the dedupe step is not optional.
--   * now() -> CURRENT_TIMESTAMP(); TIMESTAMPTZ -> TIMESTAMP_TZ.
MERGE INTO core.customer_interactions AS t
USING (
    -- A record can appear twice in one batch (e.g. updated while we were paging).
    -- Keep only its newest version: MERGE may not touch the same target row twice.
    SELECT *
    FROM (
        SELECT s.*,
               ROW_NUMBER() OVER (PARTITION BY record_id ORDER BY updated_at DESC) AS rn
        FROM staging.customer_interactions AS s
    ) AS ranked
    WHERE rn = 1
) AS s
ON t.record_id = s.record_id
-- Only overwrite with something NEWER. Replaying an old batch (reprocessing) can then
-- never roll a record back to an older version.
WHEN MATCHED AND s.updated_at > t.updated_at THEN UPDATE SET
    customer_id              = s.customer_id,
    customer_phone           = s.customer_phone,
    channel                  = s.channel,
    agent_id                 = s.agent_id,
    region                   = s.region,
    message_length           = s.message_length,
    num_links                = s.num_links,
    contains_payment_request = s.contains_payment_request,
    account_age_days         = s.account_age_days,
    reported_by_customer     = s.reported_by_customer,
    is_scam                  = s.is_scam,
    created_at               = s.created_at,
    updated_at               = s.updated_at,
    _last_loaded_at          = now(),
    _last_run_id             = s._run_id
WHEN NOT MATCHED THEN INSERT (
    record_id, customer_id, customer_phone, channel, agent_id, region, message_length,
    num_links, contains_payment_request, account_age_days, reported_by_customer, is_scam,
    created_at, updated_at, _first_loaded_at, _last_loaded_at, _last_run_id
) VALUES (
    s.record_id, s.customer_id, s.customer_phone, s.channel, s.agent_id, s.region,
    s.message_length, s.num_links, s.contains_payment_request, s.account_age_days,
    s.reported_by_customer, s.is_scam, s.created_at, s.updated_at, now(), now(), s._run_id
);
