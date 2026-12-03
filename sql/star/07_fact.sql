-- fact_customer_interaction: one row per interaction (grain = record_id, current version).
-- Narrow on purpose: integer keys to the dimensions, the numbers you aggregate, the label.
CREATE TABLE star_next.fact_customer_interaction AS
SELECT
    c.record_id,                                              -- degenerate dimension
    COALESCE(dc.customer_key, -1)                             AS customer_key,
    COALESCE(ch.channel_key, -1)                              AS channel_key,
    COALESCE(ag.agent_key, -1)                                AS agent_key,
    COALESCE(rg.region_key, -1)                               AS region_key,
    to_char(c.created_at AT TIME ZONE 'UTC', 'YYYYMMDD')::INTEGER AS date_key,
    EXTRACT(HOUR FROM c.created_at AT TIME ZONE 'UTC')::SMALLINT  AS time_key,
    c.message_length,
    c.num_links,
    c.account_age_days,
    c.contains_payment_request::INT::SMALLINT                 AS contains_payment_request,
    c.reported_by_customer::INT::SMALLINT                     AS reported_by_customer,
    c.is_scam::INT::SMALLINT                                  AS is_scam,  -- SUM() = scam count
    c.created_at,
    c.updated_at
FROM core.customer_interactions AS c
LEFT JOIN star_next.dim_customer AS dc               -- SCD2: the version valid at that moment
       ON dc.customer_id = c.customer_id
      AND c.created_at >= dc.valid_from AND c.created_at < dc.valid_to
LEFT JOIN star_next.dim_channel AS ch ON ch.channel_name = c.channel
LEFT JOIN star_next.dim_agent   AS ag ON ag.agent_id     = c.agent_id
LEFT JOIN star_next.dim_region  AS rg ON rg.region_name  = c.region;

ALTER TABLE star_next.fact_customer_interaction ADD PRIMARY KEY (record_id);
-- Foreign keys document the model, and Postgres checks every row against them right here.
-- (Snowflake accepts FK declarations but does not enforce them; tests would do this job.)
ALTER TABLE star_next.fact_customer_interaction
    ADD FOREIGN KEY (customer_key) REFERENCES star_next.dim_customer (customer_key),
    ADD FOREIGN KEY (channel_key)  REFERENCES star_next.dim_channel (channel_key),
    ADD FOREIGN KEY (agent_key)    REFERENCES star_next.dim_agent (agent_key),
    ADD FOREIGN KEY (region_key)   REFERENCES star_next.dim_region (region_key),
    ADD FOREIGN KEY (date_key)     REFERENCES star_next.dim_date (date_key),
    ADD FOREIGN KEY (time_key)     REFERENCES star_next.dim_time (time_key);
