-- dim_customer as a slowly changing dimension, TYPE 2 on customer_phone.
--
-- When a customer's phone number changes we keep BOTH versions, each with the period it was
-- valid for. A fact joins to the version valid when the interaction happened, so "which phone
-- did this customer have when the scam was reported?" has an answer. (A phone change shortly
-- before a scam is a classic account-takeover signal.)
--
-- The source only reveals phone numbers on interactions, so versions are derived from the
-- interaction history with "gaps and islands": each run of consecutive interactions with the
-- same phone is one version. A change back to an old number correctly becomes a new version.
-- valid_from is when we FIRST SAW the new number, not when it really changed.
--
-- account_created_date is TYPE 1 (just overwritten): there is only one true value.
CREATE TABLE star_next.dim_customer AS
WITH ordered AS (
    SELECT record_id, customer_id, customer_phone, created_at, account_age_days,
           CASE WHEN customer_phone IS DISTINCT FROM
                     lag(customer_phone) OVER w THEN 1 ELSE 0 END AS starts_new_version
    FROM core.customer_interactions
    WINDOW w AS (PARTITION BY customer_id ORDER BY created_at, record_id)
),
islands AS (
    SELECT *, SUM(starts_new_version) OVER (
                  PARTITION BY customer_id ORDER BY created_at, record_id
                  ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS version
    FROM ordered
),
versions AS (
    SELECT customer_id, version,
           min(customer_phone)  AS customer_phone,       -- one phone per island
           min(created_at)      AS first_seen_at,
           min((created_at - make_interval(days => account_age_days))::DATE) AS account_created
    FROM islands
    GROUP BY customer_id, version
)
SELECT
    ops.hash_key('customer|' || customer_id || '|' || version) AS customer_key,
    customer_id,
    version::SMALLINT                                         AS version,
    customer_phone,
    min(account_created) OVER (PARTITION BY customer_id)      AS account_created_date,
    CASE WHEN version = 1 THEN '-infinity'::TIMESTAMPTZ
         ELSE first_seen_at END                               AS valid_from,
    COALESCE(lead(first_seen_at) OVER (PARTITION BY customer_id ORDER BY version),
             'infinity'::TIMESTAMPTZ)                         AS valid_to,
    lead(first_seen_at) OVER (PARTITION BY customer_id ORDER BY version) IS NULL AS is_current
FROM versions
UNION ALL
SELECT -1, 'unknown', 0, NULL, NULL, '-infinity', 'infinity', TRUE;
ALTER TABLE star_next.dim_customer ADD PRIMARY KEY (customer_key);
CREATE INDEX ON star_next.dim_customer (customer_id, valid_from);
