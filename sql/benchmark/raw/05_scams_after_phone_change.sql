-- Without phone history in a dimension, every query has to rebuild it from scratch.
WITH ordered AS (
    SELECT record_id, customer_id, customer_phone, created_at, is_scam,
           CASE WHEN customer_phone IS DISTINCT FROM lag(customer_phone) OVER w
                THEN 1 ELSE 0 END AS starts_new_version
    FROM core.customer_interactions
    WINDOW w AS (PARTITION BY customer_id ORDER BY created_at, record_id)
),
islands AS (
    SELECT *, SUM(starts_new_version) OVER (
                  PARTITION BY customer_id ORDER BY created_at, record_id
                  ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS version
    FROM ordered
),
versioned AS (
    SELECT *, MIN(created_at) OVER (PARTITION BY customer_id, version) AS version_start
    FROM islands
)
SELECT CASE
           WHEN version = 1 THEN 'no phone change seen'
           WHEN created_at - version_start < INTERVAL '7 days' THEN 'within 7 days of a change'
           ELSE 'later than 7 days after a change'
       END                                                   AS phone_status,
       COUNT(*)                                              AS interactions,
       SUM(is_scam::INT)                                     AS scams,
       ROUND(100.0 * SUM(is_scam::INT) / COUNT(*), 2)        AS scam_rate_pct
FROM versioned
GROUP BY 1
ORDER BY scam_rate_pct DESC;
