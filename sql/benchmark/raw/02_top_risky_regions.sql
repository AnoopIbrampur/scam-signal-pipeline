-- Filters on the plain timestamp (no per-row date conversion), the fairest flat version.
WITH bounds AS (
    SELECT (date_trunc('day', MAX(created_at) AT TIME ZONE 'UTC') - INTERVAL '6 days')
           AT TIME ZONE 'UTC' AS from_ts
    FROM core.customer_interactions
)
SELECT initcap(region)                                       AS region,
       COUNT(*)                                              AS interactions,
       SUM(is_scam::INT)                                     AS scams,
       ROUND(100.0 * SUM(is_scam::INT) / COUNT(*), 2)        AS scam_rate_pct,
       ROUND(100.0 * AVG(contains_payment_request::INT), 1)  AS payment_request_pct
FROM core.customer_interactions, bounds
WHERE created_at >= bounds.from_ts
GROUP BY 1
HAVING COUNT(*) >= 1000
ORDER BY scam_rate_pct DESC, region;
