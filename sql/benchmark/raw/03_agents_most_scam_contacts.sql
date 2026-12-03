-- Filters on the plain timestamp (no per-row date conversion), the fairest flat version.
WITH bounds AS (
    SELECT (date_trunc('day', MAX(created_at) AT TIME ZONE 'UTC') - INTERVAL '6 days')
           AT TIME ZONE 'UTC' AS from_ts
    FROM core.customer_interactions
)
SELECT agent_id,
       COUNT(*)                                              AS interactions,
       SUM(is_scam::INT)                                     AS scam_contacts,
       ROUND(100.0 * SUM(is_scam::INT) / COUNT(*), 2)        AS scam_share_pct
FROM core.customer_interactions, bounds
WHERE created_at >= bounds.from_ts
GROUP BY agent_id
ORDER BY scam_contacts DESC, agent_id
LIMIT 10;
