-- Same question as sql/examples/01, against the flat core table (for the benchmark).
SELECT date_trunc('week', created_at AT TIME ZONE 'UTC')::DATE AS week_start,
       channel                                               AS channel_name,
       COUNT(*)                                              AS interactions,
       SUM(is_scam::INT)                                     AS scams,
       ROUND(100.0 * SUM(is_scam::INT) / COUNT(*), 2)        AS scam_rate_pct
FROM core.customer_interactions
GROUP BY 1, 2
ORDER BY 1, 2;
