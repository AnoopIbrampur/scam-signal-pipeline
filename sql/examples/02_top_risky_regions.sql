-- Risk team: which regions had the highest scam rate over the last 7 days of data?
-- (Regions with fewer than 1,000 contacts are left out: tiny samples give noisy rates.)
WITH last_week AS (
    SELECT date_key FROM star.dim_date
    WHERE calendar_date > (SELECT MAX(calendar_date) FROM star.dim_date) - 7
)
SELECT r.display_name                                        AS region,
       COUNT(*)                                              AS interactions,
       SUM(f.is_scam)                                        AS scams,
       ROUND(100.0 * SUM(f.is_scam) / COUNT(*), 2)           AS scam_rate_pct,
       ROUND(100.0 * AVG(f.contains_payment_request), 1)     AS payment_request_pct
FROM star.fact_customer_interaction AS f
JOIN last_week                      USING (date_key)
JOIN star.dim_region AS r           USING (region_key)
GROUP BY r.display_name
HAVING COUNT(*) >= 1000
ORDER BY scam_rate_pct DESC, region;
