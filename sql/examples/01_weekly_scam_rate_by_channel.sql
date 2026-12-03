-- Fraud team: is the scam rate on each channel going up or down, week by week?
SELECT d.week_start,
       ch.channel_name,
       COUNT(*)                                          AS interactions,
       SUM(f.is_scam)                                    AS scams,
       ROUND(100.0 * SUM(f.is_scam) / COUNT(*), 2)       AS scam_rate_pct
FROM star.fact_customer_interaction AS f
JOIN star.dim_date    AS d  USING (date_key)
JOIN star.dim_channel AS ch USING (channel_key)
GROUP BY d.week_start, ch.channel_name
ORDER BY d.week_start, ch.channel_name;
