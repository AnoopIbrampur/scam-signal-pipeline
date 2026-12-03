-- Fraud team: when do scams happen, and do text channels behave differently from real-time ones?
SELECT t.day_part,
       CASE WHEN ch.is_real_time THEN 'real-time (call/chat)'
            ELSE 'async (email/sms)' END                     AS channel_type,
       COUNT(*)                                              AS interactions,
       ROUND(100.0 * SUM(f.is_scam) / COUNT(*), 2)           AS scam_rate_pct
FROM star.fact_customer_interaction AS f
JOIN star.dim_time    AS t  USING (time_key)
JOIN star.dim_channel AS ch USING (channel_key)
GROUP BY t.day_part, 2
ORDER BY t.day_part, 2;
