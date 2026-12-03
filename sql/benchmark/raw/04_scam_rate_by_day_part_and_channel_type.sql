SELECT CASE WHEN EXTRACT(HOUR FROM created_at AT TIME ZONE 'UTC') < 6 THEN 'night'
            WHEN EXTRACT(HOUR FROM created_at AT TIME ZONE 'UTC') < 12 THEN 'morning'
            WHEN EXTRACT(HOUR FROM created_at AT TIME ZONE 'UTC') < 18 THEN 'afternoon'
            ELSE 'evening' END                               AS day_part,
       CASE WHEN channel IN ('call', 'chat') THEN 'real-time (call/chat)'
            ELSE 'async (email/sms)' END                     AS channel_type,
       COUNT(*)                                              AS interactions,
       ROUND(100.0 * SUM(is_scam::INT) / COUNT(*), 2)        AS scam_rate_pct
FROM core.customer_interactions
GROUP BY 1, 2
ORDER BY 1, 2;
