-- Fraud team: are contacts soon after a customer's phone number changed riskier?
-- (Account takeover: a fraudster swaps the phone on the account, then makes contact.)
-- Only possible because dim_customer keeps phone HISTORY (SCD type 2).
SELECT CASE
           WHEN c.version = 1 THEN 'no phone change seen'
           WHEN f.created_at - c.valid_from < INTERVAL '7 days' THEN 'within 7 days of a change'
           ELSE 'later than 7 days after a change'
       END                                                   AS phone_status,
       COUNT(*)                                              AS interactions,
       SUM(f.is_scam)                                        AS scams,
       ROUND(100.0 * SUM(f.is_scam) / COUNT(*), 2)           AS scam_rate_pct
FROM star.fact_customer_interaction AS f
JOIN star.dim_customer AS c USING (customer_key)
GROUP BY 1
ORDER BY scam_rate_pct DESC;
