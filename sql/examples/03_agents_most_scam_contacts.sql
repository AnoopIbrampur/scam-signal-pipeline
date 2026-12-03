-- Support ops: which agents handled the most scam contacts in the last 7 days?
-- (Candidates for extra fraud training, or for checking whether scammers target them.)
WITH last_week AS (
    SELECT date_key FROM star.dim_date
    WHERE calendar_date > (SELECT MAX(calendar_date) FROM star.dim_date) - 7
)
SELECT a.agent_id,
       COUNT(*)                                              AS interactions,
       SUM(f.is_scam)                                        AS scam_contacts,
       ROUND(100.0 * SUM(f.is_scam) / COUNT(*), 2)           AS scam_share_pct
FROM star.fact_customer_interaction AS f
JOIN last_week                      USING (date_key)
JOIN star.dim_agent AS a            USING (agent_key)
GROUP BY a.agent_id
ORDER BY scam_contacts DESC, a.agent_id
LIMIT 10;
