-- Agents seen in the data, with when they were first and last active.
CREATE TABLE star_next.dim_agent AS
SELECT ops.hash_key('agent|' || agent_id) AS agent_key,
       agent_id,
       min(created_at)                     AS first_seen_at,
       max(created_at)                     AS last_seen_at
FROM core.customer_interactions
GROUP BY agent_id
UNION ALL
SELECT -1, 'unknown', NULL, NULL;
ALTER TABLE star_next.dim_agent ADD PRIMARY KEY (agent_key);
