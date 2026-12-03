-- Regions seen in the data (new ones appear automatically on the next rebuild).
CREATE TABLE star_next.dim_region AS
SELECT ops.hash_key('region|' || region) AS region_key,
       region                             AS region_name,
       initcap(region)                    AS display_name
FROM (SELECT DISTINCT region FROM core.customer_interactions) AS r
UNION ALL
SELECT -1, 'unknown', 'Unknown';
ALTER TABLE star_next.dim_region ADD PRIMARY KEY (region_key);
