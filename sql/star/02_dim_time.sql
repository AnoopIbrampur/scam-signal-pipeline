-- Hour of day (UTC). 24 rows. Scams cluster at certain hours, so this is a real slicing axis.
CREATE TABLE star_next.dim_time AS
SELECT
    h::SMALLINT AS time_key,
    h::SMALLINT AS hour_of_day,
    CASE WHEN h < 6 THEN 'night' WHEN h < 12 THEN 'morning'
         WHEN h < 18 THEN 'afternoon' ELSE 'evening' END AS day_part
FROM generate_series(0, 23) AS h;
ALTER TABLE star_next.dim_time ADD PRIMARY KEY (time_key);
