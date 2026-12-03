-- One row per calendar day (UTC) spanned by the data. Lets every query group by week, month,
-- weekday... without repeating date arithmetic.
CREATE TABLE star_next.dim_date AS
SELECT
    to_char(d, 'YYYYMMDD')::INTEGER         AS date_key,      -- 20261203: readable smart key
    d::DATE                                 AS calendar_date,
    EXTRACT(ISOYEAR FROM d)::SMALLINT       AS iso_year,
    EXTRACT(WEEK FROM d)::SMALLINT          AS iso_week,
    date_trunc('week', d)::DATE             AS week_start,    -- Monday
    EXTRACT(YEAR FROM d)::SMALLINT          AS year,
    EXTRACT(QUARTER FROM d)::SMALLINT       AS quarter,
    EXTRACT(MONTH FROM d)::SMALLINT         AS month,
    to_char(d, 'Mon')                       AS month_name,
    EXTRACT(DAY FROM d)::SMALLINT           AS day_of_month,
    EXTRACT(ISODOW FROM d)::SMALLINT        AS day_of_week,   -- 1 = Monday
    to_char(d, 'Dy')                        AS day_name,
    EXTRACT(ISODOW FROM d) IN (6, 7)        AS is_weekend
FROM generate_series(
    (SELECT min(created_at AT TIME ZONE 'UTC')::DATE FROM core.customer_interactions),
    (SELECT max(created_at AT TIME ZONE 'UTC')::DATE FROM core.customer_interactions),
    INTERVAL '1 day'
) AS d;
ALTER TABLE star_next.dim_date ADD PRIMARY KEY (date_key);
