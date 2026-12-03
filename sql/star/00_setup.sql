-- Build the star schema into a fresh schema `star_next`; pipeline/star.py swaps it in as
-- `star` when every step has succeeded. Readers never see a half-built model.
DROP SCHEMA IF EXISTS star_next CASCADE;
CREATE SCHEMA star_next;

-- Deterministic surrogate keys: the same natural key always hashes to the same bigint, so keys
-- stay stable across rebuilds (dbt's generate_surrogate_key does the same with md5).
-- Snowflake: HASH(...) returns a 64-bit integer directly.
CREATE OR REPLACE FUNCTION ops.hash_key(natural_key TEXT) RETURNS BIGINT
LANGUAGE sql IMMUTABLE AS $$ SELECT ('x' || left(md5(natural_key), 15))::bit(60)::bigint $$;
