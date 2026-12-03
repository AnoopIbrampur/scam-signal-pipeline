-- One Postgres container, two logical databases:
--   airflow   : Airflow's own metadata (DAG runs, task state). Not our data.
--   warehouse : our Snowflake stand-in (staging, target, star schema, pipeline_state).
-- Keeping them separate mirrors real life: Airflow's metadata DB is never your warehouse.
CREATE USER airflow WITH PASSWORD 'airflow';
CREATE DATABASE airflow OWNER airflow;
CREATE USER warehouse WITH PASSWORD 'warehouse';
CREATE DATABASE warehouse OWNER warehouse;
