#!/bin/bash
# Runs once, when the Postgres volume is first created.
# Creates the three JobPulse databases, plus a separate database and role for
# Airflow's own metadata (kept apart from the project data).
set -euo pipefail

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname postgres <<-EOSQL
  CREATE DATABASE jobpulse_ods;
  CREATE DATABASE jobpulse_stg;
  CREATE DATABASE jobpulse_dwh;
  CREATE ROLE airflow LOGIN PASSWORD '${AIRFLOW_DB_PASSWORD}';
  CREATE DATABASE airflow_meta OWNER airflow;
EOSQL
