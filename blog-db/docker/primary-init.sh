#!/bin/bash
# Runs once, when the primary's data directory is created (docker-entrypoint-initdb.d).
# 1) a login role that may only stream WAL (least privilege: it cannot read tables)
# 2) pg_hba.conf rule: replication connections from the Docker network need a password (SCRAM)
# 3) pg_stat_statements for per-query statistics
set -euo pipefail

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" <<'SQL'
CREATE ROLE replicator WITH REPLICATION LOGIN PASSWORD 'replpass';
CREATE EXTENSION IF NOT EXISTS pg_stat_statements;
SQL

echo "host replication replicator all scram-sha-256" >> "$PGDATA/pg_hba.conf"
