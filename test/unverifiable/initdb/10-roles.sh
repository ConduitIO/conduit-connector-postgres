#!/usr/bin/env bash
# Runs once, at initdb (docker-entrypoint-initdb.d), on the Postgres 13 server
# and on the primary: the roles and database the source/logrepl tests connect
# with (test.RepmgrConnString, test.RegularConnString), and replication
# connections for the standby and the connector.
set -euo pipefail
echo "host replication all all scram-sha-256" >> "$PGDATA/pg_hba.conf"
psql -v ON_ERROR_STOP=1 -U postgres <<'SQL'
SET password_encryption = 'scram-sha-256';
CREATE ROLE repmgr WITH SUPERUSER REPLICATION LOGIN PASSWORD 'repmgrmeroxa';
CREATE ROLE meroxauser WITH LOGIN PASSWORD 'meroxapass';
CREATE DATABASE meroxadb OWNER meroxauser;
SQL
if [ "${UNVERIFIABLE_STANDBY_SLOT:-}" = 1 ]; then
  psql -v ON_ERROR_STOP=1 -U postgres -c "SELECT pg_create_physical_replication_slot('standby1')"
fi
