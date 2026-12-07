#!/usr/bin/env bash
# The standby's entrypoint: a base backup of the primary on first start, then
# a hot standby that can decode (Postgres 16+: logical decoding on a standby
# needs wal_level=logical and hot_standby_feedback).
set -euo pipefail
export PGDATA=/tmp/pgdata
if [ ! -s "$PGDATA/PG_VERSION" ]; then
  until pg_basebackup -D "$PGDATA" -R -S standby1 -X stream \
      -d "host=primary user=postgres password=postgres dbname=postgres"; do
    rm -rf "$PGDATA"
    sleep 1
  done
fi
chmod 700 "$PGDATA"
exec postgres -D "$PGDATA" -c listen_addresses='*' \
  -c wal_level=logical -c max_replication_slots=20 -c max_wal_senders=20 \
  -c hot_standby=on -c hot_standby_feedback=on
