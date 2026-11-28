#!/bin/bash
# Read replica = a physical copy of the primary that keeps applying the primary's WAL stream.
#
# First start (empty data dir):
#   pg_basebackup copies the whole primary data directory over the replication protocol.
#     -R  writes primary_conninfo + standby.signal, so the server starts as a hot standby
#     -X stream  also streams the WAL produced while the copy runs (the copy is consistent)
#     -C -S replica1  creates a replication slot: the primary keeps WAL until this replica has it
# Every start: run postgres with the same settings as the primary ("$@" from docker-compose).
set -euo pipefail

if [ ! -s "$PGDATA/PG_VERSION" ]; then
  mkdir -p "$PGDATA"
  chmod 700 "$PGDATA"
  # retry: during its first boot the primary restarts once (init scripts), so the first try can fail
  until PGPASSWORD="$REPL_PASSWORD" pg_basebackup -h pg-primary -U replicator -D "$PGDATA" \
          -R -X stream -C -S replica1 --checkpoint=fast; do
    echo "primary not ready for base backup, retrying in 2 s"
    rm -rf "${PGDATA:?}"/*
    # a failed try may have created the slot already; drop it so -C works next time
    PGPASSWORD=blog psql -h pg-primary -U blog -d blog -tAc \
      "SELECT pg_drop_replication_slot('replica1') FROM pg_replication_slots WHERE slot_name='replica1'" >/dev/null 2>&1 || true
    sleep 2
  done
fi

exec "$@"
