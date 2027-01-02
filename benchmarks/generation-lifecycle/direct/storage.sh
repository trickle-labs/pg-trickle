#!/usr/bin/env bash
# Run only against a disposable experiment named by the driver.
set -eu
[[ $1 =~ ^pgtrickle-generation-20000-[0-9a-f]{12}$ ]] || exit 2
for ((sample=0;sample<600;sample++)); do
    date -u +%FT%TZ
    docker exec "$1" sh -ec '
        df -k "$PGDATA" | tail -1
        du -sk "$PGDATA" "$PGDATA/pg_wal"
        psql -XAt -U postgres -c "SELECT pg_database_size(current_database()),pg_current_wal_insert_lsn(),
          (SELECT sum(size) FROM pg_ls_waldir()), (SELECT sum(size) FROM pg_ls_tmpdir()),
          (SELECT sum(pg_table_size(leaf)) FROM ga.slots),
          (SELECT sum(pg_indexes_size(leaf)) FROM ga.slots)"' || exit 1
    sleep 2
done
