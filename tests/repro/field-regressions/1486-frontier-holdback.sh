#!/usr/bin/env bash
# #1486 (holdback part): an unrelated long-running session held the frontier of every stream
# table back. A REPEATABLE READ reader with a 120 s snapshot on an unrelated table delayed
# arrival from ~10 s to 127-143 s in the field (0.108.3); fixed by #1504 and #1540, which only
# count sessions holding a write lock on a source of the consumer, and not the own backend.
# src -> s (1:1, 5 s schedule); `other` is unrelated to s. Three cases, 1 000 rows each:
#   none    no other session
#   reader  REPEATABLE READ transaction that read `other`, open for HOLD seconds
#   writer  transaction with an uncommitted INSERT into `other`, open for HOLD seconds
# Each case must arrive in s within 30 s.
#   IMAGE=... ./1486-frontier-holdback.sh      (~5 min)
cd "$(dirname "$0")" && source ./common.sh
hold="${HOLD:-90}"; limit=30
start_pg -c pg_trickle.cdc_trigger_mode=row -c pg_trickle.parallel_refresh_mode=on
# shellcheck disable=SC2119  # no psql variables needed here
qf <<'SQL'
CREATE SCHEMA repro;
CREATE TABLE repro.src (id int PRIMARY KEY, v int NOT NULL);
CREATE TABLE repro.other (id int);
INSERT INTO repro.src SELECT g, 1 FROM generate_series(1, 100000) g;
INSERT INTO repro.other VALUES (0);
ANALYZE repro.src;
SELECT pgtrickle.create_stream_table(name => 'repro.s', query => $$SELECT id, v FROM repro.src$$,
  schedule => '5s', refresh_mode => 'DIFFERENTIAL');
SQL
sleep 15
next=100001; out=""; fail=0
for c in none reader writer; do
  bg=""
  case "$c" in
    reader) docker exec -i "$CONTAINER" psql -U postgres -XAtq -c "BEGIN ISOLATION LEVEL REPEATABLE READ" \
              -c "SELECT count(*) FROM repro.other" -c "SELECT pg_sleep($hold)" -c "COMMIT" > /dev/null & bg=$! ;;
    writer) docker exec -i "$CONTAINER" psql -U postgres -XAtq -c "BEGIN" \
              -c "INSERT INTO repro.other VALUES (1)" -c "SELECT pg_sleep($hold)" -c "COMMIT" > /dev/null & bg=$! ;;
  esac
  sleep 3
  q "INSERT INTO repro.src SELECT g, 2 FROM generate_series($next, $((next + 999))) g"
  t0=$(date +%s); next=$((next + 1000)); want=$((next - 1)); waited=""
  while (( $(date +%s) - t0 < hold + 60 )); do
    [[ "$(q "SELECT count(*) FROM repro.s")" == "$want" ]] && { waited=$(( $(date +%s) - t0 )); break; }
    sleep 1
  done
  [[ -n "$waited" && "$waited" -le "$limit" ]] || fail=1
  out="$out $c=${waited:-timeout}s"
  [[ -z "$bg" ]] || wait "$bg" || true
  sleep 5
done
msg="arrival in s with a ${hold}s session beside it:$out (limit ${limit}s, schedule 5s)"
[[ "$fail" == 0 ]] && result PASS "$msg"
result FAIL "$msg"
