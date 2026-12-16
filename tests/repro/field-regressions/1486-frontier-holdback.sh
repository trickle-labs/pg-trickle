#!/usr/bin/env bash
# #1486 (holdback part): an unrelated long-running session held the frontier of every stream
# table back. A REPEATABLE READ reader with a 120 s snapshot on an unrelated table delayed
# arrival from ~10 s to 127-143 s in the field (0.108.3); fixed by #1504 and #1540, which only
# count sessions holding a write lock on a source of the consumer, and not the own backend.
#
# Scenarios (src -> s, 1:1, 5 s schedule; `other` is unrelated to s):
#   none    no other session
#   reader  REPEATABLE READ transaction that read `other` (verified active + xmin, no xid)
#   writer  transaction with uncommitted INSERT into `other` (verified active + xid + RowExclusiveLock)
#   relevant_writer_commit / relevant_writer_rollback
#           controls proving an actual uncommitted writer on `src` STILL holds the frontier back
#           across multiple ticks until commit/rollback, then converges cleanly with exact EXCEPT ALL.
#
#   IMAGE=... ./1486-frontier-holdback.sh      (~5-6 min)
cd "$(dirname "$0")"
source ./common.sh

hold="${HOLD:-90}"
limit="${ARRIVAL_LIMIT_SECS:-30}"
control_hold="${CONTROL_HOLD_SECS:-14}"
n="${N:-100000}"
WORKLOAD_PARAMS="{\"n\":$n,\"hold_secs\":$hold,\"arrival_limit_secs\":$limit,\"control_hold_secs\":$control_hold}"

start_pg -c pg_trickle.cdc_trigger_mode=row -c pg_trickle.parallel_refresh_mode=on
# shellcheck disable=SC2119  # no psql variables needed here
qf -v n="$n" <<'SQL'
CREATE SCHEMA repro;
CREATE TABLE repro.src (id int PRIMARY KEY, v int NOT NULL);
CREATE TABLE repro.other (id int);
INSERT INTO repro.src SELECT g, 1 FROM generate_series(1, :n) g;
INSERT INTO repro.other VALUES (0);
ANALYZE repro.src;
SELECT pgtrickle.create_stream_table(name => 'repro.s', query => $$SELECT id, v FROM repro.src$$,
  schedule => '5s', refresh_mode => 'DIFFERENTIAL');
SQL

s_id=$(q "SELECT pgt_id FROM pgtrickle.pgt_stream_tables WHERE pgt_schema = 'repro' AND pgt_name = 's'")
init_refresh_id=$(q "SELECT COALESCE(max(refresh_id), 0) FROM pgtrickle.pgt_refresh_history")

# Wait for initial population and at least one scheduler cycle.
wait_for_sql \
  "SELECT is_populated AND (SELECT count(*) FROM repro.s) = $n FROM pgtrickle.pgt_stream_tables WHERE pgt_id = $s_id" \
  60 1 "initial repro.s population" || result ERROR "repro.s failed initial population"

next=$(( n + 1 ))
out=""
fail=0
inconclusive=0

BG_SQL_PID=""
start_bg_sql() {
  local err_file="$1"
  shift
  docker exec -i "$CONTAINER" psql -U postgres -XAtq -v ON_ERROR_STOP=1 \
    "$@" > /dev/null 2> "$err_file" &
  BG_SQL_PID=$!
  register_bg_pid "$BG_SQL_PID"
}

for c in none reader writer; do
  bg=""
  app="pgt_field_holdback_${c}_$$"
  bg_err="$CASE_TMPDIR/bg_${c}.err"
  : > "$bg_err"

  case "$c" in
    reader)
      start_bg_sql "$bg_err" \
        -c "SET application_name = '$app'" \
        -c "BEGIN ISOLATION LEVEL REPEATABLE READ" \
        -c "SELECT count(*) FROM repro.other" \
        -c "SELECT pg_sleep($hold)" \
        -c "COMMIT"
      bg="$BG_SQL_PID"
      if ! wait_for_sql \
        "SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE application_name = '$app' AND state = 'active' AND backend_xmin IS NOT NULL AND backend_xid IS NULL)" \
        30 1 "reader snapshot established"; then
        result INCONCLUSIVE "reader session failed to establish REPEATABLE READ snapshot within 30s"
      fi
      ;;
    writer)
      start_bg_sql "$bg_err" \
        -c "SET application_name = '$app'" \
        -c "BEGIN" \
        -c "INSERT INTO repro.other VALUES (1)" \
        -c "SELECT pg_sleep($hold)" \
        -c "COMMIT"
      bg="$BG_SQL_PID"
      if ! wait_for_sql \
        "SELECT EXISTS (
           SELECT 1 FROM pg_stat_activity a
           JOIN pg_locks l ON l.pid = a.pid
           WHERE a.application_name = '$app'
             AND a.state = 'active'
             AND a.backend_xid IS NOT NULL
             AND l.relation = 'repro.other'::regclass
             AND l.mode = 'RowExclusiveLock'
             AND l.granted
         )" \
        30 1 "unrelated writer lock established"; then
        result INCONCLUSIVE "unrelated writer failed to acquire RowExclusiveLock and XID within 30s"
      fi
      ;;
  esac

  q "INSERT INTO repro.src SELECT g, 2 FROM generate_series($next, $((next + 999))) g"
  t0=$(date +%s)
  next=$(( next + 1000 ))
  want=$(( next - 1 ))
  waited=""
  still_active="yes"

  while (( $(date +%s) - t0 < hold + 60 )); do
    if [[ "$(q "SELECT count(*) FROM repro.s")" == "$want" ]]; then
      waited=$(( $(date +%s) - t0 ))
      if [[ "$c" != "none" ]]; then
        still_active=$(q "SELECT CASE WHEN EXISTS (SELECT 1 FROM pg_stat_activity WHERE application_name = '$app' AND state = 'active') THEN 'yes' ELSE 'no' END")
      fi
      break
    fi
    sleep_interruptible 1
  done

  if [[ -n "$bg" ]]; then
    if ! wait "$bg"; then
      result ERROR "$c background session failed: $(tr '\n' ' ' < "$bg_err")"
    fi
    if [[ -s "$bg_err" ]]; then
      result ERROR "$c background session reported error: $(tr '\n' ' ' < "$bg_err")"
    fi
  fi

  if [[ -z "$waited" || "$waited" -gt "$limit" ]]; then
    fail=1
  fi
  if [[ "$still_active" != "yes" ]]; then
    inconclusive=1
  fi
  record_metric "arrival_${c}_s" "${waited:-9999}"
  record_metric "active_at_arrival_${c}" "$still_active"
  out="$out $c=${waited:-timeout}s(active=$still_active)"
  sleep_interruptible 2
done

# Relevant-source writer controls: prove frontier holdback STILL protects uncommitted writes on repro.src.
# 1) Relevant writer commits after holding past multiple scheduler ticks.
rel_commit_id="$next"
next=$(( next + 1 ))
later_commit_id="$next"
next=$(( next + 1 ))
app_rc="pgt_field_rel_commit_$$"
rc_err="$CASE_TMPDIR/bg_rel_commit.err"
: > "$rc_err"
start_bg_sql "$rc_err" \
  -c "SET application_name = '$app_rc'" \
  -c "BEGIN" \
  -c "INSERT INTO repro.src VALUES ($rel_commit_id, 77)" \
  -c "SELECT pg_sleep($control_hold)" \
  -c "COMMIT"
bg_rc="$BG_SQL_PID"

if ! wait_for_sql \
  "SELECT EXISTS (
     SELECT 1 FROM pg_stat_activity a
     JOIN pg_locks l ON l.pid = a.pid
     WHERE a.application_name = '$app_rc'
       AND a.state = 'active'
       AND a.backend_xid IS NOT NULL
       AND l.relation = 'repro.src'::regclass
       AND l.mode = 'RowExclusiveLock'
       AND l.granted
   )" \
  30 1 "relevant writer lock established"; then
  result INCONCLUSIVE "relevant writer control failed to acquire lock on repro.src"
fi

# Commit a second row AFTER the open relevant writer stamped its uncommitted CDC entry.
q "INSERT INTO repro.src VALUES ($later_commit_id, 88)"
sleep_interruptible 11
still_holding=$(q "SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE application_name = '$app_rc' AND state = 'active')")
held_back_leak=$(q "SELECT count(*) FROM repro.s WHERE id IN ($rel_commit_id, $later_commit_id)")
if ! wait "$bg_rc"; then
  result ERROR "relevant commit control failed: $(tr '\n' ' ' < "$rc_err")"
fi
if [[ "$still_holding" != "t" ]]; then
  inconclusive=1
fi
if [[ "$held_back_leak" != "0" ]]; then
  fail=1
fi
wait_for_sql \
  "SELECT (SELECT count(*) FROM repro.s WHERE id IN ($rel_commit_id, $later_commit_id)) = 2" \
  "$limit" 1 "convergence after relevant writer commit" || fail=1
record_metric "relevant_commit_held_leak" "$held_back_leak"

# 2) Relevant writer rolls back after holding past multiple scheduler ticks.
rel_rb_id="$next"
next=$(( next + 1 ))
later_rb_id="$next"
next=$(( next + 1 ))
app_rb="pgt_field_rel_rollback_$$"
rb_err="$CASE_TMPDIR/bg_rel_rollback.err"
: > "$rb_err"
start_bg_sql "$rb_err" \
  -c "SET application_name = '$app_rb'" \
  -c "BEGIN" \
  -c "INSERT INTO repro.src VALUES ($rel_rb_id, 99)" \
  -c "SELECT pg_sleep($control_hold)" \
  -c "ROLLBACK"
bg_rb="$BG_SQL_PID"

if ! wait_for_sql \
  "SELECT EXISTS (
     SELECT 1 FROM pg_stat_activity a
     JOIN pg_locks l ON l.pid = a.pid
     WHERE a.application_name = '$app_rb'
       AND a.state = 'active'
       AND a.backend_xid IS NOT NULL
       AND l.relation = 'repro.src'::regclass
       AND l.mode = 'RowExclusiveLock'
       AND l.granted
   )" \
  30 1 "relevant rollback writer lock established"; then
  result INCONCLUSIVE "relevant rollback control failed to acquire lock on repro.src"
fi

q "INSERT INTO repro.src VALUES ($later_rb_id, 66)"
sleep_interruptible 11
rb_still_holding=$(q "SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE application_name = '$app_rb' AND state = 'active')")
rb_held_leak=$(q "SELECT count(*) FROM repro.s WHERE id IN ($rel_rb_id, $later_rb_id)")
if ! wait "$bg_rb"; then
  result ERROR "relevant rollback control failed: $(tr '\n' ' ' < "$rb_err")"
fi
if [[ "$rb_still_holding" != "t" ]]; then
  inconclusive=1
fi
if [[ "$rb_held_leak" != "0" ]]; then
  fail=1
fi
wait_for_sql \
  "SELECT EXISTS (SELECT 1 FROM repro.s WHERE id = $later_rb_id)" \
  "$limit" 1 "convergence after relevant writer rollback" || fail=1
rb_phantom=$(q "SELECT count(*) FROM repro.s WHERE id = $rel_rb_id")
if [[ "$rb_phantom" != "0" ]]; then
  fail=1
fi
record_metric "relevant_rollback_held_leak" "$rb_held_leak"
record_metric "relevant_rollback_phantom" "$rb_phantom"

d_s=$(bidir_except_all "SELECT id, v FROM repro.s" "SELECT id, v FROM repro.src")
IFS='|' read -r diff_count full_count failed_count <<< "$(q "
  SELECT
    count(*) FILTER (WHERE action = 'DIFFERENTIAL' AND status = 'COMPLETED'),
    count(*) FILTER (WHERE action IN ('FULL', 'REINITIALIZE') OR was_full_fallback OR COALESCE(merge_strategy_used, '') = 'FULL'),
    count(*) FILTER (WHERE status = 'FAILED')
  FROM pgtrickle.pgt_refresh_history
  WHERE pgt_id = $s_id AND refresh_id > $init_refresh_id")" || result ERROR "failed to query refresh history"

# shellcheck disable=SC2329 # Called indirectly by common.sh during error collection.
case_diagnostics() {
  local out_dir="$1"
  {
    echo "d_s=$d_s"
    echo "diff_count=$diff_count"
    echo "full_count=$full_count"
    echo "failed_count=$failed_count"
    echo "held_back_leak_commit=$held_back_leak"
    echo "held_back_leak_rollback=$rb_held_leak"
    echo "rb_phantom=$rb_phantom"
  } > "$out_dir/correctness.txt"
}

record_metric "d_s" "$d_s"
record_metric "diff_refreshes" "$diff_count"
record_metric "post_init_full_refreshes" "$full_count"

msg="arrival in s with ${hold}s unrelated sessions:$out; controls commit_leak=$held_back_leak rb_leak=$rb_held_leak rb_phantom=$rb_phantom; diff=$d_s full=$full_count (limit ${limit}s, schedule 5s)"

if [[ "$d_s" != 0 || "$full_count" != 0 || "$failed_count" != 0 ]]; then
  fail=1
fi
if [[ "$fail" != 0 ]]; then
  result FAIL "$msg"
fi
if [[ "$inconclusive" != 0 || "$diff_count" -lt 3 ]]; then
  result INCONCLUSIVE "$msg"
fi
result PASS "$msg"
