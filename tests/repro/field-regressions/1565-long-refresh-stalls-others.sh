#!/usr/bin/env bash
# #1565: one long differential refresh stalls unrelated stream tables, although
# parallel_refresh_mode = on. In the field a 72 s refresh of one stream table stopped all 18
# others, including ones with entirely different sources.
# a (N rows) -> sa (1:1, 10 s) -> ga (SUM over sa, 10 s); independent t -> st (1:1, 5 s) gets
# 10 rows every 5 s. One DELETE of 90 % of a makes the next refresh of sa long (~80-100 s with
# the default N). st must keep refreshing meanwhile: longest gap between refreshes <= 30 s and
# observed data arrival lag <= 30 s.
# Fixed by #1572: main at 3732349 fails (0 refreshes of st, gap ~114 s), 0241d8e passes.
#   IMAGE=... [ADAPTIVE_WORKERS=off|on] ./1565-long-refresh-stalls-others.sh [N]  (~5 min)
#   PG_EXTRA="-c pg_trickle.load_shed_threshold=0" ... to pass extra -c settings
cd "$(dirname "$0")"
source ./common.sh

n="${1:-4000000}"
adaptive="${ADAPTIVE_WORKERS:-off}"
if [[ "$adaptive" != "off" && "$adaptive" != "on" ]]; then
  echo "Unsupported ADAPTIVE_WORKERS='$adaptive' (expected off or on)" >&2
  exit 3
fi
max_gap="${MAX_GAP_SECS:-30}"
min_long_s="${MIN_LONG_REFRESH_S:-60}"
converge_timeout="${CONVERGE_TIMEOUT_SECS:-900}"
CASE_ID="${CASE_ID:-${CASE}-adaptive-${adaptive}}"
WORKLOAD_PARAMS="{\"n\":$n,\"adaptive_workers\":\"$adaptive\",\"max_gap_secs\":$max_gap,\"min_long_refresh_s\":$min_long_s}"

# shellcheck disable=SC2086  # PG_EXTRA is a list of postgres arguments
start_pg -c pg_trickle.cdc_trigger_mode=row -c pg_trickle.parallel_refresh_mode=on \
  -c pg_trickle.adaptive_workers="$adaptive" \
  -c pg_trickle.planner_aggressive=off -c pg_trickle.refresh_strategy=differential \
  -c pg_trickle.max_buffer_rows=10000000 -c shared_buffers=1GB -c max_wal_size=8GB ${PG_EXTRA:-}

actual_adaptive=$(q "SHOW pg_trickle.adaptive_workers")
if [[ "$actual_adaptive" != "$adaptive" ]]; then
  result ERROR "requested adaptive_workers=$adaptive, server reported '$actual_adaptive'"
fi

qf -v n="$n" <<'SQL'
CREATE SCHEMA r;
CREATE TABLE r.a (id int PRIMARY KEY, k int NOT NULL, v numeric NOT NULL, pad text);
INSERT INTO r.a SELECT g, g % 1000, 1, repeat('x', 100) FROM generate_series(1, :n) g;
CREATE TABLE r.t (id serial PRIMARY KEY, batch_id int NOT NULL, v int NOT NULL, committed_at timestamptz NOT NULL DEFAULT clock_timestamp());
ANALYZE r.a;
SELECT pgtrickle.create_stream_table(name => 'r.sa', query => $$SELECT id, k, v, pad FROM r.a$$,
  schedule => '10s', refresh_mode => 'DIFFERENTIAL');
SELECT pgtrickle.create_stream_table(name => 'r.ga', query => $$SELECT k, sum(v) AS s, count(*) AS n
  FROM (SELECT k, v FROM r.sa) x GROUP BY k$$, schedule => '10s', refresh_mode => 'DIFFERENTIAL');
SELECT pgtrickle.create_stream_table(name => 'r.st', query => $$SELECT id, batch_id, v, committed_at FROM r.t$$,
  schedule => '5s', refresh_mode => 'DIFFERENTIAL');
SQL

sa_id=$(q "SELECT pgt_id FROM pgtrickle.pgt_stream_tables WHERE pgt_schema = 'r' AND pgt_name = 'sa'")
ga_id=$(q "SELECT pgt_id FROM pgtrickle.pgt_stream_tables WHERE pgt_schema = 'r' AND pgt_name = 'ga'")
st_id=$(q "SELECT pgt_id FROM pgtrickle.pgt_stream_tables WHERE pgt_schema = 'r' AND pgt_name = 'st'")
init_refresh_id=$(q "SELECT COALESCE(max(refresh_id), 0) FROM pgtrickle.pgt_refresh_history")

# Wait for initial scheduled ticks to stabilize; when adaptive_workers=on, wait for
# the idle target to shrink to adaptive_workers_min (1) so scale-up under load is exercised.
if [[ "$adaptive" == "on" ]]; then
  if [[ "$(q "SELECT to_regprocedure('pgtrickle.worker_pool_status()') IS NOT NULL")" == "t" ]]; then
    wait_for_sql \
      "SELECT adaptive_target = 1 FROM pgtrickle.worker_pool_status()" \
      60 1 "adaptive_target shrink to 1" || result INCONCLUSIVE "adaptive_target did not shrink to 1 while idle"
  fi
else
  wait_for_sql \
    "SELECT EXISTS (SELECT 1 FROM pgtrickle.pgt_refresh_history WHERE pgt_id = $st_id AND refresh_id > $init_refresh_id AND status = 'COMPLETED')" \
    30 1 "initial st scheduled refresh" || true
fi

feeder_err_file="$CASE_TMPDIR/feeder.err"
feeder_stop_file="$CASE_TMPDIR/feeder.stop"
: > "$feeder_err_file"

run_feeder() {
  local i=1
  while [[ ! -f "$feeder_stop_file" ]] && (( i <= 240 )); do
    if ! "${PSQL[@]}" -c "INSERT INTO r.t (batch_id, v) SELECT $i, $i FROM generate_series(1, 10)" > /dev/null 2>> "$feeder_err_file"; then
      echo "feeder failed at batch $i" >> "$feeder_err_file"
      exit 1
    fi
    i=$(( i + 1 ))
    sleep_interruptible 5
  done
}

run_feeder &
feeder=$!
register_bg_pid "$feeder"

# Wait until the feeder has committed at least 2 batches and st has consumed at least one batch.
if ! wait_for_sql \
  "SELECT (SELECT count(DISTINCT batch_id) FROM r.t) >= 2 AND (SELECT count(*) FROM r.st) >= 10" \
  45 1 "feeder warmup and initial st arrival"; then
  touch "$feeder_stop_file"
  result INCONCLUSIVE "feeder or st did not become active before triggering bulk delete"
fi

# Inject the large 90% delete on r.a and monitor both sa catch-up and st freshness lag.
q "DELETE FROM r.a WHERE id % 10 <> 0"
t_del_start=$(date +%s)
max_freshness_lag_s=0
sa_caught_up=0
max_adaptive_target=0

while (( $(date +%s) - t_del_start < converge_timeout )); do
  if [[ -s "$feeder_err_file" ]]; then
    touch "$feeder_stop_file"
    result ERROR "background feeder SQL failed: $(tr '\n' ' ' < "$feeder_err_file")"
  fi
  if ! kill -0 "$feeder" 2> /dev/null; then
    touch "$feeder_stop_file"
    result ERROR "background feeder terminated unexpectedly during long refresh"
  fi

  lag_s=$(q "SELECT COALESCE(round(extract(epoch FROM clock_timestamp() - min(t.committed_at))), 0)
             FROM r.t t
             WHERE NOT EXISTS (SELECT 1 FROM r.st s WHERE s.id = t.id)")
  if [[ "$lag_s" =~ ^[0-9]+$ ]] && (( lag_s > max_freshness_lag_s )); then
    max_freshness_lag_s="$lag_s"
  fi

  if [[ "$adaptive" == "on" ]] && [[ "$(q "SELECT to_regprocedure('pgtrickle.worker_pool_status()') IS NOT NULL")" == "t" ]]; then
    cur_target=$(q "SELECT COALESCE(max(adaptive_target), 0) FROM pgtrickle.worker_pool_status()")
    if [[ "$cur_target" =~ ^[0-9]+$ ]] && (( cur_target > max_adaptive_target )); then
      max_adaptive_target="$cur_target"
    fi
  fi

  if [[ "$(q "SELECT count(*) FROM r.sa")" == "$(q "SELECT count(*) FROM r.a")" ]]; then
    sa_caught_up=1
    break
  fi
  sleep_interruptible 2
done

if [[ "$sa_caught_up" != 1 ]]; then
  touch "$feeder_stop_file"
  result INCONCLUSIVE "N=$n adaptive=$adaptive: sa did not catch up within ${converge_timeout}s"
fi

# Keep feeder running briefly post-catchup to avoid edge truncation, then stop cleanly.
sleep_interruptible 10
touch "$feeder_stop_file"
if ! wait "$feeder"; then
  result ERROR "background feeder exited non-zero: $(tr '\n' ' ' < "$feeder_err_file")"
fi
if [[ -s "$feeder_err_file" ]]; then
  result ERROR "background feeder logged errors: $(tr '\n' ' ' < "$feeder_err_file")"
fi

# Wait for sa, ga, and st to converge completely.
if ! wait_for_sql \
  "SELECT (SELECT count(*) FROM r.st) = (SELECT count(*) FROM r.t)
      AND (SELECT COALESCE(sum(n), 0) FROM r.ga) = (SELECT count(*) FROM r.a)" \
  120 2 "final convergence of st and ga"; then
  result FAIL "N=$n adaptive=$adaptive: st or ga failed to converge within 120s after feeder stopped"
fi

IFS='|' read -r big_s big_start big_end <<< "$(q "
  SELECT COALESCE(round(h.duration_ms / 1000.0), 0),
         COALESCE(h.start_time::text, ''),
         COALESCE((h.start_time + h.duration_ms * interval '1 ms')::text, '')
  FROM pgtrickle.pgt_refresh_history h
  WHERE h.pgt_id = $sa_id
    AND h.refresh_id > $init_refresh_id
    AND h.action = 'DIFFERENTIAL'
    AND h.status = 'COMPLETED'
    AND NOT h.was_full_fallback
    AND COALESCE(h.merge_strategy_used, '') <> 'FULL'
    AND h.delta_row_count > 1000
  ORDER BY h.duration_ms DESC, h.refresh_id DESC
  LIMIT 1")" || result ERROR "N=$n adaptive=$adaptive: failed to query sa long refresh history"

if [[ -z "$big_start" || -z "$big_end" ]]; then
  # Check if sa fell back to FULL instead of running DIFFERENTIAL.
  sa_full=$(q "SELECT count(*) FROM pgtrickle.pgt_refresh_history WHERE pgt_id = $sa_id AND refresh_id > $init_refresh_id AND (action = 'FULL' OR was_full_fallback)")
  if [[ "$sa_full" -gt 0 ]]; then
    result FAIL "N=$n adaptive=$adaptive: sa fell back to FULL instead of running long DIFFERENTIAL refresh"
  fi
  result INCONCLUSIVE "N=$n adaptive=$adaptive: no completed large DIFFERENTIAL refresh of sa observed"
fi

IFS='|' read -r batches_during st_during st_gap st_full failed_any <<< "$(q "
  WITH b AS (
    SELECT '$big_start'::timestamptz AS s, '$big_end'::timestamptz AS e
  ),
  st_hist AS (
    SELECT h.start_time,
           h.action,
           h.status,
           h.was_full_fallback,
           lag(h.start_time) OVER (ORDER BY h.start_time) AS prev
    FROM pgtrickle.pgt_refresh_history h
    WHERE h.pgt_id = $st_id AND h.refresh_id > $init_refresh_id
  ),
  st_win AS (
    SELECT st_hist.*, b.s, b.e
    FROM st_hist, b
    WHERE st_hist.prev IS NOT NULL
      AND st_hist.start_time >= b.s
      AND st_hist.prev <= b.e
  )
  SELECT
    (SELECT count(DISTINCT t.batch_id) FROM r.t t, b WHERE t.committed_at BETWEEN b.s AND b.e),
    (SELECT count(*) FROM st_hist, b WHERE st_hist.start_time BETWEEN b.s AND b.e AND st_hist.status = 'COMPLETED' AND st_hist.action = 'DIFFERENTIAL' AND NOT st_hist.was_full_fallback),
    COALESCE((SELECT round(extract(epoch FROM max(start_time - prev))) FROM st_win), 0),
    (SELECT count(*) FROM pgtrickle.pgt_refresh_history WHERE pgt_id IN ($sa_id, $ga_id, $st_id) AND refresh_id > $init_refresh_id AND (action IN ('FULL', 'REINITIALIZE') OR was_full_fallback OR COALESCE(merge_strategy_used, '') = 'FULL')),
    (SELECT count(*) FROM pgtrickle.pgt_refresh_history WHERE pgt_id IN ($sa_id, $ga_id, $st_id) AND refresh_id > $init_refresh_id AND status = 'FAILED')")" || result ERROR "N=$n adaptive=$adaptive: failed to query scheduler window metrics"

if [[ -z "$batches_during" || -z "$st_during" || -z "$st_gap" || -z "$st_full" || -z "$failed_any" ]]; then
  result ERROR "N=$n adaptive=$adaptive: scheduler window metrics query returned empty fields"
fi

# Exact correctness on all three stream tables.
d_sa=$(bidir_except_all "SELECT id, k, v, pad FROM r.sa" "SELECT id, k, v, pad FROM r.a")
d_ga=$(bidir_except_all "SELECT k, s, n FROM r.ga" "SELECT k, sum(v) AS s, count(*) AS n FROM r.a GROUP BY k")
d_st=$(bidir_except_all "SELECT id, batch_id, v, committed_at FROM r.st" "SELECT id, batch_id, v, committed_at FROM r.t")

# shellcheck disable=SC2329 # Called indirectly by common.sh during error collection.
case_diagnostics() {
  local out_dir="$1"
  {
    echo "adaptive_workers=$adaptive"
    echo "big_refresh_s=$big_s"
    echo "batches_during=$batches_during"
    echo "st_refreshes_during=$st_during"
    echo "st_max_gap_s=$st_gap"
    echo "max_freshness_lag_s=$max_freshness_lag_s"
    echo "max_adaptive_target=$max_adaptive_target"
    echo "d_sa=$d_sa"
    echo "d_ga=$d_ga"
    echo "d_st=$d_st"
    echo "post_init_full=$st_full"
    echo "failed_any=$failed_any"
  } > "$out_dir/correctness.txt"
}

record_metric "n_rows" "$n"
record_metric "adaptive_workers" "$adaptive"
record_metric "long_refresh_s" "$big_s"
record_metric "feeder_batches_during" "$batches_during"
record_metric "st_refreshes_during" "$st_during"
record_metric "st_max_gap_s" "$st_gap"
record_metric "max_freshness_lag_s" "$max_freshness_lag_s"
record_metric "max_adaptive_target" "$max_adaptive_target"
record_metric "d_sa" "$d_sa"
record_metric "d_ga" "$d_ga"
record_metric "d_st" "$d_st"

msg="N=$n adaptive=$adaptive ${PG_EXTRA:-}: long refresh of sa ${big_s}s; feeder batches=$batches_during; st diff refreshes=$st_during, longest gap ${st_gap}s, max freshness lag ${max_freshness_lag_s}s (limit ${max_gap}s, schedule 5s); diff=(sa:$d_sa ga:$d_ga st:$d_st)"

if [[ "$d_sa" != 0 || "$d_ga" != 0 || "$d_st" != 0 || "$st_full" != 0 || "$failed_any" != 0 ]]; then
  result FAIL "$msg (convergence/correctness/FULL-fallback failure)"
fi
if [[ "$big_s" -lt "$min_long_s" ]]; then
  result INCONCLUSIVE "$msg; refresh of sa too short (<${min_long_s}s), raise N"
fi
if [[ "$batches_during" -lt 3 ]]; then
  result INCONCLUSIVE "$msg; feeder did not stay active during long refresh"
fi
if [[ "$st_gap" -le "$max_gap" && "$max_freshness_lag_s" -le "$max_gap" && "$st_during" -ge 2 ]]; then
  if [[ "$adaptive" == "on" && "$max_adaptive_target" -lt 2 ]]; then
    # Adaptive target stayed 1 yet st still ran? Log/check — if adaptive_workers=on scaled, target >= 2.
    result FAIL "$msg (adaptive_workers=on did not scale adaptive_target >= 2; peak=$max_adaptive_target)"
  fi
  result PASS "$msg"
fi
result FAIL "$msg"
