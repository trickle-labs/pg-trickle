#!/usr/bin/env bash
# #1552: an aggregate over a large 1:1 stream table copied the whole upstream stream table
# (CREATE TEMP TABLE __pgt_bound_... AS) on every differential refresh (fixed by #1556).
# a (N rows, ~300 bytes each) + b -> s1 (UNION ALL, 1:1) -> g (SUM/COUNT or MAX), 30 s schedules.
# g is the only consumer of s1, so the worker runs s1 -> g as a fused chain, as in the field.
# 6 x 1 000 inserts into a, 30 s apart, then one delete of 500 rows; afterwards s1 and g must
# match their defining queries via bidirectional EXCEPT ALL, differential refreshes must succeed
# without FULL fallback, and no full-source temp-table copying may occur.
#
# Variants:
#   G_AGG=sum (default): numeric SUM/COUNT — retains lazy bounded-source view metadata
#                        (bounded_sources_staged <= 1) for non-finite numeric safety,
#                        while prohibiting CREATE TEMP TABLE __pgt_bound_* materialization
#                        or unscoped record_send copies. Set V_TYPE=int to enforce
#                        compile-time zero staging (bounded_sources_staged = 0).
#   G_AGG=max:           extremum MAX — deletes legitimately trigger lazy bounded-source rescans
#                        (bounded_sources_staged >= 1 is expected), but must NEVER materialize
#                        CREATE TEMP TABLE __pgt_bound_* or use unscoped record_send copies.
#
#   IMAGE=... [G_AGG=sum|max] [V_TYPE=numeric|int] ./1552-bounded-source-copy.sh [N]  (N default 3 000 000, ~7 min)
cd "$(dirname "$0")" && source ./common.sh

n="${1:-3000000}"
agg="${G_AGG:-sum}"
vtype="${V_TYPE:-numeric}"
if [[ "$agg" != "sum" && "$agg" != "max" ]]; then
  echo "Unsupported G_AGG='$agg' (expected sum or max)" >&2
  exit 3
fi
if [[ "$vtype" != "numeric" && "$vtype" != "int" ]]; then
  echo "Unsupported V_TYPE='$vtype' (expected numeric or int)" >&2
  exit 3
fi
batch_size="${BATCH_SIZE:-1000}"
batches="${BATCHES:-6}"
batch_interval="${BATCH_INTERVAL_SECS:-30}"
delete_count="${DELETE_COUNT:-500}"
converge_timeout="${CONVERGE_TIMEOUT_SECS:-180}"
CASE_ID="${CASE_ID:-${CASE}-${agg}}"
WORKLOAD_PARAMS="{\"n\":$n,\"g_agg\":\"$agg\",\"v_type\":\"$vtype\",\"batch_size\":$batch_size,\"batches\":$batches,\"delete_count\":$delete_count,\"batch_interval_secs\":$batch_interval}"

start_pg -c shared_preload_libraries=pg_trickle,pg_stat_statements -c pg_stat_statements.track=all \
  -c pg_stat_statements.max=1000 -c track_activity_query_size=65536 \
  -c pg_trickle.cdc_trigger_mode=row -c pg_trickle.parallel_refresh_mode=on \
  -c pg_trickle.planner_aggressive=off -c shared_buffers=1GB -c work_mem=64MB -c max_wal_size=4GB
q "CREATE EXTENSION IF NOT EXISTS pg_stat_statements"

qf -v n="$n" -v vtype="$vtype" <<'SQL'
CREATE SCHEMA repro;
CREATE TABLE repro.a (id int PRIMARY KEY, k int NOT NULL, m int NOT NULL, v :vtype NOT NULL, pad text);
CREATE TABLE repro.b (id int PRIMARY KEY, k int NOT NULL, m int NOT NULL, v :vtype NOT NULL, pad text);
INSERT INTO repro.a SELECT g, g % 5000, g % 12, CAST((g % 97) AS :vtype), repeat('x', 300) FROM generate_series(1, :n) g;
INSERT INTO repro.b SELECT g, g % 5000, g % 12, CAST(1 AS :vtype), 'b' FROM generate_series(1, 10) g;
ANALYZE repro.a; ANALYZE repro.b;
SELECT pgtrickle.create_stream_table(name => 'repro.s1', query => $$
  SELECT 'a'::text AS src, id, k, m, v, pad FROM repro.a
  UNION ALL
  SELECT 'b'::text AS src, id, k, m, v, pad FROM repro.b $$, schedule => '30s', refresh_mode => 'AUTO');
SQL

q "SELECT pgtrickle.create_stream_table(name => 'repro.g', query => \$\$SELECT u.src, u.k, u.m, $agg(u.v) AS agg, count(*) AS n
   FROM (SELECT src, k, m, v FROM repro.s1) u GROUP BY u.src, u.k, u.m\$\$, schedule => '30s', refresh_mode => 'AUTO')" > /dev/null

s1_id=$(q "SELECT pgt_id FROM pgtrickle.pgt_stream_tables WHERE pgt_schema = 'repro' AND pgt_name = 's1'")
g_id=$(q "SELECT pgt_id FROM pgtrickle.pgt_stream_tables WHERE pgt_schema = 'repro' AND pgt_name = 'g'")
init_refresh_id=$(q "SELECT COALESCE(max(refresh_id), 0) FROM pgtrickle.pgt_refresh_history")
init_job_id=$(q "SELECT COALESCE(max(job_id), 0) FROM pgtrickle.pgt_scheduler_jobs")

q "SELECT pg_stat_statements_reset()" > /dev/null
q "SELECT pg_stat_reset_single_table_counters('repro.s1'::regclass)" > /dev/null
t0=$(q "SELECT now()")

for (( i = 0; i < batches; i++ )); do
  start_id=$(( n + 1 + i * batch_size ))
  end_id=$(( n + (i + 1) * batch_size ))
  q "INSERT INTO repro.a SELECT g, g % 5000, g % 12, 1000, 'new' FROM generate_series($start_id, $end_id) g"
  sleep_interruptible "$batch_interval"
done
q "DELETE FROM repro.a WHERE id > $n AND id <= $(( n + delete_count ))"

expected_s1_rows=$(( n + 10 + batches * batch_size - delete_count ))
wait_for_sql \
  "SELECT (SELECT count(*) FROM repro.s1) = $expected_s1_rows
      AND (SELECT COALESCE(sum(n), 0) FROM repro.g) = $expected_s1_rows
      AND NOT EXISTS (SELECT 1 FROM pgtrickle.pgt_scheduler_jobs WHERE status IN ('QUEUED', 'RUNNING') AND member_pgt_ids && ARRAY[$s1_id, $g_id]::bigint[])
      AND EXISTS (SELECT 1 FROM pgtrickle.pgt_refresh_history WHERE pgt_id = $g_id AND refresh_id > $init_refresh_id AND status = 'COMPLETED' AND action = 'DIFFERENTIAL')" \
  "$converge_timeout" 2 "s1 and g convergence after deletes" || true

# Snapshot table scan counters BEFORE running the EXCEPT ALL correctness queries (which scan s1).
read -r s1_seq_scan s1_seq_tup_read s1_idx_scan s1_idx_tup_fetch <<< "$(q "
  SELECT COALESCE(pg_stat_get_numscans('repro.s1'::regclass), 0),
         COALESCE(pg_stat_get_tuples_returned('repro.s1'::regclass), 0),
         COALESCE((SELECT sum(pg_stat_get_numscans(indexrelid)) FROM pg_index WHERE indrelid = 'repro.s1'::regclass), 0),
         COALESCE(pg_stat_get_tuples_fetched('repro.s1'::regclass), 0)" | tr '|' ' ')"

d_s1=$(bidir_except_all \
  "SELECT src, id, k, m, v, pad FROM repro.s1" \
  "SELECT 'a'::text, id, k, m, v, pad FROM repro.a UNION ALL SELECT 'b'::text, id, k, m, v, pad FROM repro.b")
d_g=$(bidir_except_all \
  "SELECT src, k, m, agg, n FROM repro.g" \
  "SELECT src, k, m, $agg(v), count(*) FROM (SELECT 'a'::text src, k, m, v FROM repro.a UNION ALL SELECT 'b', k, m, v FROM repro.b) u GROUP BY 1, 2, 3")

read -r temp_bound_copies record_send_copies lazy_merge_calls <<< "$(q "
  SELECT
    COALESCE(sum(calls) FILTER (WHERE query ~* 'CREATE[[:space:]]+(LOCAL[[:space:]]+)?TEMP(ORARY)?[[:space:]]+TABLE[[:space:]]+.*__pgt_bound_'), 0),
    COALESCE(sum(calls) FILTER (WHERE query ~* 'pg_catalog\.record_send'
      AND (query ~* '__pgt_bound_' OR query ~* 'ROW_NUMBER\(\)[[:space:]]+OVER[[:space:]]+\(PARTITION[[:space:]]+BY[[:space:]]+pg_catalog\.record_send')
      AND query !~* '(__pgt_pos_keys|__pgt_b_[0-9]+_[0-9]+_k|__pgt_live_affected)'), 0),
    COALESCE(sum(calls) FILTER (WHERE query ~* '^MERGE INTO \"repro\"\.\"g\"'), 0)
  FROM pg_stat_statements" | tr '|' ' ')"

read -r g_diff g_full g_failed g_staged_present g_staged_max g_staged_sum g_cache_paths <<< "$(q "
  SELECT
    count(*) FILTER (WHERE pgt_id = $g_id AND action = 'DIFFERENTIAL' AND status = 'COMPLETED'),
    count(*) FILTER (WHERE pgt_id IN ($s1_id, $g_id) AND (action IN ('FULL', 'REINITIALIZE') OR was_full_fallback OR COALESCE(merge_strategy_used, '') = 'FULL')),
    count(*) FILTER (WHERE pgt_id IN ($s1_id, $g_id) AND status = 'FAILED'),
    count(*) FILTER (WHERE pgt_id = $g_id AND action = 'DIFFERENTIAL' AND refresh_reason_detail IS NOT NULL AND (refresh_reason_detail::jsonb ? 'bounded_sources_staged')),
    COALESCE(max((refresh_reason_detail::jsonb->>'bounded_sources_staged')::bigint) FILTER (WHERE pgt_id = $g_id AND action = 'DIFFERENTIAL'), 0),
    COALESCE(sum((refresh_reason_detail::jsonb->>'bounded_sources_staged')::bigint) FILTER (WHERE pgt_id = $g_id AND action = 'DIFFERENTIAL'), 0),
    COALESCE(string_agg(DISTINCT (refresh_reason_detail::jsonb->>'cache_path') || '/' || COALESCE(refresh_reason_detail::jsonb->>'delta_cache_path', '?'), ',') FILTER (WHERE pgt_id = $g_id AND action = 'DIFFERENTIAL'), 'none')
  FROM pgtrickle.pgt_refresh_history
  WHERE refresh_id > $init_refresh_id" | tr '|' ' ')"

fused_jobs=$(q "SELECT count(*) FROM pgtrickle.pgt_scheduler_jobs
  WHERE job_id > $init_job_id AND unit_kind = 'fused_chain' AND status = 'SUCCEEDED'
    AND member_pgt_ids @> ARRAY[$s1_id, $g_id]::bigint[]")

stats=$(q "SELECT COALESCE(string_agg(s.pgt_name || ' ' || h.action || ' n=' || h.n || ' median=' || h.med || 'ms p95=' || h.p95 || 'ms max=' || h.mx || 'ms', ', ' ORDER BY s.pgt_name, h.action), 'none')
  FROM (SELECT pgt_id, action, count(*) n,
               round(percentile_cont(0.5) WITHIN GROUP (ORDER BY duration_ms)) med,
               round(percentile_cont(0.95) WITHIN GROUP (ORDER BY duration_ms)) p95,
               round(max(duration_ms)) mx
        FROM pgtrickle.pgt_refresh_history WHERE start_time >= '$t0' AND refresh_id > $init_refresh_id AND action <> 'NO_DATA' GROUP BY 1, 2) h
  JOIN pgtrickle.pgt_stream_tables s USING (pgt_id)")

read -r g_med_ms g_p95_ms g_max_ms <<< "$(q "
  SELECT COALESCE(round(percentile_cont(0.5) WITHIN GROUP (ORDER BY duration_ms)), 0),
         COALESCE(round(percentile_cont(0.95) WITHIN GROUP (ORDER BY duration_ms)), 0),
         COALESCE(round(max(duration_ms)), 0)
  FROM pgtrickle.pgt_refresh_history
  WHERE pgt_id = $g_id AND refresh_id > $init_refresh_id AND action = 'DIFFERENTIAL' AND status = 'COMPLETED'" | tr '|' ' ')"

case_diagnostics() {
  local out_dir="$1"
  {
    echo "g_agg=$agg"
    echo "d_s1=$d_s1"
    echo "d_g=$d_g"
    echo "temp_bound_copies=$temp_bound_copies"
    echo "record_send_copies=$record_send_copies"
    echo "lazy_merge_calls=$lazy_merge_calls"
    echo "s1_seq_scan=$s1_seq_scan"
    echo "s1_seq_tup_read=$s1_seq_tup_read"
    echo "s1_idx_scan=$s1_idx_scan"
    echo "s1_idx_tup_fetch=$s1_idx_tup_fetch"
    echo "g_diff=$g_diff"
    echo "g_full=$g_full"
    echo "g_failed=$g_failed"
    echo "g_staged_present=$g_staged_present"
    echo "g_staged_max=$g_staged_max"
    echo "g_staged_sum=$g_staged_sum"
    echo "g_cache_paths=$g_cache_paths"
    echo "fused_jobs=$fused_jobs"
    echo "g_med_ms=$g_med_ms"
    echo "g_p95_ms=$g_p95_ms"
    echo "g_max_ms=$g_max_ms"
  } > "$out_dir/correctness.txt"
}

record_metric "n_rows" "$n"
record_metric "g_agg" "$agg"
record_metric "d_s1" "$d_s1"
record_metric "d_g" "$d_g"
record_metric "temp_bound_copies" "$temp_bound_copies"
record_metric "record_send_copies" "$record_send_copies"
record_metric "lazy_merge_calls" "$lazy_merge_calls"
record_metric "s1_seq_scan" "$s1_seq_scan"
record_metric "s1_seq_tup_read" "$s1_seq_tup_read"
record_metric "g_diff_refreshes" "$g_diff"
record_metric "post_init_full_refreshes" "$g_full"
record_metric "bounded_sources_staged_max" "$g_staged_max"
record_metric "bounded_sources_staged_sum" "$g_staged_sum"
record_metric "g_cache_paths" "$g_cache_paths"
record_metric "fused_chain_jobs" "$fused_jobs"
record_metric "g_median_ms" "$g_med_ms"
record_metric "g_p95_ms" "$g_p95_ms"
record_metric "g_max_ms" "$g_max_ms"

msg="N=$n G_AGG=$agg V_TYPE=$vtype: differences s1=$d_s1 g=$d_g (expected 0), temp_bound_copies=$temp_bound_copies record_send_copies=$record_send_copies, staged_max=$g_staged_max s1_seq_tup_read=$s1_seq_tup_read, cache=$g_cache_paths; $stats"

if [[ "$d_s1" != 0 || "$d_g" != 0 ]]; then
  result FAIL "$msg"
fi
if [[ "$g_full" != 0 || "$g_failed" != 0 ]]; then
  result FAIL "$msg (unexpected FULL fallback or failed refresh)"
fi
if [[ "$temp_bound_copies" != 0 || "$record_send_copies" != 0 ]]; then
  result FAIL "$msg (prohibited full-source materialization detected)"
fi
if [[ "$g_diff" -lt 1 || "$lazy_merge_calls" -lt 1 ]]; then
  result INCONCLUSIVE "$msg (differential MERGE execution was not observed)"
fi
if [[ "$g_staged_present" -lt 1 ]]; then
  result INCONCLUSIVE "$msg (bounded_sources_staged telemetry missing)"
fi
if [[ "$g_staged_max" -gt 1 ]]; then
  result FAIL "$msg (unexpected bounded_sources_staged=$g_staged_max > 1)"
fi

if [[ "$agg" == "sum" && "$vtype" == "int" ]]; then
  # Exact-integer SUM/COUNT over a 1:1 stream table must never stage bounded sources or full-scan s1.
  if [[ "$g_staged_max" != 0 ]]; then
    result FAIL "$msg (integer SUM/COUNT staged bounded source $g_staged_max times)"
  fi
  if [[ "$s1_seq_tup_read" -ge "$n" ]]; then
    result FAIL "$msg (integer SUM/COUNT sequentially scanned $s1_seq_tup_read tuples of s1)"
  fi
elif [[ "$agg" == "max" ]]; then
  # MAX legitimately uses lazy bounded-source staging on delete rescans; verify lazy path was used.
  if [[ "$g_staged_sum" -lt 1 ]]; then
    result INCONCLUSIVE "$msg (MAX bounded-source staging path was not exercised)"
  fi
fi

result PASS "$msg"
