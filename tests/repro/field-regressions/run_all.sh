#!/usr/bin/env bash
# Runs the field-regression suite and records per-case results plus a machine-readable summary.
#
# Exit code precedence (never lets INCONCLUSIVE or ERROR hide an observed FAIL):
#   1 (FAIL)         if any selected case returned FAIL (1)
#   3 (ERROR)        else if any selected case returned ERROR (3) or unexpected exit code
#   2 (INCONCLUSIVE) else if any selected case returned INCONCLUSIVE (2)
#   0 (PASS)         if all selected cases returned PASS (0)
#
# Usage:
#   IMAGE=pg_trickle_e2e:latest ./run_all.sh
#   IMAGE=... ./run_all.sh --variants core
#   IMAGE=... ./run_all.sh --cases 1488,1552-sum
set -uo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
cd "$SCRIPT_DIR" || exit 3

VARIANTS="${FIELD_VARIANTS:-all}"
CASES_FILTER="${FIELD_CASES:-}"

while [[ $# -gt 0 ]]; do
  case "$1" in
    --variants)
      VARIANTS="${2:?missing value for --variants}"
      shift 2
      ;;
    --cases)
      CASES_FILTER="${2:?missing value for --cases}"
      shift 2
      ;;
    -h|--help)
      cat <<'EOF'
Usage: run_all.sh [--variants core|all] [--cases <comma-separated-case-ids>]

Variants:
  core  Run the 4 baseline cases (1488-on, 1552-sum, 1565-adaptive-off, 1486-holdback)
  all   Run all 6 required variants (+ 1552-max, 1565-adaptive-on) [default]

Case IDs:
  1488-on, 1488-off, 1552-sum, 1552-max, 1565-adaptive-off, 1565-adaptive-on, 1486-holdback
EOF
      exit 0
      ;;
    *)
      echo "Unknown argument: $1" >&2
      exit 3
      ;;
  esac
done

if [[ -z "${FIELD_ARTIFACTS_DIR:-}" ]]; then
  repo_root="$(cd "$SCRIPT_DIR/../../.." && pwd)"
  if [[ -d "$repo_root/target" || -f "$repo_root/Cargo.toml" ]]; then
    FIELD_ARTIFACTS_DIR="$repo_root/target/field-regressions/run-$(date -u +%Y%m%dT%H%M%SZ)-$$"
  else
    FIELD_ARTIFACTS_DIR="$(mktemp -d)"
  fi
fi
mkdir -p "$FIELD_ARTIFACTS_DIR"
export FIELD_ARTIFACTS_DIR

declare -a PLAN=()
case "$VARIANTS" in
  core)
    PLAN=(
      "1488-on|1488-fused-chain-delta-loss.sh|on|"
      "1552-sum|1552-bounded-source-copy.sh||G_AGG=sum"
      "1565-adaptive-off|1565-long-refresh-stalls-others.sh||ADAPTIVE_WORKERS=off"
      "1486-holdback|1486-frontier-holdback.sh||"
    )
    ;;
  all)
    PLAN=(
      "1488-on|1488-fused-chain-delta-loss.sh|on|"
      "1552-sum|1552-bounded-source-copy.sh||G_AGG=sum"
      "1552-max|1552-bounded-source-copy.sh||G_AGG=max"
      "1565-adaptive-off|1565-long-refresh-stalls-others.sh||ADAPTIVE_WORKERS=off"
      "1565-adaptive-on|1565-long-refresh-stalls-others.sh||ADAPTIVE_WORKERS=on"
      "1486-holdback|1486-frontier-holdback.sh||"
    )
    ;;
  *)
    echo "Unsupported --variants '$VARIANTS' (expected core or all)" >&2
    exit 3
    ;;
esac

if [[ -n "$CASES_FILTER" ]]; then
  # Also allow specifying 1488-off explicitly.
  if [[ ",$CASES_FILTER," == *",1488-off,"* ]]; then
    PLAN+=("1488-off|1488-fused-chain-delta-loss.sh|off|")
  fi
  declare -a FILTERED=()
  IFS=',' read -r -a WANTED <<< "${CASES_FILTER// /,}"
  for entry in "${PLAN[@]}"; do
    cid="${entry%%|*}"
    for w in "${WANTED[@]}"; do
      if [[ "$cid" == "$w" ]]; then
        FILTERED+=("$entry")
        break
      fi
    done
  done
  PLAN=("${FILTERED[@]+"${FILTERED[@]}"}")
fi

if [[ "${#PLAN[@]}" -eq 0 ]]; then
  echo "No matching field-regression cases selected (filter='$CASES_FILTER')" >&2
  exit 3
fi

RESULTS_TSV="$FIELD_ARTIFACTS_DIR/results.tsv"
: > "$RESULTS_TSV"

has_fail=0
has_error=0
has_inconclusive=0

for entry in "${PLAN[@]}"; do
  IFS='|' read -r cid script arg env_spec <<< "$entry"
  mkdir -p "$FIELD_ARTIFACTS_DIR/$cid"
  t0=$(date +%s)
  cmd_env=("CASE_ID=$cid" "CASE_LABEL=$cid")
  if [[ -n "$env_spec" ]]; then
    read -r -a extra_env <<< "$env_spec"
    cmd_env+=("${extra_env[@]}")
  fi

  if [[ -n "$arg" ]]; then
    line=$(env "${cmd_env[@]}" ./"$script" "$arg" 2> >(tee "$FIELD_ARTIFACTS_DIR/$cid/runner.stderr.log" >&2))
    r=$?
  else
    line=$(env "${cmd_env[@]}" ./"$script" 2> >(tee "$FIELD_ARTIFACTS_DIR/$cid/runner.stderr.log" >&2))
    r=$?
  fi
  elapsed=$(( $(date +%s) - t0 ))

  if [[ -z "$line" ]]; then
    line="ERROR $cid (pg_trickle ?, ${IMAGE:-pg_trickle_e2e:latest}): script produced no result line (exit $r)"
    r=3
  fi
  echo "$line"

  case "$r" in
    0) status="PASS" ;;
    1) status="FAIL"; has_fail=1 ;;
    2) status="INCONCLUSIVE"; has_inconclusive=1 ;;
    3) status="ERROR"; has_error=1 ;;
    *) status="ERROR"; r=3; has_error=1 ;;
  esac
  printf '%s\t%s\t%s\t%s\t%s\n' "$cid" "$status" "$r" "$elapsed" "$line" >> "$RESULTS_TSV"
done

overall_rc=0
overall_status="PASS"
if [[ "$has_fail" == 1 ]]; then
  overall_rc=1
  overall_status="FAIL"
elif [[ "$has_error" == 1 ]]; then
  overall_rc=3
  overall_status="ERROR"
elif [[ "$has_inconclusive" == 1 ]]; then
  overall_rc=2
  overall_status="INCONCLUSIVE"
fi

if command -v python3 > /dev/null 2>&1; then
  python3 - "$FIELD_ARTIFACTS_DIR" "$overall_status" "$overall_rc" "${IMAGE:-pg_trickle_e2e:latest}" <<'PY'
import json
import sys
from datetime import datetime, timezone
from pathlib import Path

art_dir = Path(sys.argv[1])
overall_status = sys.argv[2]
overall_rc = int(sys.argv[3])
image = sys.argv[4]

rows = []
counts = {"PASS": 0, "FAIL": 0, "INCONCLUSIVE": 0, "ERROR": 0}
for raw_line in (art_dir / "results.tsv").read_text(encoding="utf-8").splitlines():
    if not raw_line.strip():
        continue
    cid, status, rc_s, elapsed_s, line = raw_line.split("\t", 4)
    counts[status] = counts.get(status, 0) + 1
    meta_path = art_dir / cid / "meta.json"
    meta = json.loads(meta_path.read_text(encoding="utf-8")) if meta_path.is_file() else None
    rows.append({
        "case_id": cid,
        "status": status,
        "exit_code": int(rc_s),
        "duration_seconds": int(elapsed_s),
        "result_line": line,
        "meta_file": f"{cid}/meta.json" if meta is not None else None,
        "meta": meta,
    })

summary = {
    "schema_version": 1,
    "timestamp_utc": datetime.now(timezone.utc).isoformat(),
    "image": image,
    "overall_status": overall_status,
    "overall_exit_code": overall_rc,
    "counts": counts,
    "cases": rows,
}
(art_dir / "summary.json").write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
PY
fi

echo "SUMMARY overall=$overall_status exit=$overall_rc artifacts=$FIELD_ARTIFACTS_DIR"
exit "$overall_rc"
