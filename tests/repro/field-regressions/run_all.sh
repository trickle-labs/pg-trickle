#!/usr/bin/env bash
# Runs all field-regression scripts one after another (~25 min) and prints one line per case.
# Exit code: 0 if all passed, otherwise the highest exit code (1 = FAIL, 2 = INCONCLUSIVE, 3 = ERROR).
#   IMAGE=pg_trickle_e2e:latest ./run_all.sh
set -uo pipefail
cd "$(dirname "$0")" || exit 2
rc=0
for s in 1488-fused-chain-delta-loss.sh 1552-bounded-source-copy.sh \
         1565-long-refresh-stalls-others.sh 1486-frontier-holdback.sh; do
  ./"$s"; r=$?
  (( r > rc )) && rc=$r
done
exit "$rc"
