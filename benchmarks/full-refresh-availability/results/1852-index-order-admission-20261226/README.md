# Stage B admission record · 26 December 2026

**BLOCKED before either arm.** [Decision report](../../../../plans/performance/REPORT_FULL_REFRESH_INDEX_ORDER_ADMISSION.md) · [Owner decisions](https://github.com/trickle-labs/pg-trickle/issues/1852#issuecomment-8091349329) · [Original Stage A outcome](../1852-probe-20261226/README.md) · [Machine-readable forecast](analysis.json)

A fresh allowance covered at most 10 minutes of preparation, two 900 s arms including at least 35 s teardown each, and five minutes of evidence closeout. The earlier publication and the original 14m16s campaign are separate. Admission started at 11:01:03 UTC and stopped at 11:04:30 UTC after 207 s. See `closeout.utc` for the local evidence cutoff. Zero database seconds, arms, retries or new performance samples. The capacity shell exited automatically. There were no database resources to clean up. No unspent time carries over.

The [research commit](https://github.com/trickle-labs/pg-trickle/commit/5bd7775031fbeb301b03fdd94af0fa71c00c522c) contains the unchanged Stage A record. The [large historical control](../1851-construction-20261226/README.md) comes from `39d0cd147f68ad227332be7555fb19adc507786a`. Their archives supply the raw measurements. This archive contains only the admission commands, capacity observations, input digests, pins, start time and offline reducer. The prior executed diagnostic.py SHA-256 is `ef8ca83842af214437350bddd79103ef4e4746999e6fb4999557d9fc020f94ff`. No executable B revision was admitted. PG 18.7, pg_trickle 0.111.0, linux/amd64 image `sha256:75795e745dd26118f190af57c6b0b9ce23da8b4927c55297572fbc32a7df3473` and source `f28cef3e04b97fc7bebab8a1a7d5404912882887` remain pinned.

## Reproduce offline

From this directory in the published checkout, with both adjacent historical directories present, run the following. Do not execute the archived database harness.

```sh
shasum -a 256 -c MANIFEST.sha256
work=$(mktemp -d)
tar -xzf raw.tar.gz -C "$work"
(cd "$work" && shasum -a 256 -c archive.sha256)
python3 "$work/admission.py" .. > "$work/recomputed.json"
cmp "$work/recomputed.json" analysis.json
```

The reducer checks input hashes and the two frozen silver byte totals, reports raw watcher rows in Stage A column order, and checks the independent memory and time sensitivities. Empty arms and pairs mean no attempts. Null metrics are unknown. Historical construction denominators include the failed verifier arm solely as a sensitivity. They cannot establish qualification.
