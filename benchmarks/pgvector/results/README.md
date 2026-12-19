# pgvector benchmark evidence

Per-run JSON, plans, logs, and compressed outputs from this directory are kept
in the [verified benchmark evidence archive](../../EVIDENCE_ARCHIVE.md). The
archive is the exact snapshot from source revision
`8eee31c6c6e689d089891cc28158054236902314`; relative output paths in retained
report READMEs refer to that snapshot. The concise reports, source helpers, and
the pinned `2026-11-08-main-merge-arm64` CI matrix remain in Git.

Restore the complete archived results with:

```sh
python3 scripts/fetch_evidence_archive.py \
  --manifest benchmarks/EVIDENCE_MANIFEST.json \
  --archive-id benchmark-results-v1 \
  --destination /tmp/pg-trickle-benchmark-evidence
```
