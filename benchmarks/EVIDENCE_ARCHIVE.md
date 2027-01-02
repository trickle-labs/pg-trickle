# Benchmark and qualification evidence archive

The original generated files are preserved in the public, versioned GitHub
release [`evidence-1617-v1`](https://github.com/trickle-labs/pg-trickle/releases/tag/evidence-1617-v1).
The release assets are historical evidence snapshots, not new benchmark runs.
Keep the tag and assets available; publish corrections under a new versioned
tag. Check the pinned sizes and SHA-256 values below before using any archive.
The checked-in [manifest](EVIDENCE_MANIFEST.json) records each original path,
mode, size and SHA-256, plus provenance and retrieval instructions. The release
asset digests and manifest digest are also recorded in
[`SHA256SUMS.txt`](SHA256SUMS.txt).

| Archive | Source | Files / original bytes | Asset bytes | SHA-256 |
| --- | --- | ---: | ---: | --- |
| [Benchmark outputs](https://github.com/trickle-labs/pg-trickle/releases/download/evidence-1617-v1/benchmark-results-main-8eee31c6.tar.gz) | `8eee31c6c6e689d089891cc28158054236902314` | 713 / 99,104,675 | 48,436,944 | `e7bd5e6c2424744e65f8e90811dcad8b47bd6bd748eb9d87fd9bd29de77bbb7` |
| [Historical ARM64 S1 runs](https://github.com/trickle-labs/pg-trickle/releases/download/evidence-1617-v1/s1-historical-arm64-1191-main-8eee31c6.tar.gz) | `8eee31c6c6e689d089891cc28158054236902314` | 62 / 34,378,778 | 32,979,279 | `165c8a7e771f0e6fe28103e5bba3adacd2461c43d7e9254023570995953bd021` |
| [PR #1742 research evidence](https://github.com/trickle-labs/pg-trickle/releases/download/evidence-1617-v1/research-evidence-pr1742-2c058645.tar.gz) | PR head `2c058645c80c2ae66c28c06bcf985ef9cc5df543` | 3,020 / 1,107,967,776 | 870,150,343 | `5843736515b3ce9746333ba5a20d225101956f38d8170ad360cbd9732c8edade` |

Together the three archives preserve **3,795 files and 1,241,451,229 original
bytes** in 951,566,566 compressed bytes. The manifest is 1,124,193 bytes and
`SHA256SUMS.txt` is 413 bytes; all five release assets total 952,691,172 bytes.

The first archive contains raw pgvector and partition-retention outputs and
the v0.109.0 Criterion distributions. Reports and executable benchmark code
remain in Git. The `2026-11-08-main-merge-arm64` pgvector directory remains as
a required CI evidence-matrix input. Eight small partition-retention JSON files
remain as plan-analysis fixtures for `scripts/test_partition_retention_benchmark.py`.
Historical ARM64 results remain tied to
the exact source and image identities recorded in their original
`qualification.json` files; that concise baseline JSON also remains in Git.

The PR #1742 archive preserves all original Shadow FULL and generation-lifecycle
research files, including successful, failed, partial, timed-out and retried
experiments, original checksum manifests, the experimental patch, and the Git
bundle. It is linked to issues and PRs #1711, #1739 and #1742. The archive is
from the exact PR head and does not change that draft PR's status or disposition.

Restore and verify an archive with the checked-in retrieval tool. For example:

```sh
python3 scripts/fetch_evidence_archive.py \
  --manifest benchmarks/EVIDENCE_MANIFEST.json \
  --archive-id benchmark-results-v1 \
  --destination /tmp/pg-trickle-benchmark-evidence
```

The tool checks the HTTPS release URL, exact download size and archive digest,
archive identity and source revision, full file inventory and each file hash,
required provenance files, internal checksum manifests, and safe extraction
paths. The S1 CI consumer additionally checks the archived qualification
record against the retained Git baseline and runs the existing verifier on
the original logs and run tarball. A missing asset, unavailable host, partial
download, corrupted or substituted archive, provenance mismatch, or missing
required file fails closed.

The release assets are public and can be fetched without credentials. GitHub
release assets remain mutable by repository maintainers; the retention policy
for this evidence is to keep this versioned tag and its assets and never replace
or delete them. Integrity checks detect any replacement. Corrections must use
a new evidence tag so historical references remain stable.
