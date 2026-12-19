# Qualification evidence archive

This directory preserves local PostgreSQL 18.7 availability-qualification evidence that was present in the research checkout but not committed to its branch. The evidence includes passing, failed, partial, timed-out and retried attempts. Run directories and filenames are retained as collected. No run has been relabeled as a pass.

The source checkout contained 3,014 files totaling about 1.0 GiB before this archive copy. The checksum manifest covers all copied run files and is itself excluded from its own hashes. Verify with shasum -a 256 -c SHA256SUMS.local-archive from benchmarks/full-refresh-availability/results.

The original run results remain in their established results/<run-id>/ layout. Existing reports and summaries in benchmarks/full-refresh-availability explain workload, acceptance criteria, blockers and interpretation. In particular, preserve first-attempt failures in 1612-retry-20261209-a-attempt-1-insert-shadow, the failed 25M insert-only shadow arm in 20261208T113515Z-46602, and all other sibling run directories. A partial pgbench output is retained as partial evidence.

shadow-full-materialization/README.md preserves the prior local #1711 worker experiment report. The later draft head and its full direct-reader report remain on draft PR #1711. Generation-storage reports and repair logs remain on draft PR #1739. The standalone experiment/generation-lifecycle history was already preserved in /private/tmp/generation-lifecycle.bundle and is intentionally not duplicated here.

The local worktree commit 3b25bf55 is preserved as an email patch in benchmarks/local-worktree-preservation. The standalone Git bundle for experiment/generation-lifecycle is stored beside it with SHA-256 checksums. The patch retains the source change independently of the temporary worktree.

This is an evidence archive. It does not authorize new runs, qualify Shadow FULL, change production containment or defaults, or replace the active issue and PR records.
