# Shadow FULL catch-up and publication follow-up

Date: 2026-12-17

Branch: `codex/1561-phase4-availability-harness`

Candidate: `af9c9bb0a86c4d87e68840bf1603dc6f77d702a1`
E2E image: `pg_trickle_e2e:1711-publication-phase-timing`, `linux/amd64`, image ID `sha256:c8b525200df38e5eca5e83e8aa6ebaf24a98639e851c050741f5bf557f946cfa` (built from the candidate's source tree with PostgreSQL 18.7).

This bounded follow-up closes the cutover lock-retry diagnosis, measures publication copy separately from the lock window, and records why further small catch-up changes are unlikely to solve the remaining throughput gap. It does not change publication semantics, the fixed cutover deadline, production defaults, qualification limits, or experimental dispatch defaults.

## Hosted CI diagnosis

Workflow run [49921219895](https://github.com/trickle-labs/pg-trickle/actions/runs/49921219895) failed on `8dcaaba46a8630d9f0d19f1a541667c62a8ab575` in **Release evidence runtime controls**. The published-source upgrade comparison reported only these two missing dev-package entries:

```text
$.extension_membership.function pgtrickle._shadow_max_pin_buffer_bytes()
$.routines.pgtrickle._shadow_max_pin_buffer_bytes()
```

The branch-built development package included an internal qualification probe that the published `v0.109.0` archive intentionally omitted. This was a package-surface parity mismatch, not a runtime upgrade or migration failure. Commit `c346df9f0cbaec4db53a57072b5ea4a460c1ab80` added a narrowly version-gated allowance for that exact probe when comparing with the published `v0.109.0` archive; other catalog differences remain errors. The host Bash package-upgrade script passed with the exception, and the full script suite passed on Python 3.14.

Upstream has since merged PR #1721 in `origin/main` at `f26826e2` (current fetched main: `ae02b99e686ecca1ed50b1ac6019e4d614b90fa6`). That release-containment change makes `shadow_full_execution_contained()` true and rejects Shadow FULL execution in the shipping branch. It also removes the qualification-only probe. The draft branch has not been reconciled across this deliberate containment boundary: applying main makes the candidate Shadow FULL runtime unavailable, while removing the gate would violate upstream's release safety fix. This remains an integration blocker and must be resolved by the maintainers before merge. The draft stays open.

## Catch-up cost and disposition

The reproducible actual-topology results remain in [the direct-append worker report](README.md). They used the 61-column, two-source `UNION ALL` topology, 200,000 starting rows, 100,000 CDC images per round, the engine row-ID index and all four reporting indexes, `work_mem=4MB`, two matched repetitions, and one worker at a time.

| Window | General round | Specialized round | Round change | Stage / classification / specialized apply |
|---|---:|---:|---:|---|
| 100K inserts | 5,702 ms | 5,224 ms | -8.4% | 2,692 ms / 292 ms / 2,186 ms |
| 99,999 inserts + 1 delete | 5,748 ms | 5,524 ms | -3.9% | 2,686 ms / 488 ms / 2,246 ms |
| Sparse mixed | 6,271 ms | 5,678 ms | -9.5% | 2,689 ms / 542 ms / 2,321 ms |
| Dense mixed | 6,534 ms | general fallback | no specialization | 2,226 ms staging; no specialized dispatch |

The specialized path removes weighted-delta materialization for the eligible identities, reducing executor temporary-file writes from 133.3 MB to 53.4 MB in the insert window and leaving only a 1-row, 16 KB DVM delta in the one-delete case. It does not remove the common writer-fenced CDC stage: that full-width staged relation is about 34.6 MB for 100K images and staging takes 2.64–2.69 seconds. The staged row values are required by the accepted computed projections and exact output semantics. The classifier uses narrow source OID, row ID, action-count and insert-only data, but still reads 144.7–149.9 MB of temporary-relation pages for sparse windows; these are relation-page reads, not executor spill bytes or proof that every payload was detoasted.

On the five-index topology, the specialized INSERT's measured application phase is 2.19–2.32 seconds, compared with about 1.01 seconds for the general-path shadow application. Both maintain the required indexes; the specialized phase includes its direct full-width INSERT and index maintenance. No evidence isolated the extra elapsed time to index maintenance alone, and the two paths do different application work. The materialization savings still make the complete insert-heavy round 4–10% faster. Dense mixed changes correctly fall back. The earlier 47% WAL observation is not worker-attributable: `pg_stat_get_backend_wal(worker_pid)` returned no numeric row, and LSN differences include all database activity.

The 20K-row simplified fixture's larger speedup is not evidence for the 25M-scale target. On the actual topology, required full-window staging dominates and direct application is not cheaper. No further catch-up implementation was justified in this increment. A meaningful next throughput gain needs a reviewed change to the shared CDC staging/identity representation or to indexed apply; another weighting, conflict-check, or INSERT variation is not supported by these measurements. The existing sparse paths remain explicitly default-off.

## Cutover retry and reader availability

`LOCK TABLE` is issued through SPI. A `lock_timeout` failure can arrive as a normal `Spi::Error`, while the prior cutover loop retried only errors raised through the PostgreSQL exception/unwind path. Commit `48779bb` fixes that path by classifying retryable lock-timeout/deadlock SPI errors, retrying with the existing jitter only until the existing absolute deadline, and returning `SHADOW_CUTOVER_TIMEOUT` afterward. `shadow_transaction` aborts each failed attempt before retry, so publication INSERTs, renames, catalog writes, and frontier changes from the failed attempt roll back together. The fixed settings were verified in the installed test: 25 ms lock wait and 10,000 ms cutover deadline.

The minimum-payload probe used an empty signed diff, active readers and source writers. In the final timing-instrumented run, the cutover completed with exact parent and downstream oracles. It observed 70 successful reads, zero read errors/empty results, 17 source writes with zero errors, 3.44 ms reader p95 (24.84 ms max), 3.73 ms measured live-lock acquisition, 28.78 ms exclusive-lock hold, and 1.69 ms commit. The entire cutover phase was 52.25 ms. Timing variation across repetitions is expected for the small lock and commit intervals.

A separate long-reader case retained `AccessShareLock` while a second empty-diff cutover retried. It recorded 202 retry bursts and 1,108 samples of a pending `AccessExclusiveLock`; five new reads completed before the lock was released. Across the probe there were 841 successful reads and 505 successful source writes, with no errors. Reader latency rose to p95 27.25 ms and max 35.89 ms. The worker returned `SHADOW_CUTOVER_TIMEOUT` at the unchanged deadline; terminal observation was 11.456 seconds after stage release, including worker cleanup and test polling. Releasing the reader allowed a successful retry, and exact parent/downstream comparisons passed.

Thus the rename protocol has a small but nonzero empty-payload floor (about 29 ms lock hold in this run) and continues to serve new readers and source writers in this fixture, but it cannot guarantee cutover completion under a retained reader. Repeated short lock attempts also cause measurable reader latency spikes. The current protocol does not satisfy a contract that requires both uninterrupted low-latency reads and a guaranteed cutover deadline despite continuously overlapping long readers. The test does not define or claim a general reader-latency SLO.

The measured lock-held work was split further:

| Bounded publication case | Copy before live lock | Live lock acquire | Exclusive hold | Relation rename/owner swap | Catalog/frontier/history publication | Commit | Total cutover phase |
|---|---:|---:|---:|---:|---:|---:|---:|
| Empty diff, reader/writer probe | 0.325 ms | 3.731 ms | 28.783 ms | 3.406 ms | 18.575 ms | 1.688 ms | 52.253 ms |
| 2K signed images, 128 B payload | 8.005 ms median | 24–25 µs | 26.65–27.54 ms | 3.11–4.35 ms | 16.74–17.00 ms | 2.03–2.06 ms | 53.995–55.494 ms |
| 2K signed images, 1 KiB payload | 10.505 ms median | 28 µs | 26.78–28.23 ms | 3.14–4.17 ms | 17.07–17.30 ms | 2.94–2.95 ms | 60.655–61.977 ms |
| 20K signed images, 1 KiB payload | 105.229 ms median | 27–30 µs | 26.38–26.68 ms | 2.82–3.10 ms | 16.93–17.55 ms | 3.21–4.26 ms | 137.196–166.670 ms |

The copy matrix uses a 10K-row parent and deferred downstream fixture; each nonempty case was repeated twice. Publication-copy time is the synchronous INSERT into the existing downstream change buffer and ends before requesting `AccessExclusiveLock` on the live stream. Staged relation sizes were 434,176 B for 2K/128 B, 1.40–2.38 MB for 2K/1 KiB, and 14.66–23.45 MB for 20K/1 KiB. Payloads use nonrepeating values to limit unrealistic compression. Relation sizes vary with PostgreSQL page and TOAST layout. The rename phase changes owner/index/table names; it does not rewrite heap storage. Catalog publication includes stream frontier/metadata, dependency edges and refresh-history/cost evidence updates. These phase timers are diagnostic and remain inside the existing transaction.

The corresponding cluster-wide WAL LSN deltas were 33,640–41,440 B for empty diffs, 912,296–928,752 B for 2K/128 B, 1,827,216–2,722,536 B for 2K/1 KiB, and 18,884,416–27,407,216 B for 20K/1 KiB. They include all database activity and cannot be attributed to this worker. The synchronous copy is measurable and grows with the bounded payload, but it is outside the exclusive-lock hold and the lock hold remained about 26–28 ms across the nonempty sizes. The current consumer contract stores signed images in `changes_pgt_<id>` and each consumer advances its own frontier; eliminating this copy without changing observable semantics requires consumers to read immutable committed segments through an atomic manifest (or equivalent), with retention based on every consumer frontier and crash/cancel cleanup. That is a distinct change-log storage architecture, not a change to the existing INSERT statement.

## Recommended next publication increment

Keep the existing rename path as the fallback and keep signed-image copying separate from reader-lock design. The smallest next architecture to review is a **stable-OID MVCC publication proof of concept**: preserve the live relation OID, apply the exact row-identity diff to that relation in one transaction, append the same signed images to the existing shared buffer, and advance metadata/frontier atomically. Ordinary readers would continue to use MVCC snapshots instead of waiting behind a relation-level `AccessExclusiveLock`; existing per-consumer frontiers and retention rules could remain unchanged. The proof must cover duplicate row IDs/multiplicity, representation-sensitive values, exact downstream signed images, concurrent source CDC, snapshot visibility, statement triggers, cancellation, crash recovery, and bounded transaction/WAL cost. It must retain rename fallback for shapes that cannot be mechanically proven safe.

Immutable signed segments are the stronger later option for removing the copy, but require segment-aware consumers, atomic manifest visibility, independent consumer offsets, and safe segment reclamation. By itself, it does not solve the live-table rename lock. Stable-OID MVCC has its own write-amplification and WAL risk, so this report recommends only an architecture review and bounded prototype; it does not authorize or implement a broad publication redesign.

## Reproduction and validation

The timing image above was rebuilt from the source tree that became candidate `af9c9bb0a86c4d87e68840bf1603dc6f77d702a1`. Exact focused installed-extension commands:

```sh
PGS_E2E_IMAGE=pg_trickle_e2e:1711-publication-phase-timing \
  scripts/run_e2e_tests.sh --test e2e_shadow_full_tests \
  test_shadow_cutover_reader_availability_and_deadline_under_overlap \
  --retries 0 --no-fail-fast --no-capture

PGS_E2E_IMAGE=pg_trickle_e2e:1711-publication-phase-timing \
  scripts/run_e2e_tests.sh --test e2e_shadow_full_tests \
  test_shadow_publication_copy_cost_by_bounded_signed_image_size \
  --retries 0 --no-fail-fast --no-capture
```

Both passed (one test each; 33 sibling tests filtered). The exact parent and downstream oracles passed in every measured cutover. Local checks on the candidate: `just fmt` passed; `PATH=/opt/homebrew/bin:$PATH just lint` passed with zero warnings; `just test-unit` passed 2,835/2,835; `/opt/homebrew/bin/python3.14 -m unittest discover -s scripts -p 'test_*.py'` passed 410 tests with 1 skipped; `python3 scripts/ci_pr_suite.py --list` passed. The Python suite's first sandboxed attempt failed because the sandbox denied `ps` and `/dev/fd`; the host rerun passed without source changes.

The retry/timing changes received self-review and focused installed-extension coverage, not a new independent review. After pushing `462be8ea31eed55951e67474593afde211fb3ca6`, GitHub still showed an empty `statusCheckRollup` and `gh pr checks 1711` reported no checks, including after a 30-second wait. I did not manually dispatch `ci.yml`: its workflow-dispatch path selects the full runtime, shipping, published-upgrade, and Windows matrix, which exceeds the scope of this bounded follow-up. The PR remains draft and is not hosted-check or qualification evidence. No 25M run was performed. #1561 and #1612 remain open and unqualified.
