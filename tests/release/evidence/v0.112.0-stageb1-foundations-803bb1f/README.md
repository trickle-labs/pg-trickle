# Stage B1.0–B1.2 foundational evidence (partial)

## Candidate and scope

- Repository: `trickle-labs/pg-trickle`
- Examined base: `2e377eebfa3f510d3ffde0b08761b8f6b8f101f1` (includes merged PR #1884)
- PR: #1889, branch `feat/timescaledb-protected-trim-reconciliation`
- Previously reported live PR head before this change: `121f238773e546c3673cd7bb90b542da76379c52`; this tested runtime commit is its descendant and changes runtime/test source in `src/catalog.rs` and `tests/e2e_timescaledb_sql_tests.rs` only.
- Tested runtime and test source: `803bb1f0ef790fe0887531fdc8b603e5d5b70c1b`
- Test: `tests/e2e_timescaledb_sql_tests.rs::test_timescaledb_protected_trim_reconciliation`
- Package: PostgreSQL 18 development package, extension version 0.111.0, built with `pg18,e2e-unsafe-test-hooks`. The test hook invokes the actual reconciliation and refresh path. This is not a frozen release package.
- This is one focused installed-extension witness per architecture and TimescaleDB version. It is not complete B1.0–B1.2 qualification.

## Contract and proof boundary

The retained native source-driven contract treats a cutoff as the boundary for
source contributions to expire: the reference result is the supported query
over source rows whose typed time key is at or after the cutoff. External
source removal happens independently; pg_trickle does not initiate deletion.
For grouped results, the cutoff must coincide with a complete group boundary.
The fixture freezes an independent reference result before source removal and
compares the protected result with it. Ordinary current-source equality by
itself does not establish cutoff equivalence.

The cutoff is an explicit typed bound in this proof. PostgreSQL applies the
source type's comparison (`DATE`, naive `TIMESTAMP`, or absolute-instant
`TIMESTAMPTZ`); the latter is frozen with an explicit UTC offset in the
fixture. A moving expression such as `now()` is not part of the qualified
proof. Logical ranges are half-open `[lower, upper)`: rows at the cutoff remain
eligible, and a removed range whose upper bound equals the cutoff ends exactly
before those rows. The protected action must reread the typed cutoff with the
current membership, not reuse an advisory observation.

Protected FULL reconstruction is only a candidate for certification when the
source and dimension identities match, the per-consumer prior membership is
known and valid, the protected current membership and typed finite half-open
ranges are authoritative, the supported query and grouping identity match,
removed ranges form complete expired groups, no surviving range begins before
the cutoff, and capture/topology continuity is protected or recovered. The
cutoff must be re-read at the protected action boundary. This exact installed
evidence does not establish all of those obligations across every shape or
interleaving. Missing, malformed, stale, or incompatible metadata remains
unknown and cannot authorize certification.

The Stage A analyzer recognizes a direct raw time key or a supported
two-argument `time_bucket(constant interval, key)` shape, but this positive
installed witness proves only a one-source TIMESTAMPTZ query with one-hour
`time_bucket` and `count(*)`. DATE, naive TIMESTAMP, day buckets, alternate
aggregates, and local-time/DST-aware bucket shapes have not been installed
and compared to the independent oracle in this candidate. Structural
eligibility is not equivalent to B1 retention certification.

| Witness | Observed disposition |
|---|---|
| Exact complete-group removal fixture with prior consumer baseline | Protected result matched the independently frozen cutoff reference; this fixture only is positive evidence. |
| March 2 contribution remains in a live range with March 3 cutoff | FULL reconstruction retains the contribution while the independent cutoff reference excludes it. `ExpiredRangeRemains`; ordinary protected recovery, no retention certification. |
| Incomplete group proof | Ordinary protected recovery without retention certification. |
| Missing prior baseline | Ordinary protected recovery; absence is not treated as empty membership. |
| Post-removal live-source equality without cutoff reference | Insufficient proof of TRIM equivalence. |
| Other range, timezone/DST, query-shape, topology, or late-write cases | Not qualified by this focused witness; retain conservative rejection or ordinary recovery. |

Required semantic-case inventory for B1.0:

| Case | Evidence/disposition |
|---|---|
| One removed complete expired group | Installed positive fixture matches its independent cutoff oracle; this exact fixture only. |
| Multiple removed complete expired groups | Pure range proof covers unions; no installed exact-result witness in this candidate. Not qualified. |
| Surviving group starts at cutoff | March 3 cutoff reference keeps the boundary group in the installed witness. |
| Removed range ends at cutoff | Exact half-open boundary is exercised by the complete-group fixture; broader typed matrix remains outstanding. |
| Surviving expired range | Installed March 2/March 3 counterexample rejects certification as `ExpiredRangeRemains`. |
| Surviving range crosses cutoff | Not exercised in installed SQL; conservative non-certification required. |
| Non-aligned cutoff | Pure group proof rejects partial alignment; no installed matrix. |
| Partial-group removal | Pure proof rejects; installed incomplete-group path performs ordinary recovery without certification. |
| Removed range outside expected expiry interval | Not exercised; lifecycle recovery may proceed, but no TRIM certification is established. |
| Newly created historical chunk | A post-removal old-time insert is covered by ordinary maintenance only; it does not establish retention certification. |
| Late write into a surviving expired range | Not qualified; do not certify. |
| Empty source after complete removal | Pure no-member range proof exists; no installed empty-source exact-result case. |
| Missing prior baseline | Installed ordinary recovery does not infer prior empty membership. |
| Stale source/dimension/query identity | Pure identity checks reject mismatch; installed identity matrix remains incomplete. |
| Malformed/contradictory range metadata | Pure checks reject malformed and contradictory fixtures; installed corruption matrix remains incomplete. |
| Unsupported time dimension or grouping | Pure dimension/bucket rejection exists; full installed unsupported-shape matrix remains incomplete. |
| Physical storage change without logical removal | No retention expiry may be inferred; physical-only lifecycle witness is not in this candidate matrix. |

The pure decision tests support conservative disposition but do not replace
installed-extension evidence for the unqualified rows.

The `ExpiredRangeRemains` guard and March 2/March 3 counterexample are
preserved. A defect was found in the existing baseline transition: any
protected FULL reinitialization could promote a new TRIM baseline, including
one that had only ordinary recovery evidence. The candidate now updates the
retention-specific baseline only when protected evidence is `qualified`.
The installed regression snapshots the baseline on both sides of the
counterexample recovery and asserts that it is unchanged. The ordinary result
and frontier may still recover under their existing contract; that recovery
does not become retention certification.

## Deterministic lock witness

The exercised protocol obtains source-root ACCESS SHARE, parent-first source
root/descendant SHARE UPDATE EXCLUSIVE topology locks, then FOR SHARE locks on
capture-function rows. The test observes the protected action transaction
holding the relevant locks through commit. In independent sessions it observes
an INSERT waiting for RowExclusiveLock and `drop_chunks()` waiting for
AccessExclusiveLock on a logical chunk; after protected commit, the INSERT
completes and its CDC row is present, and `drop_chunks()` completes. The test
uses bounded state observation rather than a sleep-only ordering claim.

This proves those two observed interleavings only. It does not prove direct
child attach/reattach, split/merge/replacement, compression/decompression,
autonomous policy jobs, capture-function replacement or shadowing, competing
consumers, all DML shapes, all three requested execution windows, lock-order
deadlock freedom, cancellation/timeout cleanup, or protection against every
catalog snapshot/isolation interaction. Those are B1.1 blockers.

Required concurrency-case inventory for B1.1:

| Operation/window | Observed disposition |
|---|---|
| A: `drop_chunks()` after candidate/advisory observation, before protected action | It completed before authoritative action; protected execution reread current topology and reconciled it. |
| B: source INSERT after protected revalidation, before transaction commit | It waited on the held relation lock, resumed after commit, and wrote one CDC row. |
| C: `drop_chunks()` after protected result/reference evaluation, before commit | It waited on the pending AccessExclusive relation lock and resumed after commit. |
| Logical chunk removal | Executed `drop_chunks()`; observed wait in the protected transaction. |
| Populated attachment or reattachment | The current-head ordinary lifecycle suite passes the populated-attach witness on PostgreSQL 18.7 / TimescaleDB 2.32.3 on both architectures; no B1 protected-action interleaving is established. |
| Supported replacement, split, or merge | The current-head ordinary lifecycle suite passes the split/merge/replacement witness on 2.32.3 on both architectures; no B1 protected-action interleaving is established. |
| Ordinary first-write rollover | Current-head ordinary rollover witnesses pass on 2.32.3 on both architectures; this does not authorize retention certification. |
| Late historical chunk creation | Ordinary post-removal write is tested; a concurrent topology-creation interleaving inside the B1 protection windows is not. |
| Compression/decompression or columnstore conversion | Current-head ordinary conversion/policy witnesses pass on 2.32.3 on both architectures; no B1 protected-action continuity proof is established. |
| Autonomous retention or columnstore policy | Current-head exact-package witness confirms both jobs ran autonomously and succeeded on 2.32.3 on both architectures; no deterministic interleaving with B1 protected action is established. |
| Capture-function replacement, attributes, shadowing, trigger rebuild | Current-head ordinary function-replacement witness passes on 2.32.3 on both architectures; no B1-specific action-window proof is established. |
| Concurrent second consumer refresh or lagging-consumer refresh | Current-head autonomous-policy evidence observes different consumer frontiers and pending CDC preserved for the slow consumer; simultaneous B1 refresh lock ordering and exact cleanup ownership remain unqualified. |
| Concurrent insert | One insert is observed waiting then committing with CDC. |
| Concurrent update/delete or writes into a surviving expired range | Not run. |
| Unsupported isolation, lock timeout, cancellation, opposing lock order | Not run in this matrix. |

The lock fixture asserts current lock modes and target relations with bounded
activity/lock-state polling; it is not a test of unlisted operations.

## Transactional observations and gaps

The existing focused fixture covers separate consumer baselines, a prior and
missing baseline, independent cutoff comparisons, full transaction rollback
of protected result/frontier work, and subsequent differential maintenance.
The new regression additionally verifies no retention-baseline promotion for
the `ExpiredRangeRemains` recovery. This is not a complete shared-CDC ownership
or failure-injection qualification. Exact CDC row ownership and cleanup with a
lagging consumer, refresh order reversal, savepoint rollback, injected failures
at each internal boundary, cancellation, and downstream rollback/catch-up are
not all established by these runs. Those are B1.2 blockers.

Required transactional-case inventory for B1.2:

| Invariant/case | Observed disposition |
|---|---|
| Two independent consumer frontiers/baselines | Existing fixture observes different consumer baselines/frontiers and one consumer's refresh does not advance the other. |
| Consumer refresh order reversed | Not run. |
| Shared CDC changes still required by lagging consumer | Current-head autonomous-policy artifact reports pending CDC preserved for the slow consumer; no exact change-identity cleanup assertion in this candidate. |
| Shared cleanup after all consumers safely advance | Not qualified. |
| Failure after advisory observation/protection/revalidation | No failure hooks at these boundaries; not run. |
| Failure during protected reconstruction or after result changes | Existing full transaction rollback witness leaves result/frontier unchanged; not a systematic injected-failure matrix. |
| Failure before frontier finalization/around CDC cleanup/baseline promotion | Not injected. Counterexample separately asserts retention baseline is not promoted. |
| Savepoint rollback | Not run. |
| Full transaction rollback and retry | Full rollback witness passes; a subsequent ordinary maintenance call is exercised. |
| Consumer refresh rollback while another consumer remains active | Not run. |
| Downstream stream table result/frontier | Not run in this retention-specific fixture. |
| Independent session verification of all result/frontier/CDC/baseline/configuration state after rollback | Result/frontier and retention baseline are checked; complete state comparison is not present. |

## Installed-extension matrix

Each row ran one selected test, zero retries, zero failures; 13 sibling tests
in the binary were filtered out. PostgreSQL was 18.7.

| Architecture | TimescaleDB | Result | Nextest run ID | Task image ID |
|---|---:|---:|---|---|
| ARM64 | 2.31.2 | 1 passed | `d6f550a4-4eb5-4f6e-8de8-673be71a3c8e` | `sha256:62acac7bb5ddbe67d0f0c0125888884df6a15434dc2782d43f8ef69d10f86498` |
| ARM64 | 2.32.1 | 1 passed | `2792c361-04cd-4893-9134-b96cf4b82da4` | `sha256:8cd0a7490ff2de59951a49d075583e67b48236af5c4f3046d85b694a8ed6381a` |
| ARM64 | 2.32.3 | 1 passed | `d4482241-abf8-4eda-b1ac-6a7195566922` | `sha256:b93df8ca62ad77fad4f847a5a7e91a05c615220bb4428c637267efbb9b378d25` |
| AMD64 | 2.31.2 | 1 passed | `2655b82e-b4cc-42c6-b107-d47b5c37430a` | `sha256:2d6e8900e1a91c963e00d35d28fbf44e5ee8a260fce64c7593b7120f38bd0496` |
| AMD64 | 2.32.1 | 1 passed | `441b34dc-cef9-4ca2-9c79-4c78e28e472d` | `sha256:1399536af34ccfe848011101faa6f0d621cd49704cda5459765d2b35bcd6af5b` |
| AMD64 | 2.32.3 | 1 passed | `3579be50-9467-4faa-933d-4b7349b5fe68` | `sha256:83ce249c596ec914712e55824f43396bf5d552728839c72705e18b96f1309f39` |

Pinned upstream TimescaleDB image digests, build logs, installed-library and
SQL hashes, task-owned image build logs, test command output, and nextest IDs
are retained in this directory. Installed-library SHA-256 was
`a0612a075179c5ea012afc1bd0cb35142bbd2fcc4bb36ea1434aa1d59796035d` on
ARM64 and `0c2fe41ac9e905879ec3305cfe0f476c8f953df60920c6b46d7200f9a1da0b32`
on AMD64. Installed SQL SHA-256 was
`b30bf713b17a2a2be206a089832d9a96a13adc9f2adc006b7dd5d83da9ffd358` on ARM64
and `94128bfbfd0194985f7a0fa8285d7ed77aeec72aed620729bbd03602d739cddc` on
AMD64. The Docker daemon was linux/arm64, so AMD64 package construction ran
under emulation. No shared builder tag was overwritten.

Upstream image index digests were: 2.31.2
`sha256:e3777b7d120cd448606f32b3e1fd020d9931c32f7a63f3d3dff51cb560b61d6e`,
2.32.1
`sha256:8168160432bbbbf89aa6147bb8cf3a6bdb292dad939b22927a60327bb6b067b2`,
and 2.32.3
`sha256:cc6bd9c12357c7434219f0be607d7731fe19a68e529d1d97ac58077505ab1067`.
The task-owned builder aliases were `pg_trickle_builder:b1-803bb1f-arm64`
(`sha256:bc87f063e58bfaed14f1164f9dbf2e5714bf5b30ab08dc5fd6a673d9e217a5b0`)
and `pg_trickle_builder:b1-803bb1f-amd64`
(`sha256:bcd955f0be91920f9080d1efc4399dc5376341fd1db0fa175a96544545d5fd92`).

The six test invocations used this exact command shape, with the task-owned
image, platform and matching log path from the matrix row:

```sh
env PGS_E2E_IMAGE=pg_trickle_e2e_timescaledb:b1-803bb1f-<arch>-<version> \
  PGS_E2E_PLATFORM=linux/<arch> \
  PATH=/Users/grove/.local/bin:/opt/homebrew/bin:/Users/grove/.cargo/bin:$PATH \
  cargo nextest run --no-capture --features pg18,e2e-unsafe-test-hooks \
  --test e2e_timescaledb_sql_tests --run-ignored all \
  -E 'test(test_timescaledb_protected_trim_reconciliation)' \
  --retries 0 --no-fail-fast > <matching-log-path> 2>&1
```

## Adjacent current-head compatibility evidence

After the six test-hook runs, hosted current-head Tier A run
[`52472738157`](https://github.com/trickle-labs/pg-trickle/actions/runs/52472738157)
qualified the exact default-release packages built from PR head
`aedb884da3dc12e971fd725e91b3a580158dd374`. It passed 31/31 selected cases on
PostgreSQL 18.7 / TimescaleDB 2.32.3 on AMD64 and 31/31 on ARM64, plus 6/6
native PostgreSQL 18.7 controls on each architecture: 74/74 total, zero
failures, skips, exclusions or retries. The workflow command set `--retries
0`; qualification JSON has empty `excluded_cases`. It is current-candidate
compatibility evidence, not proof of the missing B1-specific interleavings.

The exact-release installed library SHA-256 values were
`a9b984198db1d05a9e2c9e3e7bc3328ae3167cee6bb5371e4b6530056c67b2de` on
AMD64 and `6a495228a2bc49a3db3ab0611706f2beadc2642ac3c7bdcdae0324ffedd14b40`
on ARM64. The AMD64 and ARM64 package payload digests were respectively
`1d2c2057c909cb17f9598c1e7ddaefac279697caad984d023dd32f8be1703b43` and
`1b1fa2334780d55c9b32fbe17e2a5b31e647871461d66362808e387569b5454b`. The
TimescaleDB image IDs were
`sha256:e0282c33b967a0e97ae9c3e7ce2e7dfccc34cf29cedd51de20818805ecf33b72`
(AMD64) and
`sha256:94015689edbba86c9c1d7e853d5afbc56c7d14e3092530b3b88b870a8d602db6`
(ARM64). The native image IDs were
`sha256:f1b511da84528daa2cf5c66612277b0b12badd3181f8865d9cc9d1043692fa9a`
(AMD64) and
`sha256:823ce4c133ede56c6018ef7400c29d059099ae4d34f06c219494605766e146ad`
(ARM64). The workflow artifacts retain each qualification and installation
attestation, including container IDs and per-case output.

This suite includes ordinary lifecycle cases for populated attach,
split/merge/replacement, rollover, columnstore conversion, capture-function
replacement and autonomous retention/columnstore policies. The autonomous
policy artifact records `scheduler_invocation=autonomous`,
`manual_run_job_called=false`, both job statuses `Success`, consumers at
different frontiers, and `pending_cdc_preserved_for_slow_consumer=true`. These
are useful existing lifecycle and CDC observations, but they do not show those
operations interleaving with Stage B1 protected action-boundary revalidation
or prove shared-buffer cleanup by exact change identity.

Native PostgreSQL 18.7 controls are not part of this six-row focused matrix.
The existing PR check `postgres-pg18.7-no-timescaledb (arm64)` passed in run
`52418351814`; the relevant native retention controls also remain bounded by
their own revision-specific evidence. Do not interpret that single PR check
as the full native B1 matrix.

## Other validation and preserved failures

On this source revision:

- `just fmt`: passed.
- `just lint`: exit 0; clippy passed. Five unused-parameter warnings from installed PostgreSQL 18 headers remain, so the repository's zero-warning requirement is unresolved.
- `just test-unit`: 2,873 passed on host rerun; the sandbox attempt's five metrics-server bind tests failed with `PermissionDenied` before the host rerun.
- `just test-dvm`: 100 passed, zero skipped.
- `just test-integration`: 155 passed, zero skipped.
- Python scripts: host rerun with Python 3.12 passed 676, one intentional skip. Earlier Python 3.9 and sandbox attempts failed due interpreter/subprocess sandbox constraints; those attempts are preserved as failed attempts, not passes.
- `python3 scripts/ci_pr_suite.py --list`: passed, 104 binaries listed.
- `just check-docs-drift`: passed before this evidence/doc update; rerun after docs changes.
- `git diff --check`: passed before this evidence/doc update.

The earlier manual full CI run `52411838577` ended in a real test failure in
`Upgrade E2E (0.108.3 → 0.111.0)`: `test_upgrade_preserves_existing_vector_expression_index`
observed a changed filenode/index identity. It passed 33 tests, failed 1, and
did not run 13 after fail-fast. This is preserved as an unresolved unrelated
ANN/vector upgrade qualification issue, not infrastructure. The current
native PostgreSQL ARM64 PR check is no longer pending; it passed as cited
above.

## Acceptance status and handoff

| Work package | Status | Evidence | Remaining blockers |
|---|---|---|---|
| B1.0 | Partial | Independent cutoff fixture on all six installed configurations; counterexample retained; retention baseline no longer advances on unqualified ordinary recovery. | Full typed boundary/DST and semantic matrix, metadata corruption matrix, and general sufficient-condition proof are incomplete. |
| B1.1 | Partial | Real-path INSERT and `drop_chunks()` lock interleavings on six installed configurations. | Required lifecycle/policy/function/consumer matrix, three execution windows, snapshot/isolation edges, timeout/cancel and deadlock coverage remain. |
| B1.2 | Partial | B1.2a exact shared-CDC ownership, protected baseline/frontier isolation, ten injected failure boundaries, savepoint/full rollback, timeout/cancel and D1–D5 downstream assertions. Six PostgreSQL 18.7 / TimescaleDB installed-extension combinations passed the integrated witness. The bounded native controls passed on AMD64 and ARM64; details are in the [B1.2a results](../v0.112.0-b1.2a/RESULTS.md). | Protected reconciliation for canonical A advanced / B lagging; reversed protected-consumer order; lagging-first protected recovery; `ExpiredRangeRemains` paired with another consumer's valid baseline; independent maintenance during an aborted peer reconciliation; and per-failure committed retry plus subsequent maintenance remain. |

An independent read-only agent reviewed the B1.2a CDC ownership oracle,
frontier and baseline isolation, transaction boundaries, cleanup eligibility,
failure-hook placement, savepoints, timeout/cancellation and downstream state.
It found no production correctness defect in the inspected paths and listed
the remaining B1.2 evidence gaps in the linked results record. The review did
not execute the witnesses and is not GitHub PR review approval. B1.2 remains
Partial; Stage B1.3–B1.6 remain separate, Stage B2 is blocked, and PR #1889
must remain draft. Public hypertable TRIM, RETAIN, historical reconstruction,
automatic delete-with-source, and managed source removal remain disabled.
