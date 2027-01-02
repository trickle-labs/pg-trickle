# v0.112.0 merge-group failure investigation: #2036 / #2047

Evidence captured 2027-01-02. This ledger retains the first failing attempts. Later passing runs do not replace them. `original-runs/` contains run and job metadata, compressed full workflow logs where retrieved, relevant test reports, package provenance, and the latest F1/F3 raw job logs. `local-witnesses/` contains every repeated focused run and the package provenance used for installed-extension checks.

## Starting state and queue

| Item | Verified state |
|---|---|
| `origin/main` | `42615925dbfda4be900e9555f1f419c8f90af634`, tree `bbbf6e42501f33271190d670ddc065b48adbc12a`, parent `6320486ee89ffcce41d812652fe4c14e083590a0` |
| #2036 | Open draft, base `main`, head `f5710a216ca69c45ae4b83898503f85a532b19d6`; branch `grove/1957-graph-idle-proof` |
| #2047 | Open draft, base `main`, head `0aba089b922e6c90ff52d7bcdaae5876d093059c`; branch `test/1931-ordered-receipt-witnesses` |
| #2019 prerequisite | Open draft on `main`; F4 source correction commit `6dc7a63ad1df2782573ba56be396483e3fbfd72a`, reconciled with current main by merge commit `56f3147f00121db815c4e0e7457eed6d277862bd`; later commits on `perf/1875-full-history-lookup` contain only this evidence ledger. |
| #2068 / #2069 F2 correction | #2068 merged at `42615925dbfda4be900e9555f1f419c8f90af634`; rollback witness is in open draft follow-up #2069, head `ffc70f8c60f520e072e81d90f38900c009bae427`, based on current main. |
| #2033 | Merged at `6320486ee89ffcce41d812652fe4c14e083590a0`; its integrated CI run `53234074651` and pgvector verdict `53234074521` passed |

Historical candidate #2025 alone: `bfcab96048a52f888e6399234dc5bc8439531029`, tree `da8784c33c672b242180345c8f33b17125974d5b`, parent `6320486ee89ffcce41d812652fe4c14e083590a0`. Its pgvector verdict `53269114030` passed. CI run `53269114215` failed `test_dvm1_case_in_list_mutable_full_fallback` in Light E2E shard 2 and Sensitive E2E shard 1 with SQL syntax error near `NO` at line 1236. At the latest inspection, #2025 is an open draft and no PR appears in `is:queued`; this historical semantic failure was left untouched and is not a current queue entry. The mandatory queue has no active candidate to qualify at this snapshot.

## Candidate ancestry and comparison

These are synthetic one-parent merge-group commits, not PR head SHAs. Full source identities are recorded below.

| Candidate | Tree | Parent | Run | Observation |
|---|---|---|---|---|
| Historical base `fb99e5d6e9ff5dde4c9649ec54f90004785e6a84` | `b9cb29db286fa26c5b4aae1a316ee6140cad32c1` | `7d4c9bfa…` | — | Reported base; no separate clean-base merge-group candidate existed. |
| #2019 alone `2f8a4df4e87e6ad7f725a88c7ad8c56dfd18b033` | `8e3b0880fff02accc184ee770021b7f0578b6772` | `fb99e5d6…` | `53221451120` | F1 passed in the full Sensitive E2E suite; F4 missing archive index. |
| #2019 then #2036 prefix `7c9d638549304aa74b97a5d01fe51463f312e09c` | `ff5fbd10f1dbee5ebedf19f81bafdf9981065a23` | `2f8a4df4…` | — | Preceded the earlier #2047 candidate. |
| Earlier #2047 candidate `adaf593e569293a2c1020270740392a768b09e90` | `4e4b5631174192c27f9f6d3ce3ba8e9d3eaf6c46` | `7c9d6385…` | `53224266212` | F4; includes preceding #2019 and #2036. There was no historical-base + #2047-alone candidate. |
| #2036 alone `1fb9227e2200b2d1e4162592a78510c9dc59b402` | `b501a17560ecac38ef47c786864b903dfa756557` | `fb99e5d6…` | `53225368595` | F1. |
| #2036 then #2047 `1db99e832da897025a6ed2986788c5f89c7e8b79` | `54cc899c934602a0ff238100f1e4710d688e2457` | `1fb9227e…` | `53225370408` | F1, F2, and F3. |
| #2036 on current main `d9bf6dc41abfcdcb13aeaed84a7c74f3e38737bf` | `0607988d4d64fef4bead3dcf420ed0df0d5efeab` | `6320486e…` | `53246143082` | F1. |
| #2036 then #2047 on current main `df6a88665551245a2dfdd32849735ebdf834b342` | `2e6b16ef4bac131ae9a6e4adb40c6109cef08d39` | `d9bf6dc4…` | `53246512601` | F1 and F3. |
| #2047 alone on current main `62ffd67724963cb00cc6a4e58eaf0ffe533e2494` | `5c6b48a87acab3ccc60dc1b715a09e42d4eb57a0` | `6320486e…` | `53250898991` | F1 passed in the full Sensitive E2E suite; F3 failed. |
| #2019 on current main `f4a45fb1464e2f69cdcbeff79271843122ea07c6` | `16e6b3c78288790f9ef8ab9d616cfda88e5e553e` | `6320486e…` | `53258602254` | Historical catalog correction candidate. |
| Latest #2036 failing candidate `f88b6f50f63f3ac2053573822992d9ff2d1ce132` | `0607988d4d64fef4bead3dcf420ed0df0d5efeab` | `6320486e…` | `53264658505` | F1 again; latest raw job evidence is retained. |
| Current queue snapshot #2025 `bfcab96048a52f888e6399234dc5bc8439531029` | `da8784c33c672b242180345c8f33b17125974d5b` | `6320486e…` | `53269114030`, `53269114215` | Unrelated current queue blocker described above. |

The current-main + #2047-alone F1 witness passed in hosted run `53250898991` and five times locally on AMD64. Historical-base + #2019 (whose only relevant change is archive index DDL) also passed F1 in hosted run `53221451120`. #2036-alone fails the old expected strategy assertion; adding #2047 does not create that failure. A standalone historical-base F1 execution and a synthetic historical-base + #2047-alone candidate were not produced; neither was present in the original queue history. The exact historical and current integrated failing candidates plus these controls identify the reported failures without attributing a candidate failure to its last PR by position alone.

## Fixed failure inventory

| ID | Original evidence and exact observation | Cause and owner | Disposition |
|---|---|---|---|
| F1 | Runs `53225368595`, `53225370408`, `53246143082`, `53246512601`, and `53264658505`; Sensitive E2E test body executed. The test expected `explicit_dml_reconciled`; committed refresh history was `explicit_dml_exact_join` and `graph_join_verified`. | #2036 changes post-idle EXACT behavior so verified joins remain usable. The test's strategy oracle was stale. No evidence of an unsafe overlap or missing lock; no runtime lock change is needed. | #2036 corrects the strategy oracle and adds an observable blocker/waiter witness. Conflicting refresh, commit, rollback, cancellation, independent graph, history, frontier, and result assertions remain. |
| F2 | Run `53225370408`; the test failed before its restart step with observed `("armed", 2)` and expected `("armed", 1)`. The scheduler's 20-second schedule allowed two valid observations during the fixture window. | Test fixture timing race, not loss or misinterpretation of durable state. #2068 owns the timing correction; follow-up #2069 adds explicit aborted-update coverage. | #2068 uses a one-hour schedule and explicitly backdates a due observation, pauses between batches, and verifies a committed streak across a restart of the same PostgreSQL data directory. #2069 head `ffc70f8c60f520e072e81d90f38900c009bae427` proves a failed streak UPDATE is rolled back before a successful single-count retry. |
| F3 | Run `53250898991` (#2047 alone on current main), Sensitive E2E and checked-LSN runtime evidence. At limit 100, position 53 returned `pgtrickle:non-source:975:54`; the earlier candidate reported XID 957. Durable non-source receipt payloads are intentionally redacted. | Oracle expected raw journal payload for a non-source receipt. Receipt classification, sequence, and transaction membership were not shown to be wrong. #2047 owns the test correction. | #2047 asserts the exact 106 receipt sequence (BEGIN, 52 source receipts, 52 redacted non-source receipts, COMMIT), XIDs, flags, status/order/LSNs, and receipt/acknowledgement/decoder/slot high-water bounds. |
| F4 | Runs `53221451120` and `53224266212`; `test_pg_dump_restore_recreates_oid_shifted_dag` failed because `pgtrickle.idx_hist_pgt_completed_full` was absent. Candidate `0319dae6e0d6349b43bbb9b111ea83c140fe11ed`, run `53279395770`, also failed upgrade completeness: the index was absent from `0.110.0 → 0.111.0`. | Package staging selects tracked archive SQL. The 0.111 archive lacked an index present in fresh-install SQL and the deferred 0.111→0.112 migration; the supported 0.110→0.111 upgrade also omitted it. These are catalog lifecycle defects owned by prerequisite #2019, not OID remapping. Raw failed contract and PR-correctness logs are retained under `original-runs/53279395770/`. | #2019 adds the matching index DDL to the authoritative archive SQL and the supported 0.110→0.111 migration. The original correction did not change the version or direct-upgrade floor; no fixture-side index creation or unrelated migration is made. |

The test-source revision and installed package revision are separate in these local installed-extension runs and are identified in `local-witnesses/` plus `package-provenance/`. Original hosted workflow logs and selected immutable test reports remain under the corresponding run directories. Full unselected Actions artifact payloads remain in the task workspace's preserved capture; only failure-relevant reports and package provenance are versioned here.

## Corrected witnesses and provenance

Every listed focused repetition used zero retries. The complete raw logs are in `local-witnesses/f1` through `local-witnesses/f4`.

| Failure | Local qualification | Package / environment binding |
|---|---|---|
| F1 | Corrected original overlap witness: 5/5 AMD64 and 5/5 ARM64 on exact test source `f5710a216ca69c45ae4b83898503f85a532b19d6`. Added rollback/cancel/independent witness: 5/5 each architecture on the same test source. Logs include backend PIDs, XIDs, granted and waiting locks, history, frontiers, and exact result rows. | PG18.7. AMD image `pg_trickle_e2e:f1-2036-amd64`, ID `sha256:1f9f90b210ee1f89fd3912f127fc2f0b70df8c0f4251e286c9e27629f5710cf9`; installed library digest from the bound package manifest is `2c7d4486…`. ARM image `pg_trickle_e2e:f1-2036-arm64-final`, ID `sha256:eca116c73213294b9ece3370a74028ccf8ee496cdf6ac614796c59a63929dc35`; installed library digest `bc6573da…`. The test-only logging commit followed those package builds; the F1 runtime and oracle correction are in both package source ancestors. |
| F2 | The corrected same-container PostgreSQL restart witness passed 5/5 AMD64 and 5/5 ARM64 on test source `b9da0519268f88983b92c708ce8c3ab2452d0003`. Follow-up #2069 source `ffc70f8c60f520e072e81d90f38900c009bae427` has the same test file SHA-256 `c4bcc4b1fcde75b76549463e953384a37f38a991b3c92b640fc8311c5f8d4911`; it passed 1/1 on current-main AMD64 and 1/1 on current-main ARM64, zero retries. A one-shot catalog trigger aborts the first streak UPDATE; a nontransactional sequence proves the attempt, the scheduled retry completes, and durable streak `1` proves the aborted increment was not retained. Each batch requires exactly one completed scheduler history row. State is checked after the postmaster start time changes, before scheduler resumption, then after the expected blow transition. | PG18.7 both architectures. AMD image `pg_trickle_e2e:f4-2019-amd64-staged`, ID `sha256:32cdb5a437e32857fe2282a5c5d160bd466e42bca7d5d9fdd92ddd99a1da9f2c`, installed `.so` SHA `c84defcfd012a875f34da2aaa04a0a3ca1f0da780d4829d7bd69cd475a5aa3f9`; ARM image `pg_trickle_e2e:f3-2047-arm64`, ID `sha256:137975651713e76689f257bdad14feb98a5771f423eb14a6a14d55a23fac83aa`, installed `.so` SHA `af048d32221b6f52152c3bd21bb4ea03b7b798e5ed8d1db1a54ada99b7927f9f`. The main merge for #2068 changed the fixture, not Rust runtime code; these package images use the same FUSE runtime. The earlier always-abort prototype failed after three retries and was replaced; its zero-retry failure log remains under `local-witnesses/f2/`. |
| F3 | Corrected exact receipt witness: 5/5 AMD64 and 5/5 ARM64, test source `0aba089b922e6c90ff52d7bcdaae5876d093059c`; full receipts and progress observations are printed in each log. | PG18.7 both architectures. AMD image `pg_trickle_e2e:f4-2019-amd64-staged`, ID `sha256:32cdb5a437e32857fe2282a5c5d160bd466e42bca7d5d9fdd92ddd99a1da9f2c`, `.so` SHA `c84defcfd012a875f34da2aaa04a0a3ca1f0da780d4829d7bd69cd475a5aa3f9`; ARM package provenance and `.so` SHA `af048d32221b6f52152c3bd21bb4ea03b7b798e5ed8d1db1a54ada99b7927f9f`. The AMD package differs from main by the F4 archive SQL correction; WAL runtime code is unchanged. |
| F4 | Staged package checks: fresh catalog index and OID-shifted dump/restore each 5/5 on AMD64 and ARM64. Final `test_upgrade_chain_function_parity_with_fresh_install` passed 1/1 on each architecture with zero retries, binding `PGS_UPGRADE_FROM=0.110.0`, `PGS_UPGRADE_TO=0.111.0`, and the test's deferred 0.111→0.112 index parity check. | Test source `6dc7a63ad1df2782573ba56be396483e3fbfd72a` and package source `35e5e8db3f6a506824f55d7d7b5e0994e4d2c5e4`, PG18.7. AMD base image ID `sha256:32cdb5a437e32857fe2282a5c5d160bd466e42bca7d5d9fdd92ddd99a1da9f2c`; final upgrade image ID `sha256:fb5ffe05ccc8779ece0fec588a6bf362b4b20f9e1a09b8cb9826c17f2516dfd3`. ARM base image ID `sha256:57afd93bdb8bcf8c85509f362d44c5bab66b6076e6acf25b39e7e94b1162f082`; final upgrade image ID `sha256:61380b7c4d15f81c6963041a1602943ef0b7f92421ed983ce2cec3e93d3c0d03`. Both staged SQL files hash `cffaccfa8cb33905f7a64d66923b2487330140b12dcac02c27cacf61e06be698` and contain the index DDL. AMD `.so` SHA `c84defcfd012a875f34da2aaa04a0a3ca1f0da780d4829d7bd69cd475a5aa3f9`; ARM `.so` SHA `9812d49ae49cf2fdbd465013ca4125c3b243faa8954031cfc73e88600ceea42a`. Provenance manifests record package digests `bee8de47…` and `74230afc…`. Exact command and raw outputs are retained in `local-witnesses/f4/pgtrickle-2019-upgrade-final-{amd64,arm64}.log.gz`. |

The exact upgrade witness invocation was the same on each architecture, with the matching image and platform substituted:

```sh
PGS_E2E_IMAGE=pg_trickle_upgrade_e2e:mg-f4-2019-amd64-6dc7a63 \
PGS_UPGRADE_FROM=0.110.0 PGS_UPGRADE_TO=0.111.0 \
./scripts/run_e2e_tests.sh --test e2e_upgrade_tests --run-ignored all \
  --retries 0 --no-fail-fast --no-capture \
  -E 'test(test_upgrade_chain_function_parity_with_fresh_install)'
```

The ARM64 invocation used image `pg_trickle_upgrade_e2e:mg-f4-2019-arm64-6dc7a63` and `PGS_E2E_PLATFORM=linux/arm64`; AMD64 used `PGS_E2E_PLATFORM=linux/amd64`. Both final upgrade images were built from their F4 staged base image with `tests/build_e2e_upgrade_image.sh 0.110.0 0.111.0`. The test source was commit `6dc7a63ad1df2782573ba56be396483e3fbfd72a`; package source was `35e5e8db3f6a506824f55d7d7b5e0994e4d2c5e4`.

The first migration DDL draft at `a89b545` used a history column that does not exist. Its PostgreSQL 18.7 AMD64 installed-upgrade witness failed at `ALTER EXTENSION` with `column "strategy" does not exist`; the unmodified failure log remains at `local-witnesses/f4/pgtrickle-2019-upgrade-first-migration-amd64-failed.log.gz`. The predicate was corrected to match the effective FULL history filter already used by the archive and deferred migration, then the upgrade completeness check and both final architecture witnesses passed.

## Local checks and review

- #2036: `just fmt`, `just lint`, `just test-unit` (2900/2900), `just test-dvm` (101/101), `just test-integration` (156/156), Python script discovery (697 passed, 4 skipped), and suite allocation list (105 targets) passed. The new concurrency target is allocated full-only.
- #2047: `just fmt`, `just lint`, and `just test-unit` (2900/2900) passed before the final test-only diagnostic logging commit. Python script discovery with Python 3.12 passed 697, skipped 4. F3's exact corrected witness passed as listed above. An earlier Python 3.9 run failed because the interpreter lacks `tomllib` and modern syntax; it was not counted as passing.
- #2068: `just fmt`, `just lint`, and host-qualified `just test-unit` (2900/2900) passed on the rollback-witness commit. The sandbox-only unit attempt had five `metrics_server` socket permission failures; the elevated host run passed all 2900 tests. The corrected F2 E2E witness passed 5/5 per architecture, zero retries.
- #2019: `just fmt`, `just lint`, unit tests (2900/2900), Python script discovery (697 passed, 4 skipped), docs drift, suite allocation, and `git diff --check` passed. Archive staging and affected installed restore/upgrade checks passed as listed above.
- Independent read-only review found no blocking findings in F1, F3, or F4. The reviewer requested ARM F4 evidence, staged package binding, and exact upgrade environment/image provenance; all are now recorded. It also found the F2 follow-up isolated to the E2E test and matching the previously qualified test bytes. This is independent review, not GitHub approval.

These are focused local results, not frozen v0.112.0 release-package qualification. Corrected hosted PR correctness, full sensitive E2E, checked-LSN, pgvector, and actual merge-group results have not yet run on corrected remote heads. No claim of merge readiness is made.

## Ownership, ordering, and #2033 coordination

| Failure | Correction owner | Required order |
|---|---|---|
| F1 | #2036 | Correct #2036, reconcile #2047, rerun the combined candidate. |
| F2 | #2068 (merged), #2069 (rollback witness follow-up) | Independent fixture correction; no #2047 runtime change. |
| F3 | #2047 | Preserve receipt order, exact transaction membership, and checked-LSN bounds. |
| F4 | #2019 | Land archive SQL correction before package/restore candidates rely on it. |

The #2033 owner received the causal split and the no-overlap finding for protected CDC/frontier behavior. #2033 is merged and passed its own integrated CI and pgvector verdict; it was not in any failing candidate. Its qualified behavior was not edited to accommodate these failures. Its owner retains the direct #1890 and #1889 handoffs after post-merge qualification.

Public hypertable TRIM, RETAIN, incremental TRIM, historical reconstruction, automatic delete-with-source, and managed source removal remain disabled. No correction changes those boundaries.

## Reconciled current candidates (2027-01-02 10:57 UTC)

Current `main` is `42615925dbfda4be900e9555f1f419c8f90af634`, tree `bbbf6e42501f33271190d670ddc065b48adbc12a`, parent `6320486ee89ffcce41d812652fe4c14e083590a0`. The active `Protect main` ruleset requires `PR correctness` and `pgvector compatibility verdict`, uses strict checks, and enforces the `ALLGREEN` squash queue (2 entries max to build, 3 max to merge, 5-minute minimum wait). The queue had no entries at this snapshot.

| PR | Current head | Tree | Reconciliation and state at snapshot |
|---|---|---|---|
| #2019 / F4 | `65f339534db8762ba9bb6900ef04a6e373134efc` | `4dd2a790f03279707c8cb0954609a2e40ef6209c` | Based on current main. Current CI `53283708664`, PR correctness, pgvector `53283708576`, Fuzz smoke `53283708584`, and TimescaleDB matrix `53283708646` passed. S1 exact-image workflow `53283708582` remained in progress. Earlier duplicate same-SHA pgvector/TimescaleDB runs `53283652699` and `53283652735` were cancelled before their jobs executed; fresh replacements are listed above. |
| #2036 / F1 | `29343624936e1b6ba50a1943de1a560f8b2bc2c3` | `0d80d7ba1f639bfbd477df19c258fc582f892a83` | Merge parents are prior head `f5710a216ca69c45ae4b83898503f85a532b19d6` and current main `42615925dbfda4be900e9555f1f419c8f90af634`. The merge adds only #2068’s already-merged FUSE restart test. Unit/integration/package jobs passed; sensitive E2E, checked-LSN, S1, pgvector and TimescaleDB were still running. |
| #2047 / F3 | `22c40ccc13131d9728545f9c3cdfabc00118187e` | `1e3f6cdb08658c244b32e572d8c89a55ba2b6ba5` | Merge parents are prior head `0aba089b922e6c90ff52d7bcdaae5876d093059c` and current main `42615925dbfda4be900e9555f1f419c8f90af634`. The merge adds only #2068’s FUSE restart test. CI/PR correctness `53285193537` and pgvector `53285193490` passed. PR-level sensitive E2E was deferred to the mandatory queue. |
| #2069 / F2 rollback proof | `ffc70f8c60f520e072e81d90f38900c009bae427` | `5414cc79da5935cbf10df05833be658750e39869` | Based on current main. Current PR correctness and pgvector passed in runs `53283707484` and `53283707460`. No integrated candidate had run. |
| #2033 / protected CDC | Merged at `6320486ee89ffcce41d812652fe4c14e083590a0` | — | Its exact merge-group CI `53234074651` and pgvector verdict `53234074521` passed. A later push CI `53238350921` passed. Post-merge code coverage run `53238350929` failed in `Generate coverage (unit tests)`: 2,899 passed and `config::tests::test_refresh_profile_defaults_to_off` panicked because pgrx forbids PostgreSQL FFI from multiple test threads; E2E coverage was skipped. This is retained as a post-merge coverage-harness failure, not counted as candidate qualification. Scheduled DVM deep tiers `53245491343` and Fuzz nightly `53266966917` passed. |

### Repeated installed-extension witness on reconciled heads

The test source revisions below are the exact reconciled PR heads. The images were built from the immediately preceding PR source revisions (`f5710a2` for #2036 and `0aba089b` for #2047); the base reconciliation changed only `tests/e2e_fuse_tests.rs`, so runtime/package inputs stayed byte-identical. All images use PostgreSQL 18.7 Bookworm (`postgres:18.7-bookworm@sha256:ece55f7868da684e400f82f1030a050718adbdd65c23aa500c486f6e2950dc0f`). Each retained run used `--retries 0 --no-fail-fast` and passed 1/1.

| Failure / compatibility witness | Test source | Image / architecture | Image ID | Installed `pg_trickle.so` SHA-256 | Raw log |
|---|---|---|---|---|---|
| F1 graph overlap | #2036 `29343624936e1b6ba50a1943de1a560f8b2bc2c3` | `pg_trickle_e2e:f1-2036-amd64`, amd64 | `sha256:1f9f90b210ee1f89fd3912f127fc2f0b70df8c0f4251e286c9e27629f5710cf9` | `2c7d4486015dbb3e5058835b79c951caa87e6582db27db7f5427e038f2e4ef50` | `current-merged-2027-01-02/f1-graph-amd64.log` |
| F1 graph overlap | #2036 `29343624936e1b6ba50a1943de1a560f8b2bc2c3` | `pg_trickle_e2e:f1-2036-arm64-final`, arm64 | `sha256:eca116c73213294b9ece3370a74028ccf8ee496cdf6ac614796c59a63929dc35` | `bc6573da38f303514df37ad65782c932d7e1a41933831f00bfe14251b828a86c` | `current-merged-2027-01-02/f1-graph-arm64.log` |
| F2 restart | #2036 `29343624936e1b6ba50a1943de1a560f8b2bc2c3` | same amd64 image | same | same | `current-merged-2027-01-02/f2-fuse-2036-amd64.log` |
| F2 restart | #2036 `29343624936e1b6ba50a1943de1a560f8b2bc2c3` | same arm64 image | same | same | `current-merged-2027-01-02/f2-fuse-2036-arm64.log` |
| #2033 protected legacy CDC recovery and following differential | #2036 `29343624936e1b6ba50a1943de1a560f8b2bc2c3` | same amd64 image | same | same | `current-merged-2027-01-02/p2033-cdc-amd64.log` |
| #2033 protected legacy CDC recovery and following differential | #2036 `29343624936e1b6ba50a1943de1a560f8b2bc2c3` | same arm64 image | same | same | `current-merged-2027-01-02/p2033-cdc-arm64.log` |
| F3 small-limit transaction completeness | #2047 `22c40ccc13131d9728545f9c3cdfabc00118187e` | `pg_trickle_e2e:f3-2047-amd64`, amd64 | `sha256:9f5d8228420b99bd3214646fd00982010cb27f8fd8cb9fd448baf2d2405b99d1` | `7ae1b00352c4bdfd0b78327bf23ac5c39404b432ac411dd68073a36b4ea1b71e` | `current-merged-2027-01-02/f3-wal-amd64.log` |
| F3 small-limit transaction completeness | #2047 `22c40ccc13131d9728545f9c3cdfabc00118187e` | `pg_trickle_e2e:f3-2047-arm64`, arm64 | `sha256:137975651713e76689f257bdad14feb98a5771f423eb14a6a14d55a23fac83aa` | `af048d32221b6f52152c3bd21bb4ea03b7b798e5ed8d1db1a54ada99b7927f9f` | `current-merged-2027-01-02/f3-wal-arm64.log` |
| F2 restart | #2047 `22c40ccc13131d9728545f9c3cdfabc00118187e` | same amd64 image | same | same | `current-merged-2027-01-02/f2-fuse-2047-amd64.log` |
| F2 restart | #2047 `22c40ccc13131d9728545f9c3cdfabc00118187e` | same arm64 image | same | same | `current-merged-2027-01-02/f2-fuse-2047-arm64.log` |

The exact command forms were:

```sh
./scripts/run_e2e_tests.sh --test e2e_graph_keyless_snapshot_tests \
  -E 'test(test_graph_exact_join_serializes_overlapping_refreshes)' --retries 0 --no-fail-fast
./scripts/run_e2e_tests.sh --test e2e_fuse_tests \
  -E 'test(test_fuse_exact_streak_survives_postgres_restart)' --retries 0 --no-fail-fast
./scripts/run_e2e_tests.sh --test e2e_cdc_tests \
  -E 'test(test_cdc_legacy_capture_recovery_commits_frontiers_and_resumes_differential)' --retries 0 --no-fail-fast
./scripts/run_e2e_tests.sh --test e2e_wal_receipt_recovery_tests \
  -E 'test(test_wal_receipt_small_limits_preserve_complete_transactions)' --retries 0 --no-fail-fast
```

The image tag and `PGS_E2E_PLATFORM=linux/amd64` or `linux/arm64` were set per table. The 10 raw log SHA-256 values are:

```text
f1-graph-amd64.log       9d68322193c65398f9ce0f59d9b215f18b9711558b45882f7b54898ee6ab115f
f1-graph-arm64.log       c47a827c4d36f5471a015b4b6fbf43cba372750c57d6faf32528e6bc3781fe09
f2-fuse-2036-amd64.log   43a76247581de4c4398913b0bbbb112c25d2fc41f39309736bf8bafabba9d178
f2-fuse-2036-arm64.log   d99648ce3bd7f0d8ee35faeb4551f11bf1ef14e0b4f19e740f0556af8aed1279
p2033-cdc-amd64.log      8885b20c34a10b7153a5382a5a7b406a6142e4004f56c2cbe32c2afe2f18f097
p2033-cdc-arm64.log      b67920d848cfa2fd55088c268a01e813c858a8fdc88443f221db2a17b79a46b2
f3-wal-amd64.log         059bb8472d8226ac3ad3f477bcdbbe7527fbf2713e5d8b7802366822f1f2776f
f3-wal-arm64.log         35c370436f33e04b171123cdbdfcf729915f1c1fc6a7aee643eda49c3492c1d5
f2-fuse-2047-amd64.log   15c6c13dcfb41e6334d855a0efdd3a6ba0423ca6f9b93652a6df75bfd4afa4ab
f2-fuse-2047-arm64.log   b2830df9cc9494e0284a9843221b2b77bd5c9a28344df272a093d4be0cc55e70
```

### Delivery snapshot and final dispositions

| PR | Correction and local evidence | Required PR checks | Queue / integrated result |
|---|---|---|---|
| #2019 | F4 source correction and catalog/restore/upgrade witnesses recorded above. | PR correctness and pgvector passed; TimescaleDB matrix passed; S1 pending at snapshot. | Not queued; no integrated candidate yet. |
| #2036 | F1 oracle plus deterministic overlap, F2 restart, and #2033 protected CDC witnesses passed on both architectures. | Required PR correctness and pgvector remained pending; sensitive E2E was running. | Not queued; no integrated candidate yet. |
| #2047 | F3 oracle and F2 restart witnesses passed on both architectures. | PR correctness and pgvector passed. | Not queued; sensitive E2E and F1 combined-base check await queue. |
| #2069 | F2 rollback catalog test passed on both architectures; retained logs are in the earlier F2 evidence directory. | PR correctness and pgvector passed. | Not queued; no integrated candidate yet. |
| #2033 | Unmodified protected CDC behavior; its merge-group CI and pgvector verdict passed. | Integrated run passed. | Merged at `6320486ee89ffcce41d812652fe4c14e083590a0`; post-merge coverage harness failure is recorded above. |

This snapshot is not final release qualification. The full selected sensitive E2E, crash/WAL, exact integrated candidate, queue merge and post-merge checks for #2019, #2036, #2047 and #2069 remain outstanding. Public hypertable TRIM, RETAIN, incremental TRIM, historical reconstruction, automatic delete-with-source, and managed source removal remain disabled.

## Remaining gates

Corrections are published on #2019, #2036, and #2047; #2068 is merged and the F2 rollback witness is published in draft #2069. The latest queue search found no queued PR; #2025 is a draft with its historical semantic CI failure still unexplained. Current-SHA hosted qualification for the corrected candidates, mandatory integrated candidates, merge revisions, and post-merge workflows remain pending.

## Hosted qualification update (2027-01-02 11:06 UTC)

The completed S1 exact-image run for #2019 is `53283708582`, job `165012062877`, on candidate `65f339534db8762ba9bb6900ef04a6e373134efc`. Its ARM64 candidate image is `sha256:9eb5a44e15668edcf3643c191f85c6fec8ddb37e00c0cc4be73acd084c29b53e`. The workflow artifact is `18460914351` (`s1-arm64-exact-image-evidence-53283708582-1`, 29,761,793 bytes). Selected result and image/library provenance files are retained under `hosted-s1-53283708582/` with SHA-256 hashes recorded in the files' commit diff.

The 300-admission measurement was `43.32284549821265` cases/min. It passed the task's 35 cases/min owner-approved merge floor and the separately recorded 40 cases/min release floor. The raw 60 cases/min target was not reached; the harness log records that target assertion as failed while the S1 workflow's documented result is `PASS_OWNER_APPROVED_FLOOR`. This preserves the raw target result separately from the accepted merge result.

At this snapshot, #2019's current-head PR correctness, pgvector compatibility verdict, TimescaleDB AMD64/ARM64 matrix, Fuzz smoke, and S1 runs had passed. #2047's current-head PR correctness and pgvector verdict had passed. #2069's current-head PR correctness and pgvector verdict had passed. On #2036, both Sensitive E2E gate shards were running, S1 was running, and the pgvector verdict job was queued (`53285185056`, `53285184995`, and `53285185004`, respectively). No current correction candidate had entered the mandatory merge queue, and no integrated correction candidate had yet been created. The queue search returned no entries.

The earlier same-head #2019 pgvector and TimescaleDB attempts (`53283652699` and `53283652735`) were cancelled before their workload steps; their replacement runs above passed. GitHub's PR check summary still displays those cancelled child jobs as failed rows, so they remain retained as cancelled attempts rather than being described as successful evidence or semantic regressions.


## Final integrated qualification update (2027-01-02)

The current main, actual #2036/#2047/#2019 merge-group candidates, causal dispositions F1–F4, integrated CI and pgvector outcomes, installed-package provenance, post-merge residuals, and final queue state are recorded in [final-integrated/README.md](final-integrated/README.md). That addendum supersedes the earlier queue and delivery snapshots above. The original failed reports and raw artifacts remain preserved under `original-runs/`; passing reports were added separately under `final-integrated/`.
