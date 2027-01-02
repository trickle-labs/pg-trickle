# v0.112.0 merge-group failure investigation: #2036 / #2047

Evidence captured 2027-01-02. This ledger retains the first failing attempts. Later passing runs do not replace them. `original-runs/` contains run and job metadata, compressed full workflow logs where retrieved, relevant test reports, package provenance, and the latest F1/F3 raw job logs. `local-witnesses/` contains every repeated focused run and the package provenance used for installed-extension checks.

## Starting state and queue

| Item | Verified state |
|---|---|
| `origin/main` | `42615925dbfda4be900e9555f1f419c8f90af634`, tree `bbbf6e42501f33271190d670ddc065b48adbc12a`, parent `6320486ee89ffcce41d812652fe4c14e083590a0` |
| #2036 | Open draft, base `main`, head `f5710a216ca69c45ae4b83898503f85a532b19d6`; branch `grove/1957-graph-idle-proof` |
| #2047 | Open draft, base `main`, head `0aba089b922e6c90ff52d7bcdaae5876d093059c`; branch `test/1931-ordered-receipt-witnesses` |
| #2019 prerequisite | Open draft, base `main`, last remote head `0319dae6e0d6349b43bbb9b111ea83c140fe11ed`; local correction commit `6dc7a63ad1df2782573ba56be396483e3fbfd72a`, reconciled with current main by merge commit `56f3147f00121db815c4e0e7457eed6d277862bd`; branch `perf/1875-full-history-lookup` |
| #2068 F2 correction | Merged at `42615925dbfda4be900e9555f1f419c8f90af634`; post-merge rollback witness is in focused follow-up commit `ffc70f8c60f520e072e81d90f38900c009bae427` based on current main. |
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
| F2 | Run `53225370408`; the test failed before its restart step with observed `("armed", 2)` and expected `("armed", 1)`. The scheduler's 20-second schedule allowed two valid observations during the fixture window. | Test fixture timing race, not loss or misinterpretation of durable state. #2068 owns the timing correction; the post-merge follow-up adds explicit aborted-update coverage. | #2068 uses a one-hour schedule and explicitly backdates a due observation, pauses between batches, and verifies a committed streak across a restart of the same PostgreSQL data directory. Follow-up commit `ffc70f8c60f520e072e81d90f38900c009bae427` proves a failed streak UPDATE is rolled back before a successful single-count retry. |
| F3 | Run `53250898991` (#2047 alone on current main), Sensitive E2E and checked-LSN runtime evidence. At limit 100, position 53 returned `pgtrickle:non-source:975:54`; the earlier candidate reported XID 957. Durable non-source receipt payloads are intentionally redacted. | Oracle expected raw journal payload for a non-source receipt. Receipt classification, sequence, and transaction membership were not shown to be wrong. #2047 owns the test correction. | #2047 asserts the exact 106 receipt sequence (BEGIN, 52 source receipts, 52 redacted non-source receipts, COMMIT), XIDs, flags, status/order/LSNs, and receipt/acknowledgement/decoder/slot high-water bounds. |
| F4 | Runs `53221451120` and `53224266212`; `test_pg_dump_restore_recreates_oid_shifted_dag` failed because `pgtrickle.idx_hist_pgt_completed_full` was absent. Candidate `0319dae6e0d6349b43bbb9b111ea83c140fe11ed`, run `53279395770`, also failed upgrade completeness: the index was absent from `0.110.0 → 0.111.0`. | Package staging selects tracked archive SQL. The 0.111 archive lacked an index present in fresh-install SQL and the deferred 0.111→0.112 migration; the supported 0.110→0.111 upgrade also omitted it. These are catalog lifecycle defects owned by prerequisite #2019, not OID remapping. Raw failed contract and PR-correctness logs are retained under `original-runs/53279395770/`. | #2019 adds the matching index DDL to the authoritative archive SQL and the supported 0.110→0.111 migration. The original correction did not change the version or direct-upgrade floor; no fixture-side index creation or unrelated migration is made. |

The test-source revision and installed package revision are separate in these local installed-extension runs and are identified in `local-witnesses/` plus `package-provenance/`. Original hosted workflow logs and selected immutable test reports remain under the corresponding run directories. Full unselected Actions artifact payloads remain in the task workspace's preserved capture; only failure-relevant reports and package provenance are versioned here.

## Corrected witnesses and provenance

Every listed focused repetition used zero retries. The complete raw logs are in `local-witnesses/f1` through `local-witnesses/f4`.

| Failure | Local qualification | Package / environment binding |
|---|---|---|
| F1 | Corrected original overlap witness: 5/5 AMD64 and 5/5 ARM64 on exact test source `f5710a216ca69c45ae4b83898503f85a532b19d6`. Added rollback/cancel/independent witness: 5/5 each architecture on the same test source. Logs include backend PIDs, XIDs, granted and waiting locks, history, frontiers, and exact result rows. | PG18.7. AMD image `pg_trickle_e2e:f1-2036-amd64`, ID `sha256:1f9f90b210ee1f89fd3912f127fc2f0b70df8c0f4251e286c9e27629f5710cf9`; installed library digest from the bound package manifest is `2c7d4486…`. ARM image `pg_trickle_e2e:f1-2036-arm64-final`, ID `sha256:eca116c73213294b9ece3370a74028ccf8ee496cdf6ac614796c59a63929dc35`; installed library digest `bc6573da…`. The test-only logging commit followed those package builds; the F1 runtime and oracle correction are in both package source ancestors. |
| F2 | The corrected same-container PostgreSQL restart witness passed 5/5 AMD64 and 5/5 ARM64 on test source `b9da0519268f88983b92c708ce8c3ab2452d0003`. The post-merge follow-up source is `ffc70f8c60f520e072e81d90f38900c009bae427`; its exact test file SHA-256 is `c4bcc4b1fcde75b76549463e953384a37f38a991b3c92b640fc8311c5f8d4911`, identical to the repeated witness source. It passed 1/1 on current-main AMD64 and 1/1 on current-main ARM64, zero retries. A one-shot catalog trigger aborts the first streak UPDATE; a nontransactional sequence proves the attempt, the scheduled retry completes, and durable streak `1` proves the aborted increment was not retained. Each batch requires exactly one completed scheduler history row. State is checked after the postmaster start time changes, before scheduler resumption, then after the expected blow transition. | PG18.7 both architectures. AMD image `pg_trickle_e2e:f4-2019-amd64-staged`, ID `sha256:32cdb5a437e32857fe2282a5c5d160bd466e42bca7d5d9fdd92ddd99a1da9f2c`, installed `.so` SHA `c84defcfd012a875f34da2aaa04a0a3ca1f0da780d4829d7bd69cd475a5aa3f9`; ARM image `pg_trickle_e2e:f3-2047-arm64`, ID `sha256:137975651713e76689f257bdad14feb98a5771f423eb14a6a14d55a23fac83aa`, installed `.so` SHA `af048d32221b6f52152c3bd21bb4ea03b7b798e5ed8d1db1a54ada99b7927f9f`. The main merge for #2068 changed the fixture, not Rust runtime code; these package images use the same FUSE runtime. The earlier always-abort prototype failed after three retries and was replaced; its zero-retry failure log remains under `local-witnesses/f2/`. |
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
- Independent read-only review found no blocking findings in F1, F3, or F4; it requested the ARM F4 evidence and staged package binding, both now present. F2's fixture correction was also reviewed without a material finding. This review is not a GitHub approval.

These are focused local results, not frozen v0.112.0 release-package qualification. Corrected hosted PR correctness, full sensitive E2E, checked-LSN, pgvector, and actual merge-group results have not yet run on corrected remote heads. No claim of merge readiness is made.

## Ownership, ordering, and #2033 coordination

| Failure | Correction owner | Required order |
|---|---|---|
| F1 | #2036 | Correct #2036, reconcile #2047, rerun the combined candidate. |
| F2 | #2068 | Independent fixture correction; no #2047 runtime change. |
| F3 | #2047 | Preserve receipt order, exact transaction membership, and checked-LSN bounds. |
| F4 | #2019 | Land archive SQL correction before package/restore candidates rely on it. |

The #2033 owner received the causal split and the no-overlap finding for protected CDC/frontier behavior. #2033 is merged and passed its own integrated CI and pgvector verdict; it was not in any failing candidate. Its qualified behavior was not edited to accommodate these failures. Its owner retains the direct #1890 and #1889 handoffs after post-merge qualification.

Public hypertable TRIM, RETAIN, incremental TRIM, historical reconstruction, automatic delete-with-source, and managed source removal remain disabled. No correction changes those boundaries.

## Remaining gates

Corrections are prepared on the existing #2019, #2036, and #2047 branches, with #2068 owning F2. Their corrected commits and evidence still need remote publication and current-SHA hosted qualification. #2025's unrelated semantic CI failure is the current queue blocker; the queue cannot be called healthy until that failure is explained and the mandatory queue runs the corrected integrated candidates. Merge-group qualification, merge revisions, post-merge workflows, full sensitive shards, pgvector, and S1/performance qualification remain pending.
