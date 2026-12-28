# Stage B1 surviving-expired-range rejection

This record qualifies the candidate's conservative cutoff proof for one
specific partial-removal case. It does not complete Stage B1, qualify public
hypertable retention, or authorize Stage B2 activation.

## Revision and package provenance

- Examined base: `2e377eebfa3f510d3ffde0b08761b8f6b8f101f1` (main after PR #1884).
- Runtime source and test source: `29b3f0167868396d65e2f19a05aa921634245720`.
- Host: macOS arm64; builder and test containers: linux/arm64.
- PostgreSQL: 18.7; development extension package: 0.111.0.
- Test features: `pg18,e2e-unsafe-test-hooks`.
- Builder image: `pg_trickle_b1_builder_arm64_bc797:latest`, `sha256:bc797d3431a37e1ccd3675c9b9496930682d3e668b8e7f57cdc7f862abb7635f`.
- Feature-hook base image: `pg_trickle_e2e:stageb1-cutoff-29b3f01-arm64-bc797`, image ID `sha256:1c1b9ffa9602a51fc9a50ceb2344a600413c9d613acbbf6d1dd9ea4d0c7937fa`.
- Installed `pg_trickle.so` SHA-256: `ee1a287b35597abe05772bea87e590f0e8d211988399c043c638532c8049e7b7`.
- Installed `pg_trickle--0.111.0.sql` SHA-256: `b92b33f480a31c0b56e330d82386aafbbcd11ee7c021f6017466199ca61558e5`.

| PostgreSQL / TimescaleDB | Task-scoped image ID | Pinned upstream TimescaleDB digest | Test container ID | Nextest run ID | Outcome |
|---|---|---|---|---|---|
| 18.7 / 2.31.2 | `sha256:3cbd0a20d3bfb65ba47e0dc6f6baab15bcb42298390eea4a92788ab37694bb3c` | `sha256:e3777b7d120cd448606f32b3e1fd020d9931c32f7a63f3d3dff51cb560b61d6e` | `8978214bc81b47811a5473e9dab9d0403654533ea9ec48bd912b40dae792bf57` | `39d16b00-128c-41a9-ae9b-0e37bfaeef39` | 1 pass, 13 not selected |
| 18.7 / 2.32.1 | `sha256:c76700473d6f0117160185e6fd298b181a79071a3289e7b55a91db7313d1a0cb` | `sha256:8168160432bbbbf89aa6147bb8cf3a6bdb292dad939b22927a60327bb6b067b2` | `9968aa19bdcbbfaee29a1a3dbd9d4245e9a77fd7f0ecee1a67f61dea63bc2247` | `cf99c881-a249-4cbb-ae5f-5d70b51c7b68` | 1 pass, 13 not selected |
| 18.7 / 2.32.3 | `sha256:488098480717766761b712c0157bdd5e62ede64efc216ff8cbc53cb3009cead5` | `sha256:cc6bd9c12357c7434219f0be607d7731fe19a68e529d1d97ac58077505ab1067` | `7aac517c31142a075bd058649c0938818d22c1ed4608fbcf4721627f59ac4d44` | `b951eb9e-0e89-4b36-9458-e884c8138e48` | 1 pass, 13 not selected |

Each selected witness used zero retries. The feature-hook package was built
from the committed runtime/test source above with the task-scoped ARM64
builder. The PostgreSQL and TimescaleDB layers use the pinned images named in
the table. The installed library and SQL hashes were read from the base image
before layering TimescaleDB.

## Witness and disposition

The unit witness uses three adjacent hourly ranges `[0,1h)`, `[1h,2h)` and
`[2h,3h)`, with a 2h cutoff. It removes only `[0,1h)` and asserts
`ExpiredRangeRemains`; it also asserts that an empty topology delta does not
qualify while a current range still starts before the cutoff.

The installed-extension test creates three daily source chunks with rows on
March 1, 2 and 3. It captures a per-consumer baseline at March 3, freezes an
independent result filtered to `ts >= March 3`, then removes only the March 1
chunk. The real protected refresh path performs FULL reinitialization from
surviving live source rows. The assertions verify that its proof status is
`incomplete` with reason `ExpiredRangeRemains`, that the live-source result
contains one pre-March-3 group, and that bidirectional `EXCEPT ALL` does not
match the cutoff oracle. This is therefore **protected recovery without
retention certification**, not qualified protected TRIM reconciliation.

The same run still exercises the preceding lock witness: the protected root
holds `AccessShareLock`, `ShareLock` and `ShareUpdateExclusiveLock`; the
concurrent INSERT waits on `RowExclusiveLock` and contributes one CDC row after
commit; `drop_chunks()` waits on `AccessExclusiveLock` for a logical chunk and
completes after commit. These observations are limited to the tested ARM64
versions and operations.

Raw nextest output is retained in `2.31.2-cutofffix.log`,
`2.32.1-cutofffix.log` and `2.32.3-cutofffix.log`. The rejected image build
and first harness attempt are described in `attempts/README.md`.

## Normal production-equivalent package boundary

- Feature set: `pg18`; no `e2e-unsafe-test-hooks`.
- Image: `pg_trickle_e2e:stageb1-cutoff-29b3f01-arm64-prod-bc797`, image ID
  `sha256:caf2dbf5bb0bbca6ff9e33333253a98a58197a8a989978eb2840cf0eae6dc27a`,
  linux/arm64.
- Installed `pg_trickle.so` SHA-256:
  `09dab245302bade75daa4ca71667753222cf7a8aa2e8272d1c08173811548a93`.
- Installed extension SQL SHA-256:
  `ac340b41647b4e7091c0c518c232adfb2126158eb5b137cea8d8196fc4ed1941`.
- PostgreSQL 18.7 reported extension version 0.111.0. The generated SQL
  contains no internal TRIM test-hook function names, and `pg_proc` contained
  zero functions in `pgtrickle` with `test` in the name.

## Source-level validation on this candidate

| Command | Result |
|---|---|
| `just fmt` | Passed |
| `env PATH=/opt/homebrew/bin:/Users/grove/.local/bin:$PATH just lint` | Exit 0; Rust clippy and repository checks passed; five unused-parameter warnings remain in installed PostgreSQL 18 headers |
| `just test-unit` | 2,873 passed |
| `just test-dvm` | 100 passed, zero skipped (run `2e5e39ea-4360-4140-90ce-b56f6cf7e49d`) |
| `just test-integration` | 155 passed, zero skipped (run `8b8b3ba6-07ae-45ce-a610-2bda848e2783`) |
| `python3 -m unittest discover -s scripts -p 'test_*.py'` | 676 passed, one skipped |
| Docs drift, generated plan index and CI suite allocation checks | Passed; 104 allocated binaries listed |

The unit and Python suites initially encountered sandbox restrictions (local
socket binding and `/dev/fd`/Python-version behavior); their host reruns passed.
The initial native-retention run is preserved in `native-retention.log`: 24 of
33 selected tests passed, and nine tests failed before assertions because the
dedicated-container platform was not specified. The rerun of those nine with
`PGS_E2E_PLATFORM=linux/arm64` passed all nine. Together, the selected native
retention cases passed 33/33; see `native-retention-platform-rerun.log`.

## Scope limits

This does not qualify attachment, split/merge, columnstore transitions,
autonomous policies, capture-function replacement, concurrent consumers,
shared CDC cleanup, failure injection, savepoint rollback, restart, restore,
upgrade, restricted-role behavior, native retention cases outside the selected
33, AMD64, retention performance, or the complete compatibility matrix. The
general
protected recovery path still reconstructs current live-source state when the
proof is incomplete; the proof does not authorize a TRIM execution strategy.
Public hypertable TRIM, RETAIN, automatic delete-with-source and managed
source removal remain disabled.
