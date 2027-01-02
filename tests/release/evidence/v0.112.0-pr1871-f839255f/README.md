# PR #1871 exact-candidate qualification

This record binds the scoped lifecycle delivery to PR test/runtime candidate
`f839255fec68ba317c86e3b98fe10ca51d502411` (base
`3d3fcb517db87c24a5d4a54f1da6a51d56de2b5a`). The E2E test tree SHA-256 is
`e824b18ae51f10d77184a8886dc88bb4d94aeb43a25120c90914e3fc2f7aec3e`. The
runtime `src/` tree did not change between the earlier reconciled runtime
source `866a4b157bcf13f202c5686910ee4e5d00b81bfb` and this candidate. The
final PR evidence/documentation commit may advance the PR head without
changing that runtime or E2E test source; qualification reports remain bound
to the source and package identities below.

Both packages identify as development version pg_trickle 0.111.0. These
results do not qualify the frozen v0.112.0 release package.

## Package provenance

Each architecture package contains 159 verified files. The complete manifests
and per-configuration installed-file attestations are in `candidate-provenance.json`
and the Tier B `qualification.json` files.

| Architecture and runner | Package payload SHA-256 | Installed `pg_trickle.so` SHA-256 |
|---|---|---|
| Linux ARM64 containers on macOS 27.2.1 ARM64 | `74e1aa02e888d5d85356e32daed64d5579b66d2fb42fa63c663e5ee424fb3eaf` | `f6cae9c6740196c3292d0c694193fea9e5946d46cd2ebe3e0bf2a49478ac0972` |
| Hosted Linux AMD64 | `6e453a13b23d3c2a636141552ed0414291a69d512950a3e76ca6c67055e1777a` | `7aa39fe9d77dd6ff233645d1ffceb6f8737b7be10229d5d8560798762d910d66` |

Both packages were built for PostgreSQL 18.7, release profile, `pg18`, with
no instrumentation and without E2E unsafe hooks. The report for each
configuration verifies the installed package files against its architecture's
package manifest.

## Tier B matrix

The exact required selection was run with zero retries. Each TimescaleDB
configuration selected and passed 26/26 cases; native PostgreSQL selected and
passed 6/6 controls. Failures, skips, retries and exclusions were all zero.
The JSON reports include the required and observed case names, command,
source/test identity, package file hashes, installed version and image/base
identities. `execution.log` retains test output.

| Configuration | ARM64 image ID | AMD64 image ID | Passed |
|---|---|---|---:|
| PostgreSQL 18.7 / TimescaleDB 2.31.2 | `sha256:57673db8e8f02f63f3cfbba81268f7b36e1ea3d88dc4cc60595e2ef6b1c658f9` | `sha256:2eec3c5e44e97182268d61651453b326c442a6c9a1ef6a8cdbcb04c06e546429` | 26/26 each |
| PostgreSQL 18.7 / TimescaleDB 2.32.1 | `sha256:ef075cef7b7c9e00801a0c795abfc514167e65b2f805edb38f5176d61e4f4e78` | `sha256:0c3cde108e849e254ee1708e531f2b02387368023921a9b994f764eac71d6b65` | 26/26 each |
| PostgreSQL 18.7 / TimescaleDB 2.32.3 | `sha256:f86e481b33f4f22309c72f91975e51ae67d10cee9729cf5ea4630e169498f52b` | `sha256:d46c0bebad41599aa90061ebe08da0ea93845e29285ce0e783ecd44151c70393` | 26/26 each |
| PostgreSQL 18.7 / native controls | `sha256:a71751484643c534c369580374fd9f261c480823fa4278d7e69a50fcb4d9ad41` | `sha256:b1469df9911db9e3da86ecd790f8ed363fce92eef47593ee0990306a698949dc` | 6/6 each |

AMD64 was GitHub Actions run
[52151128566](https://github.com/trickle-labs/pg-trickle/actions/runs/52151128566).
ARM64 used the same source and package identity in Linux ARM64 containers on
macOS 27.2.1 ARM64. Its exact command was:

```sh
PATH=/private/tmp/pgtrickle-python:$PATH \
PGT_EXTENSION_DIR=/private/tmp/pgtrickle-arm64-candidate-f839255f/target/release/pg_trickle-pg18 \
PGT_RELEASE_CANDIDATE_COMMIT=f839255fec68ba317c86e3b98fe10ca51d502411 \
DOCKER_PLATFORM=linux/arm64 PGS_E2E_PLATFORM=linux/arm64 \
PGT_RELEASE_MACHINE_FORMAT=1 \
python3 scripts/run_release_timescaledb_suite.py --tier B \
  --report-dir /private/tmp/pgtrickle-pr1871-arm64-f839255-tierB-r2
```

The local host Python 3.9 could not execute the repository build helper's
`str | None` annotations, so the first ARM64 attempt stopped during harness
compilation before tests ran. The retained first-attempt log is in
`first-attempt/arm64-f839255-python39-harness-failure.log`. The suite was
rerun with Python 3.12.14 and passed. Earlier ARM64 startup/port-observation
attempts from a previous candidate had no raw logs; they were not recreated.

## Chained rowstore upgrade

The exact f839255 ARM64 package and the above exact-candidate images were used
to execute TimescaleDB 2.31.2 → 2.32.1 → 2.32.3 on one reused PostgreSQL 18.7
data volume. Before both image switches, a source write remained pending in
the buffer. At each target version, the catch-up completed as
`DIFFERENTIAL|COMPLETED|merge`, `needs_reinit=f`, and bidirectional
`EXCEPT ALL` against the native source returned exact equality. A later update
also completed differentially. This is one rowstore consumer; it does not
qualify compressed data, direct upgrade edges, pg_trickle/TimescaleDB upgrade
ordering, or pending-frontier backup/restore.

The executed command and full transcript are retained in `arm64/upgrade/`.
The exact image IDs are the ARM64 IDs in the matrix above.

## First-attempt evidence and correction

The retained logs in `first-attempt/` record the failures that preceded this
passing candidate. The hosted AMD64 job log is losslessly gzip-compressed to
preserve its original trailing spaces (`amd64-52146492078-append-only-observation.log.gz`):

- AMD64 workflow run `52146492078` on intermediate head `6599b5f4` had 25/26
  cases on TimescaleDB 2.32.3. One assertion rejected a valid
  `APPEND_ONLY` effective refresh even though the requested mode was
  differential. Commit `8569894f` accepted that valid maintenance mode while
  retaining status/action and exact-result assertions.
- The ARM64 run on `8569894f` reproduced an assertion race: it read one latest
  refresh row, then the helper read latest again after a scheduler refresh.
  The observed mode could therefore come from a different refresh. Commit
  `f839255f` captures one `RefreshEvidence` snapshot and asserts all fields
  from it. An independent reviewer examined that exact commit and found no
  blocking issue.
- The first ARM64 f839255 run used system Python 3.9 and stopped before
  executing cases. The Python 3.12.14 rerun above is the passing result.

The passing matrix still provides only representative lifecycle and recovery
witnesses. It does not complete the operation-by-version, restore/upgrade,
SQL/lifecycle composition or performance/scaling acceptance matrices. The
existing paired three-run performance comparison remains historical evidence;
its measured overhead is not causally attributed. Current Tier B embedded
smoke observations are single samples, not performance gates. Two consumers
still reinitialize conservatively after the representative compression
transition; its cause remains unresolved. Hypertable TRIM, RETAIN and
automatic delete-with-source remain disabled.
