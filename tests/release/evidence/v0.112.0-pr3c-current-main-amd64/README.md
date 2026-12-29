# PR 3C current-main AMD64 Tier B evidence

This directory preserves the first full hosted AMD64 Tier B attempt and the
corrected-candidate rerun. The first attempt is retained as a failed result;
the assertion failure was diagnosed and corrected before rerunning the matrix.
The package in both runs is a development package, not the frozen v0.112.0
release package.

## First attempt: run 52322365389

- Workflow: [TimescaleDB compatibility run 52322365389](https://github.com/trickle-labs/pg-trickle/actions/runs/52322365389).
- Candidate: `80c0be512fc9e23bd0649fa94301cd3d57d045df`, based on current main
  `9421b2fd8fff5572fc5ff7aad6a98848343842f9`.
- Platform: Linux AMD64, PostgreSQL 18.7, development package version 0.111.0.
- Candidate archive SHA-256:
  `93faf65d9db697cd1d61b41653305dfbd9ab0dbae0f08ef5045c0c6ce715ce3f`.
- Package payload SHA-256:
  `ccb8f631150081ebf605a2b5c671e80cdb57175b6f8f6089c16b113d028ae726`.
- Installed `pg_trickle.so` SHA-256:
  `e5b5b232a6a225d8e91aed5db5876a057aeaf3bd48297fcadeaa9a78727fdda8`.
- Exact candidate package archive, raw per-configuration reports, installation
  attestations, SQL artifacts, and logs are in
  [`attempt-01-hosted-tier-b-run-52322365389`](attempt-01-hosted-tier-b-run-52322365389/).

| Configuration | Result | Failed | Skipped | Retries | Exclusions |
|---|---:|---:|---:|---:|---:|
| PostgreSQL 18.7, TimescaleDB 2.31.2 | 35/35 | 0 | 0 | 0 | 0 |
| PostgreSQL 18.7, TimescaleDB 2.32.1 | 34/35 | 1 | 0 | 0 | 0 |
| PostgreSQL 18.7, TimescaleDB 2.32.3 | 35/35 | 0 | 0 | 0 | 0 |
| PostgreSQL 18.7, TimescaleDB absent | 6/6 | 0 | 0 | 0 | 0 |

The 2.32.1 failure was in
`test_timescaledb_cdc_rebuild_fences_dml_before_function_replacement`. After
insert-only DML, the runtime selected its valid `APPEND_ONLY` differential
fast path while the assertion required the effective mode to equal
`DIFFERENTIAL`. The same test already allowed either effective mode for an
earlier insert-only refresh, and diagnostics describe `APPEND_ONLY` as an
informational fast path. The correction in `8281a6c4906fbc68a7415896a5296bf1f01d5038`
allows either effective mode while continuing to require requested mode
`DIFFERENTIAL`, a completed differential action, a non-FULL strategy, no full
fallback or reinitialization, and exact native-reference equality. No runtime
behavior changed.

The failed first result remains visible here. It is not erased by the
corrected-candidate run below.

## Corrected candidate: run 52325681169

- Workflow: [TimescaleDB compatibility run 52325681169](https://github.com/trickle-labs/pg-trickle/actions/runs/52325681169).
- Candidate: `8281a6c4906fbc68a7415896a5296bf1f01d5038`, based on current main
  `9421b2fd8fff5572fc5ff7aad6a98848343842f9`.
- Platform: Linux AMD64, PostgreSQL 18.7, development package version 0.111.0.
- Candidate archive SHA-256:
  `5b493b74e7aca8178c507b65b24751340b93d3263407fd2097e2ff66885d59a0`.
- Package payload SHA-256:
  `fe2b84e6bafe783e14dc043335a6d477dd00cdb6f5fa187d2cd90f88e2b02e6b`.
- Installed `pg_trickle.so` SHA-256:
  `e5b5b232a6a225d8e91aed5db5876a057aeaf3bd48297fcadeaa9a78727fdda8`.
- The candidate package archive, all raw reports and logs, installation
  attestations, SQL artifacts, and policy evidence are in
  [`attempt-02-hosted-tier-b-run-52325681169`](attempt-02-hosted-tier-b-run-52325681169/).

| Configuration | Task image ID | Pinned upstream image digest | Cases | Failed | Skipped | Retries | Exclusions | Qualified lifecycle capabilities |
|---|---|---|---:|---:|---:|---:|---:|---:|
| PostgreSQL 18.7, TimescaleDB 2.31.2 | `sha256:1e1cba98cb254f7dffbc84b0f09f672895be2c878a4b92ff39a6af5368cae77d` | `sha256:e3777b7d120cd448606f32b3e1fd020d9931c32f7a63f3d3dff51cb560b61d6e` | 35/35 | 0 | 0 | 0 | 0 | 20/20 |
| PostgreSQL 18.7, TimescaleDB 2.32.1 | `sha256:15e89bc71a12a5a4559195f79f54c15f58c2af12b1463d912d7390748e681b09` | `sha256:8168160432bbbbf89aa6147bb8cf3a6bdb292dad939b22927a60327bb6b067b2` | 35/35 | 0 | 0 | 0 | 0 | 20/20 |
| PostgreSQL 18.7, TimescaleDB 2.32.3 | `sha256:b42df3d8c924311446c3895f3d44950fe51bfc132db086b7438fedfea992b0a5` | `sha256:cc6bd9c12357c7434219f0be607d7731fe19a68e529d1d97ac58077505ab1067` | 35/35 | 0 | 0 | 0 | 0 | 20/20 |
| PostgreSQL 18.7, TimescaleDB absent | `sha256:df8ccac05f52e39552e9e81bdec5ae9c7e0c361a6da3af87c506c3d904cdee3c` | `sha256:ece55f7868da684e400f82f1030a050718adbdd65c23aa500c486f6e2950dc0f` | 6/6 | 0 | 0 | 0 | 0 | n/a |

All 111 required cases passed. Each TimescaleDB row includes all six PR 3C
composition witnesses and qualified all 20 lifecycle disposition contracts.
The native control row passed all six selected cases. The workflow dispatch
was:

```sh
gh workflow run timescaledb-compatibility.yml \
  --ref codex/timescaledb-sql-lifecycle-3c -f tier=B
```

The workflow's package job built the exact candidate package once, and its
isolated configuration jobs each verified the package and installed hashes
before running the exact required case list with zero retries.
Each configuration used an isolated hosted runner; its local image tags were
scoped to that runner, and no shared local image tags were modified.
