# Scheduled wide preflight

The base is `e7793966464b1b631dba4acc28ddac3423461fb9`. The unchanged
scheduled image is `sha256:4c9a5666a7c0118e932fe48f0bee43f73f75862b189b54d3f5c7f3805d1ab0de`.
The temporary Python environment used `testcontainers==4.15.0` and
`psycopg[binary]==3.3.10`. The preflight container was limited to 3 GiB memory
and four CPUs. The existing fixture populated 20,000 rows and 61 columns on
PostgreSQL 18.7 in 11.594 s. Database size was 227,137,215 bytes. Its locked
default was confirmed. The scheduled overlay's 64 MiB database cap and 16 MiB
reservation cannot admit this dataset.

The Docker VM reported 792,148,452 KiB free and the host about 177 GiB free.
Other containers were running, so neither figure is dedicated capacity.
The 3 GiB experimental cap, 768 MiB per-generation reservation and 7.5 GiB
minimum free-storage requirement are predeclared test bounds. They are not
measurements or production limits. Actual file, WAL and temporary usage must
be measured separately. A single installed smoke cannot establish the
availability criteria.

The first image build was deliberately cancelled when the allocation crash
barrier was added to the isolated overlay. The following build log is
`/private/tmp/pg-trickle-1739-wide-build-first.log`. An initial Python syntax
check attempted to create its cache outside the writable sandbox and failed;
an in-memory AST parse passed. The initial sandboxed dependency download also
failed DNS, followed by a successful isolated-environment installation.

## First scheduled FULL smoke

The first adapted image build completed from the isolated `e7793966` checkout.
Its image digest was `sha256:b8b33b43269652588b3e3be1d6e10037309d95b010b4f18146a59d574177056c`.
The first run is retained at `/private/tmp/pg-trickle-1739-wide-smoke-first.log`
and its exact driver at `/private/tmp/pg-trickle-1739-wide-smoke-first.py`.
The test used PostgreSQL 18.7, two native workers, a 3 GiB container and four
CPUs. Setup reported 20,000 rows, 61 columns and 443,881,151 database bytes.

Before the eventual completion, a live SQL query of `pgt_shadow_builds`
showed builds 1 through 8 as `FAILED` with
`SHADOW_SNAPSHOT_TIMEOUT: shadow snapshot handoff aborted`. Build 9 was
`COMPLETED`. Scheduler jobs likewise showed retryable failures and exhausted
retries, while the unrelated stream continued issuing refreshes. The cause of
the timeouts was not captured. A query for a guessed GUC name failed because
that parameter does not exist. No assertion rerun or successful status may
erase these failures.

The driver later observed receipt `(9,60,9)`, compared all 61 visible user
columns with the source query, and checked the five index definitions. Total
elapsed observation was 80,570.195 ms. The database measured 664,876,735
bytes at that point. These numbers include native retries and must not be
reported as a clean first-attempt FULL. The smoke did not compare row IDs,
collect frontier-aligned silver/gold output, or measure the full availability
and recovery matrix. The driver exited zero after the eventual completion;
that exit is not a qualification pass.
