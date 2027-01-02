# Preserved failed attempts

These attempts occurred before, or during setup of, the successful selected
witnesses. They are not test passes and are excluded from the result counts.

- Initial Testcontainers launch asked Docker Hub for the task-local
  TimescaleDB image and failed with a pull-access error before the test began.
  The raw output was not retained. Runs were then executed using a
  task-scoped running container and the harness's PGT_FULL_E2E_PORT mode.
- Two nextest JSON reporter setup attempts failed before test startup. Their
  stderr output is retained in nextest-json-without-feature.stderr.log and
  nextest-json-invalid-version.stderr.log; the JSON output files are empty.
  The successful runs use normal nextest text output.
- The first normal-package build used the mutable pg_trickle_builder:pg18 tag.
  It resolved to the separately owned AMD64 image
  sha256:bcd955f0be91920f9080d1efc4399dc5376341fd1db0fa175a96544545d5fd92
  while targeting linux/arm64. Docker warned about InvalidBaseImagePlatform.
  The produced image contained pg_trickle.so, but PostgreSQL failed during
  initialization with: could not load library
  "/usr/lib/postgresql/18/lib/pg_trickle.so": ... cannot open shared object
  file: No such file or directory. The raw build output was not retained.
  This image is not counted as production-package evidence.
- A rebuild using the immutable ARM64 builder ID directly failed before
  compilation because Docker treated sha256:bc797... as a remote image name
  and returned pull access denied. It was retried with the same image ID under
  a unique task-owned tag; the shared mutable tag was left unchanged.
- The initial unit-test invocation used system Python 3.9 and failed in a
  generated-schema script on unsupported union type syntax. After selecting
  the repository's Python 3.15 environment, the sandbox run hit socket
  PermissionDenied failures; the host run then passed 2,872/2,872.
- The sandbox Python script suite hit denied ps and /dev/fd access. The host
  rerun passed 676 tests with one skip. The raw sandbox output was not
  retained.
- `just check-docs-drift` first used the system Python 3.9 and failed on the
  script's `Path | None` type annotation. Rerunning with the repository's
  Python 3.15 path completed the generated-catalog checks successfully.
- An early cutoff-oracle comparison used every materialized result column,
  including internal output columns that the independent reference did not
  contain. Its raw 2.31.2 failure is retained in
  2.31.2-lock-oracle-column-mismatch.log. The comparator was corrected to
  compare the query's public bucket and count columns.
- An initial lock test expected a source INSERT to finish while protected
  refresh locks were held. The bounded wait failed, showing that the existing
  source SHARE lock blocks RowExclusive DML through transaction commit. Its raw
  output is retained in the [lock evidence attempts](../../v0.112.0-stageb1-locks-baee8e8/attempts/pre-fix-dml-blocking-assumption.log);
  the corrected test observes the blocking PID and lock, commits the
  protected transaction, and verifies the insert and its CDC row then complete.

The image, reporter, and Python failures above are setup or infrastructure
failures. The two test failures were test-oracle/assertion defects; both were
preserved, fixed, and followed by passing selected witnesses. The later ARM64
package and hook-exclusion result are recorded in the parent evidence file.
