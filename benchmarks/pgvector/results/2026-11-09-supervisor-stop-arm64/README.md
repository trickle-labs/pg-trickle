# Supervisor stop and recovery smoke test

The first local test used supervisor commit `797bd37bda8c86fee8bb44a0fd76f45425ed15fa`.
After a request was claimed while a table lock was held, stopping the
supervisor with SIGTERM left the worker backend active beyond the 15-second
test limit. The [failure log](../../../EVIDENCE_ARCHIVE.md) is retained.

The fix at commit `255439e35a870bec1c4a5d209dc370fa6fa8cc2b` sends SIGINT
to active `psql`, which requests server-side query cancellation. The expanded
test witnesses the reindex blocked by the held lock before stopping the
supervisor, requires the backend to exit while the lock is still held, then
restarts with MAINTAIN revoked. The request stays unclaimed until access is
restored. The test advances the persisted cooldown explicitly to avoid a
real-time wait, then verifies retry success, a valid target index, unchanged
unrelated index filenode, and the committed corpus against its defining query.

The test passed with PostgreSQL 18.6 and pgvector [0.8.1](../../../EVIDENCE_ARCHIVE.md)
and [0.8.7](../../../EVIDENCE_ARCHIVE.md) on Linux ARM64 Docker on an Apple M1 Pro. The
development image IDs were
`sha256:620d26b64447b4dce1960f8fca396b6f4b2b985763cb4f75cb67d42d45261212`
and `sha256:bc4a6094c8c84a38acb7c56ef4663be620067cedccd4f6fc5bbf67efbcb6ff8c`,
respectively. Both used the pg_trickle library SHA-256
`de9d0d7e81f058ad67014a70aded4119733cf23990fb3d2def33b3b2e24ced6f`.

This checks graceful supervisor shutdown during a blocked operation, not
abrupt supervisor death, database restart, or natural cooldown duration. The
images are development builds rather than the final release artifact.

The same test was extended from commit `def38de1` to insert a source row and
refresh the stream while the reindex is blocked, then assert that the new row
is visible before canceling the worker. It passed with the same development
images for pgvector [0.8.1](../../../EVIDENCE_ARCHIVE.md) and [0.8.7](../../../EVIDENCE_ARCHIVE.md).
This is one controlled concurrent write and refresh, not a sustained-load test.

The test was extended from commit `19931bf3` to kill the active `psql` child
with SIGKILL during another blocked rebuild while the supervisor remains
running. With a ten-second statement timeout, the backend exited and the
request became INTERRUPTED with a cooldown. It remained interrupted during a
two-second observation; the test then advanced the cooldown explicitly and
verified supervisor retry, a valid rebuilt index, the untouched unrelated
index and exact corpus contents. It passed on the same development images for
pgvector [0.8.1](../../../EVIDENCE_ARCHIVE.md) and [0.8.7](../../../EVIDENCE_ARCHIVE.md).
The 0.8.7 test also passed with scripts extracted from a
[release-layout smoke archive](../../../EVIDENCE_ARCHIVE.md), not the
final candidate archive.
This tests worker-process death, not abrupt death of the supervisor or a
database restart, and does not measure the full natural cooldown period.

The one-request worker's concurrent-rebuild test was extended from commit
`650c095f` to run HNSW and IVFFlat separately. While each rebuild waited for
an old snapshot, five committed source writes and refreshes completed and
separate readers used the ANN index to find each new row. The final corpus
matched its defining query. The test passed using worker SQL extracted from
the release-layout smoke archive with pgvector [0.8.1](../../../EVIDENCE_ARCHIVE.md)
and [0.8.7](../../../EVIDENCE_ARCHIVE.md). With the operator root set to a nonexistent
directory, the [negative control](../../../EVIDENCE_ARCHIVE.md) failed to open
the worker script instead of falling back to the checkout. These are short
controlled concurrency tests, not sustained-load or final-archive evidence.
The shared threshold-script helper also passed its
[0.8.7 test](../../../EVIDENCE_ARCHIVE.md) using the extracted payload.
