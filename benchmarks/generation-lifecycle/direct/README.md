# Direct generation in an isolated installed extension

This experiment continues the [installed adapter and its negative results](../RECOVERY.md). The driver calls the installed manual Shadow FULL worker. PostgreSQL's physical engine table anchors pg-trickle's real trigger-captured dependencies and change buffer. The serving view chooses a partition from the transaction's MVCC pointer. During the experiment the engine is immutable after initialization. Two ordinary downstream differential stream tables consume the parent's real signed output buffer.

## Reproduce

From the repository root with the Docker builder described in [the original experiment](../README.md), build the disposable image. The overlay accepts only a marked archive. The extension source is pinned. Use the Dockerfile from the measured revision. Run the small fixture with assertions enabled before running the wide fixture.

```sh
bash benchmarks/generation-lifecycle/direct/build.sh
cd benchmarks/generation-lifecycle
python -m pip install -r requirements.txt
PYTHONPATH=. python -u direct/run.py small
PYTHONPATH=. python -u direct/run.py small --duplicate
PYTHONPATH=. python -u direct/run.py wide
```

The archive selectively enables the existing manual Shadow worker and the phases it invokes. The checked-in extension code, locked defaults and dispatcher retain #1721. The test image is disposable. It changes the manual entry point to accept only the fixture's public.engine and permits the exact fixture view dependency on that engine.

## Publication and recovery

The real Shadow helper fences writers, exports a snapshot, and commits a retention pin. The builder imports the snapshot and bulk inserts direct query output and native row identities into the registered leaf. The driver builds five indexes concurrently on the private leaf while the worker waits between transactions. This enables PostgreSQL to finish concurrent index validation without waiting on the worker's snapshot. The driver adds a validated constant generation constraint before publication. The Shadow catch-up applies the real captured writes against the pinned frontier.

Shadow stages the signed old/new comparison against the previous serving generation. The cutover reuses the topology and frontier checks and the signed CDC insert with its publication LSN. The test finalizer attaches the new leaf, updates the pointer, deletes the previous witness, advances the same pg-trickle frontier, and completes refresh history in one transaction. Source changes outside the chosen catch-up frontier remain for a later refresh. The driver checks the engine OID and filenode across publication.

The harness kills its disposable server during bulk construction, during a concurrent index build, after the uncommitted pointer change, and during disposal of a detached generation. It checks logical state, reaps registered objects with PostgreSQL and checks for nonzero unmapped storage before admitting another build. It never removes raw files. The engine anchor remains permanently allocated in this fixture. The experimental adapter covers successive FULL publications and downstream differential consumption. Ordinary parent differential refresh is outside that contract because it still targets the engine anchor.

The subsequent [scheduled lifecycle experiment](SCHEDULED.md) uses native worker jobs and a separate, bounded storage contract.
