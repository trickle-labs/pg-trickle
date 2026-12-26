# Stage B · Interrupted control, 26 December 2026

**INCONCLUSIVE.** One attempted control, zero completed controls, zero treatments. The active resource monitor exceeded the permitted sample interval during setup. No diagnostic index was built. [Result and decision](../../../../plans/performance/REPORT_FULL_REFRESH_INDEX_ORDER_RESULT.md) · [File-only pass](../1852-file-merge-20261226/README.md) · [Earlier admission decision](../1852-index-order-admission-20261226/README.md).

The owner approved one final file-only diagnostic and, conditional on success and safe budgeting, a single index-order pair under the [existing timing and resource limits](https://github.com/trickle-labs/pg-trickle/issues/1852#issuecomment-8091349329). This is a closed record. Never execute the archived driver from this evidence.

## Inspect offline

Verify from this directory with Python 3.12 or newer. The audit expects the original failure. Null paired metrics indicate absent measurements.

```sh
shasum -a 256 -c MANIFEST.sha256
work=$(mktemp -d)
tar -xzf raw.tar.gz -C "$work"
(cd "$work" && shasum -a 256 -c archive.sha256 && python3 summarize.py arm-04 > computed.json && python3 audit.py computed.json && python3 models.py computed.json > paired.json)
cmp analysis.json "$work/computed.json"
cmp models.json "$work/paired.json"
cmp control.forecast "$work/control.forecast"
```

- `commands.txt`, `PIN`, `iid`, `pair.py`, `harness.diff` and `attempt-4.log` identify the invocation, inputs and failure. The terminal guard event appears in `arm-04/events.jsonl` and the last sample of `arm-04/watch`. See [Stage A](../1852-probe-20261226/README.md) for the unchanged 13-field watcher format. The summary's zero signed writer count excludes fixture setup rows. No timed interval began.
- `admission.md`, `file_result.json`, `prior_forecast.json`, `forecast.py` and `control.forecast` preserve the inputs and planning calculations. The admission script used the live quota volume and UTC deadline. Review that arithmetic offline without running its live checks. Native executable digests verified at invocation are in PIN. The archive includes source and excludes executables.
- `arm-04/server.log.gz` includes the setup ShareLock, autovacuum cancellation, guard stop and fast shutdown. `files.tsv.gz` inventories the interrupted database. `cleanup.log` records disposal. The watch peak and event counters survive. The failed sample interval disqualifies the arm regardless of its reported memory high water.

Budget clock started 11:32:23 UTC. The attempt began at 11:37:51 UTC. Controller cleanup logged at 11:41:14 UTC and private volume disposal finished by 11:41:44 UTC. The attached cutoff covers local archiving and verification. No additional execution is authorized.
