# Final file-only verifier check · 26 December 2026

**PASS for these files and this mount.** The owner authorized one final file-only diagnostic of up to 30 minutes, with a conditional first database pair only on safe admission. Clock start 11:26:13 UTC. See closeout.utc for the evidence cutoff. No database, live extension or replay. The [previous block](../1852-index-order-admission-20261226/README.md) stands for the old verifier.

## Result

A native generator supplied two binary COPY streams of 3,551,000 occurrences each with the 62-field wire layout, bounded V3 identities, branch ranges and exact numeric and text widths. It used a constant timestamp and contiguous synthetic keys. The right permutation steps by 7,919, coprime to the count. Both sides independently produced 2,719,989,057 framed bytes in 41 runs each. Maximum framed length was 768 bytes. The complete binary merge returned **zero missing and zero extra** in 65.693 s including generation, sorting, writes and reread. This is not the time for PostgreSQL to evaluate or emit those rows.

The pinned [Stage A](../1852-probe-20261226/README.md) comparator now requests discard of each fully consumed 1 MiB window and the final tail at EOF. Exact ordering, duplicate handling, exhaustion checks and caps remain. The separate FILE_TEST build records a right manifest and permits the controlled interruption on those same files. The normal build checked reordered duplicates, a multiplicity change, NULL versus empty, a differing final byte in a wide value, exact unmatched byte streams (3 each way), and truncated input rejection. An external TERM during the second read after the 500,000-pair marker produced status 143, no result, no remaining process and scratch removal within 0.080 s of the signal.

| Metric | Observed |
|---|---:|
| Verifier peak RSS / address-space limit | 68,760 KiB / 256 MiB |
| File counter, sampled maximum | 92,647,424 B |
| Lifetime group peak / including outside reserve | 153,669,632 / 690,540,544 B |
| Scratch sampled on host | 5,440,275,560 B |
| Watch samples / maximum gap | 2,626 / 63.755 ms |

No memory events. With the earlier 3,682,250,752 B indexing peak added as a separate sensitivity, the sum is 4,372,791,296 B, leaving 2,069,659,648 B under 6 GiB. This is not a simultaneous database observation. No guaranteed eviction credit. Keep the 8 GiB absolute ceiling, 6,656 MiB group limit with no swap and 512 MiB outside reserve. The file-only guard stopped eligibility at 2 GiB group peak to protect that sensitivity. The guard uses the Stage A columns plus available bytes on the evidence filesystem.

## Binding and reproduction

Stage A source digests are in PIN. See changes.diff, guard.c, build.sh, generator.c, window.c, controls.py, execute.py, tools/control.sh and tools/test.sh for the executed experiment. The amd64 image from iid used a Bash entrypoint, no network and no database. Linux arm64 helpers were built using the recorded builder digest. Commands were `bash build.sh`, `python3 controls.py`, `shasum -a 256 -c campaign.sha256` and `python3 -u execute.py`. Executables are excluded, with their verified hashes retained.

Docker rejected an APFS mount before launching any workload (exit 125, recorded under startup). The empty image was detached and removed. The single actual workload used Docker’s ordinary shared directory with 3 GiB per side enforced in the writer, an early 6.75 GiB host stop and 7 GiB scratch limit. No PostgreSQL storage shared that directory. A database pair still needs its own enforceable storage quota and timing forecast. No second optimization run.

From this directory, reproduce without Docker or executing a workload.

```sh
shasum -a 256 -c MANIFEST.sha256
work=$(mktemp -d)
tar -xzf raw.tar.gz -C "$work"
(cd "$work" && shasum -a 256 -c archive.sha256 && python3 analyze.py > computed.json)
cmp "$work/computed.json" analysis.json
```
