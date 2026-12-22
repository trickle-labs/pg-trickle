# Criterion release qualification

The release gate compares the current benchmark binaries with the most recent
published source version listed in the release contract. For v0.111.0, that
contract must list v0.110.0; `run_release_criterion.py` selects the greatest
version in `source_versions` and checks out its published tag.

## Measurement protocol

The runner builds the baseline and candidate in separate worktrees and Cargo
target directories on one native Linux/AMD64 host. It measures all selected
Criterion targets in this fixed order:

```text
candidate, baseline, baseline, candidate, candidate, baseline
```

Each invocation uses the existing `BENCH_QUICK=1` settings: 100 samples, a
5-second measurement, and a 1-second warm-up. There are three adjacent
baseline/candidate pairs, with each side measured first in one pair and second
in another. Builds are cached only within their own worktree. Runs are never
retried or selected based on their result.

For each benchmark, the comparison takes the median of the three paired
absolute deltas and the median of the three paired relative changes. The
existing gate remains a relative increase **greater than 10%** and an
absolute increase **at least 250 ns**. Both conditions must hold for the
aggregated comparison to be a regression. If any individual pair meets both
conditions while the aggregate does not, the result is **inconclusive** and
blocks qualification. Missing, malformed, non-finite, incomplete, or
benchmark-inventory-mismatched measurements are **invalid** and also block
qualification. Valid unfavorable samples are retained and included.

Candidate-only benchmark names are listed in the report. Every baseline
benchmark must appear in all candidate repetitions; dropping one invalidates
the comparison.

## Provenance and retained evidence

Each Criterion measurement records these top-level fields:

```json
{
  "status": "pass | regression | inconclusive | invalid_measurement",
  "provenance": {
    "schema_version": 1,
    "baseline": {"release_version": "...", "ref": "...", "commit": "...", "builds": {}},
    "candidate": {"commit": "...", "builds": {}},
    "environment": {
      "runner": {}, "host": {}, "toolchain": {}, "build": {}, "workflow": {}
    }
  },
  "raw_evidence": [{"path": "...", "size_bytes": 123, "sha256": "..."}]
}
```

The environment records the CPU model and available topology, architecture,
observable provider and runner class, OS/kernel, Rust and Cargo versions,
Criterion version, Cargo profile configuration, flags, target features, and
Cargo lock/config digests. Each side's build record includes the Criterion
version, features, lock digest, and SHA-256 of every benchmark executable.
The raw archive keeps every run's complete Criterion output and runner log.
The release assembler verifies the protocol, candidate identity, build
inventory, raw archive checksum, and native Linux/AMD64 execution identity
before accepting a release shard.

The shared `provenance.baseline`, `provenance.candidate`,
`provenance.environment.workflow`, and `raw_evidence` fields are also the
identity and checksum fields for targeted recovery and publication-only
consumers. The release package digest remains recorded by the qualification
assembler alongside the benchmark build identities.

## Historical v0.110.0 evidence

The existing single-pass gate produced different benchmark failures on
successive runs:

| Run | Differential operators | Refresh | Compared |
|---|---:|---:|---:|
| [50693071903](https://github.com/trickle-labs/pg-trickle/actions/runs/50693071903) | 5 failures / 46 | 0 / 67 | 113 |
| [50712679908](https://github.com/trickle-labs/pg-trickle/actions/runs/50712679908) | 0 / 46 | 3 failures / 67 | 113 |
| [50746760657](https://github.com/trickle-labs/pg-trickle/actions/runs/50746760657) | 0 / 46 | 0 / 67 | 113 |
| [50874873675](https://github.com/trickle-labs/pg-trickle/actions/runs/50874873675) | 0 / 46 | 0 / 67 | 113 |

The retained reports use the same v0.109.0 baseline tag. Recalculating the
median change in baseline estimates across each successive pair of reports
gives:

| Earlier → later run | Differential-operator baseline | Refresh baseline |
|---|---:|---:|
| 50693071903 → 50712679908 | +58.80% | −21.67% |
| 50712679908 → 50746760657 | +10.94% | +46.96% |
| 50746760657 → 50874873675 | −0.56% | +0.14% |

Each percentage is the median across benchmark labels of
`later baseline_ns / earlier baseline_ns - 1`. The old artifacts identified
only the `ubuntu-latest` runner label and runner instance, not CPU model,
topology, toolchain, or image version, so these differences cannot be
attributed to a specific hardware or software change. The original reports
and artifacts are unchanged. The v0.110.0 tracker separately records a
23–24% baseline shift in its P5 slice.

## Validation and operating cost

`Criterion methodology` runs the A/A protocol on Ubuntu 22.04 and 24.04
hosted Linux/AMD64 classes for both full benchmark targets. Each A/A pair
uses the same source commit built independently in separate worktrees. The
same workflow runs malformed/incomplete evidence checks and deliberate
comparison controls: identical estimates pass, a repeated 15% and 301 ns
slowdown fails, a sub-floor change remains visible but does not fail, and a
single discordant material pair is inconclusive. These controls exercise the
comparison policy; they do not claim an engine-level injected slowdown.

Hosted A/A outcomes, observed within-run spread, and wall-clock cost are
recorded here after the methodology workflow completes. Release qualification
continues to use native Linux/AMD64. The A/A workflow is methodology
validation only; it does not start v0.111.0 release qualification.
