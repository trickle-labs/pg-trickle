# Consistency group scaling (#1672)

`measure.rs` imports `src/dag.rs` with backend stubs and an instrumented system
allocator. For each shape it warms the topological cache and grouping once,
then reports the median of five grouping calls and the maximum additional live
allocated bytes during a call (excluding the graph and cached order). This is
an isolated Rust measurement, not scheduler or PostgreSQL latency. The counter
uses requested allocation sizes, not allocator overhead or process RSS.

To measure a revision, substitute an absolute path to its `dag.rs` into the
`DAG_PATH` placeholder, compile with `rustc --edition 2024 -O`, and run the
result with `<chain|flat|wide|overlap> <size>`. The wide shape has one source,
N branches and one convergence; overlap adds a second convergence over the
same branches. `benches/consistency_groups/mod.rs` also provides Criterion
fixtures via `cargo bench --bench scheduler_bench -- consistency_groups`.

On Apple Silicon, Rust 1.100.1, baseline `16f18b438d57c1a579ac33bbea698249c6fc018f`
and the measured candidate (`src/dag.rs` SHA-256
`624c20d0b117de76727d7f59304dcf30ef8e92872d8ea5d11c1b6788338a79a3`;
subsequent edits change tests only), measured in nanoseconds and bytes:

| Shape | Size | Baseline ns | Candidate ns | Baseline peak bytes | Candidate peak bytes |
|---|---:|---:|---:|---:|---:|
| chain | 500 | 6,699,375 | 222,000 | 3,592,220 | 106,392 |
| chain | 1,000 | 26,495,625 | 469,833 | 14,193,916 | 212,760 |
| chain | 2,000 | 101,153,208 | 983,750 | 56,426,172 | 425,496 |
| flat | 500 | 324,542 | 223,875 | 141,996 | 106,392 |
| flat | 1,000 | 690,291 | 460,292 | 283,884 | 212,760 |
| flat | 2,000 | 1,396,583 | 1,002,667 | 567,660 | 425,496 |
| wide | 64 | 9,378,042 | 847,292 | 414,632 | 29,316 |
| wide | 128 | 70,874,083 | 3,214,000 | 1,615,528 | 57,924 |
| wide | 256 | 536,953,959 | 12,631,333 | 6,376,616 | 115,140 |
| overlap | 64 | 18,754,333 | 1,633,791 | 805,936 | 33,760 |
| overlap | 128 | 133,023,417 | 6,317,375 | 3,184,560 | 66,720 |
| overlap | 256 | 1,076,964,000 | 24,659,334 | 12,660,400 | 132,640 |

Doubling wide fan-in from 128 to 256 took 3.93× instead of 7.58× in this
sample. Chain peak allocation doubled rather than quadrupled. Graphs containing
fan-in still construct transitive ancestor sets, which can be quadratic in
other shapes; the pair comparison remains quadratic in width.
