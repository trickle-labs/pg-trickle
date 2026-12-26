# Architectural Reassessment: Non-Monolithic Availability-Preserving FULL Refresh

**Status:** Advisory research reassessment, 26 December 2026. **No database workload, production code change, qualification execution, or gate relaxation occurred.** `pg_trickle.full_refresh_strategy` remains `'locked'`, Shadow FULL remains contained, **Experiment 1 remains FAIL**, **Experiments 2–5 remain BLOCKED**, and same-heap monolithic feasibility remains inconclusive.

**Baseline and lineage:** Branch `research/1519-non-monolithic-architecture-reassessment` descending from `71746c10d0d0d952a9d8af2ae12f8a2cf7cbf01a` (which preserves all prior research reports and artifacts from `2a559795`, `f2d4d07f`, `39d0cd14`, `86fc7332`, `5bd77750`, and `b4a4322c`). Runtime source inspected against pinned baseline `f28cef3e04b97fc7bebab8a1a7d5404912882887`; current `origin/main` observed at `ccb6c03481d2e8392516bae130c9d70de7e6af9d` (independent TimescaleDB work `#1847`/`#1849`, unrelated to `#1519`).

**Authoritative links:** [Availability-preserving FULL programme (`#1519`)](https://github.com/trickle-labs/pg-trickle/issues/1519) · [Original field workload (`#1486`)](https://github.com/trickle-labs/pg-trickle/issues/1486) · [Phase 4 qualification (`#1561`)](https://github.com/trickle-labs/pg-trickle/issues/1561) · [Phase 5 eligibility (`#1562`)](https://github.com/trickle-labs/pg-trickle/issues/1562) · [Phases 6–8 (`#1800`–`#1802`)](https://github.com/trickle-labs/pg-trickle/issues/1800) · [Wayfinder decision map (`#1842`)](https://github.com/trickle-labs/pg-trickle/issues/1842) · [Experimental qualification tracker (`#1846`)](https://github.com/trickle-labs/pg-trickle/issues/1846) · [Draft failure report (`#1848`)](https://github.com/trickle-labs/pg-trickle/pull/1848)

---

## 1. Executive Recommendation

**Final Decision: GO for a non-monolithic same-heap architecture.**

Changing the question from *"How can we build the replacement generation faster?"* to *"Can we avoid constructing and reconciling the entire replacement generation within one bounded interval?"* reveals that monolithic frozen-live construction fails simultaneously against **three coupled mathematical walls** (the 5M frozen-live output-image cap, the 2 GiB pinned physical CDC cap, and the ten-round catch-up / 46.7 GB wide-diff wall), and that advancing the live generation alone (Phase 6 without breaking monolithic construction) still breaches the 2 GiB CDC pin before Round 1 begins.

A materially different same-heap mechanism — **Family A2: Rolling Key-Range Unit Construction with Independently Advancing Live on a Single Logged Heap (`relkind = 'r'`)** — breaks all three walls simultaneously for **partition-decomposable queries** (scans, filters, projections, key-partitioned `UNION ALL` such as `#1486`'s `silver.umsatzstatistik`, and partition-key-colocated joins/aggregates), while preserving the existing PostgreSQL plain-table contract, exact multiset semantics, and explicit fail-closed `locked` FULL / `defer` handling for non-decomposable queries:

1. **Bounded per-unit snapshots instead of one 756-second snapshot:** The candidate heap is constructed in $m$ disjoint, exhaustive key-range units ($R_1, \dots, R_m$, e.g., $m = 25$ units of ~1M rows each, ~30–40 s per unit) rather than one monolithic 25M-row snapshot. Each completed unit is maintained incrementally via an order-preserving pre-created `__pgt_row_id` B-tree (`sc0`), and `candidate.pin_frontier` advances from $F_{u-1} \to F_u$ after each unit commits.
2. **Independently advancing live generation brought forward (`#1800`):** Because a frozen live table would still pin source CDC at $F_{\text{old}}$ and accumulate $>5\text{M}$ output differences, `live` must continue ordinary `DIFFERENTIAL` refreshes throughout construction. Together, advancing `live` and rolling unit frontiers cut peak pinned CDC from **7.45–9.70 GB** (and $>2.26\text{ GiB}$ even in monolithic moving-live) down to **~0.12–0.29 GiB** (subject to partitioned CDC buffers or verified vacuum reclamation) and cut cutover publication diff from **18,090,002** images down to **~50,000–150,000** images for same-query rebuilds.
3. **Interleaved reporting-index waves and unit-scoped exact reconciliation:** Building reporting indexes `sc1..sc4` in short interleaved waves (`~38–49 s` per wave with catch-up between waves) drops the final catch-up starting queue from 6.5M rows to `~190K–250K` rows — converging within 10 rounds (`9,668–9,800 ≤ 10,000`) at 5,000/s even at the historical 7,675/s replay rate without assuming the unproven 11,000/s rate. Computing exact multiset differences per 1M-row unit (`<1 GiB` temp, ~10–14 s/unit) and reconciling subsequent committed deltas via the `#1845` bag identity eliminates the 3,322 s / 46.7 GB monolithic wide comparison.

**Honest limitations and required owner decisions before any new experiment:**

- **Not a free pass under existing gates:** Family A2 requires explicit owner authorization to (1) **supersede the frozen-live Phase 4 gate** (`#1844`/`#1845`) by bringing `#1800` (independently advancing live) into the core architecture and explicitly narrowing query eligibility to partition-decomposable queries; (2) choose the **per-unit snapshot boundary contract** (either permitting bounded periodic `<100 ms` per-unit `SHARE` fences under `#1561` with a cumulative cap, or upgrading `changes_<oid>.source_xid` to non-null `xid8` for lock-free unit snapshots — Protocol S2); and (3) authorize ONLY the remediated research harness plus the **smallest decisive 20K/200K falsification experiment (Experiment N1)** before any scale work.
- **Unresolved risks retained as mandatory gates:** Inline `sc0` B-tree insertion overhead during unit loads, physical `pg_total_relation_size` reclamation on source CDC buffers, dual-maintenance throughput margin ($\mu_{\text{cand}}$ under live refresh contention at 5,000–5,500/s and mixed 7,000/s), global 1,800 s wall-clock tightness under serial uniform mixed load (~1,992 s serial vs ~1,134–1,198 s at 2× unit loading), independent **physical crash recovery** (three unresolved 49,152-byte uncommitted leaks), and all five open Shadow safety blockers (`#1643`, `#1644`, `#1645`, `#1646`, `#1649`).
- **Existing production path untouched:** Ordinary `DIFFERENTIAL` plus the `#1503`/`#1504`/`#1516`/`#1540`/`#1556` fixes already resolved the day-to-day ERP outage in `#1486` (25 real ERP days ran 100% differential at 17.4 s mean latency; 1M-row bursts took 57.3 s with 172 ms max wait). If Experiment N1 falsifies A2 or the owner judges the added complexity disproportionate to remaining mandatory-FULL value, the entire `#1519` availability-preserving FULL programme should be suspended cleanly.

---

## 2. Consolidated Evidence and Uncertainty Ledger

Every retained measurement, source identity, and unresolved uncertainty from the prior investigations is preserved without alteration.

| Source / Artifact | Exact Identity | Observed Measurements & Established Facts | Unresolved Uncertainties |
|---|---|---|---|
| **Original field workload (`#1486`, `#1519` c3)** | Real ERP PoC, PG 18.6/18.7, `main` at `05fd0f1`, `3732349`, `a3b807d` | Locked FULL held `SHARE`/`ACCESS EXCLUSIVE` for 500–530 s on 25M rows / 11 GB / 61 cols. After `#1504`/`#1540`/`#1556`/`#1570`/`#1579`, 25 ERP days (266–46,641 rows/day) ran 100% `DIFFERENTIAL` (silver median 162 ms, gold 88 ms, mean latency 17.4 s); 1M-row insert burst ran in 57.3 s with max wait 172 ms. | Does not eliminate blocking on mandatory FULL (drift repair, reset frontier, physical repair, semantic query change). Real ERP load is bursty, not sustained 5,000/s. |
| **Attempt A (25M insert shadow)** | Source `6655a9bf`, PG 18.7, image `sha256:ba010b42...`, special profile (20 rounds, 7,200 s, 16 GiB pin, 1-time Docker RAM exception) | Bulk 756.047 s + 5 indexes 543.638 s = **1,299.685 s** before replay. Bulk plan (`ModifyTable` 755.728 s): serial `Append` 329.701 s, parent-less-child 426.028 s, inclusive shared writes 332.891 s, 0 temp blocks. Catch-up: 14 progressing rounds, 18,027,002 applied in 2,348.928 s (**7,674.6/s**), 8,000 pending, peak pin **7.454 GB** (~412 B/image), 45.0 GB WAL generated (~4.3 GB retained). Wide diff took **3,321.970 s**, spilled **46.716 GB** temp, failed `SHADOW_DIFF_TOO_LARGE` at **18,090,002** signed images vs 5M cap. Failed original wait gate. | Writers stopped at staging; continuing writes through the 3,322 s comparison are unpriced. |
| **Attempt B (25M insert shadow)** | Source `64ae71a8`, PG 18.7, image `sha256:7c9a99fb...`, special profile (20 rounds, 7,200 s, 16 GiB pin, 25M image cap) | Bulk 665.579 s + 5 indexes 509.065 s = **1,174.644 s** before replay. Catch-up: 20 progressing rounds, 23,461,002 applied in 3,561.842 s (**6,586.8/s**; 19,101/s SQL apply only), terminal pending saturated at `≥10,001`, peak pin **9.695 GB** (~413.2 B/image), 54.9 GB WAL generated. Failed `SHADOW_CATCHUP_NONCONVERGENT` before Phase 3.5. 53 writer-to-writer + 132 unresolved extension-wait samples. | Raw bundle private; availability **INCONCLUSIVE**; exact residual and signed count unknown. |
| **Mixed 25M timeout (`#1601`)** | `20261206T211343Z-17829`, worker PID 49824 | Bulk 951.020 s + indexing 664.395 s; staged 8,048,068 + 0 rows in 122.344 s, then stalled for **~91 minutes** until 7,202.620 s timeout with zero completed catch-up rounds. | Exact operation during the 91-minute gap remains unattributed (no completed plan or lock-sample row for PID 49824). |
| **Experiment 1 & Schedule Envelope (`#1846`, `#1848`, `#1850`)** | Commits `2a559795`, `f2d4d07f`; baseline `f28cef3e` | **Experiment 1 FAIL.** At 5,000 net inserts/s, 5M images allow ≤1,000 s (987.4 s with 63K gap). Both 1,175–1,300 s historical builds fail before replay. Ten-round constant-rate model allows only **145 s** (A) or **31 s** (B) initial accumulation. Proposed **300 s** construction and **11K/s** replay are unproved screening assumptions only. | Whether any non-monolithic or parallel construction schedule achieves sustained drain under unchanged budgets. |
| **Bounded 5-lane Construction Screen (`#1851`)** | Commit `39d0cd14`, image `sha256:75795e74...` | 200K mixed pair verified (250,949 rows, 0/0 binary diffs): 10.645 s → 6.179 s (**1.723×**, 34.5% efficiency; load 2.230×, index 1.313×; 21 loader extension waits; last lane skewed 90,984 vs ~40K). 3.551M serial control built in 158.765 s (load 94.709 s, `sc0` 34.834 s, `sc1–4` 20.236 s sum, `ANALYZE` 8.689 s) but aborted during `EXCEPT ALL` verification at **8 GiB + 4,096 B** cgroup peak (5,511 MB top-level temp). **Zero completed large pairs.** Optimistic 5-lane size projection remained **419.31 s**. | Large-scale parallel speedup, write contention, and unverified control oracle verdict remain unknown. |
| **Row-Probe & Index-Order Investigation (`#1852`)** | Commits `86fc7332`, `5bd77750`, `b4a4322c`, `71746c10` | Offline attribution of 3.551M control: **~20.5 s of 34.83 s** in `sc0` was first heap scan (`DataFileWrite` 465/506 samples); subsequent `sc1–4` scanned in 1.61–2.35 s; `sc0` tree load 9.68 s. Historical ratio A leaves only **8.67 s** for all index DDL at ideal 5× load, while carried `sc2–4` waves alone require **9.11 s**. Stage A verifier passed at 20K/200K. Stage B admission initially blocked on reread page-cache charge and 971 s stress time. Final **file-only verifier** compared 3,551,000 records/side (5.44 GB, 82 runs, 0 diffs, 68,760 KiB peak RSS, 92.65 MB file counter, 153.67 MB group peak, ~659 MiB incl. 512 MiB reserve, 79 ms TERM cleanup). Conditional Stage B DB control stopped in setup on **186.160 ms** monitor gap (>100 ms) and logged a **52.254 ms** setup `ShareLock` wait (missing 25 ms `lock_timeout`). | First-scan write attribution (`P→K` vs `K→P`) remains unresolved; file-only verifier pass does not certify large PostgreSQL compliance. |
| **Historical PR `#1711` (Phase 4 experiments)** | Head `59ef6e26` | Direct append saved 9.3% on 200K+100K inserts (5.702→5.170 s), 9.5% sparse mixed, fell back on dense. Segment publication took 11.377 vs 11.473 s. Direct segment reader took 211.273 vs 210.617 ms, blocked writers, and retained 4.35 MB + 115 KB. Stable-OID dense MVCC trial produced 1.255–1.323 GB WAL vs 0.617 + 0.284 GB rename, bloating storage 219.6→657.4 MB. | Direct-reader and segment-publication tracks stopped; narrow diff matching at 25M unmeasured. |
| **Historical PR `#1739` (Generation lifecycle)** | Head `ddba9283`, closeout `#1739#issuecomment-7834733621` | Changing publication pointer left pre-publication catch-up intact: 20K mixed took 51.565 s (shadow) vs 49.587 s (direct) for 11,988 images, scanning 5,994 staged rows 2,994 times (**35,892,072 visits**). Temp row-ID index + stats cut materialization 42.390→7.252 s. Adapter crash leaked 215.6 MB; **three uncommitted allocation crashes left 49,152 unidentified bytes each** (6 × 8 KiB files). Eight snapshot handoff timeouts in wide preflight. | Physical recovery of uncommitted allocations remains independently unqualified; stable-view generation track stopped. |
| **Historical PR `#1720` (Phase 5 draft) & Open Safety Blockers** | Head `8f178e46`; issues `#1643`, `#1644`, `#1645`, `#1646`, `#1649` | Design material for broader eligibility, frozen-contract reinit, and 3-identity generations. All five Shadow-specific safety issues remain OPEN on `main`. | Must be resolved and re-qualified on current `main` regardless of chosen architecture. |

---

## 3. Analysis of the Fundamental Monolithic Reconstruction Constraints

Monolithic construction-and-catch-up fails not from a single slow SQL statement, but from **three coupled structural walls** inherent to building an entire $N$-row replacement from one snapshot while keeping the live table frozen.

### Wall 1: The Frozen-Live Output Cardinality Wall (`D ≤ 5,000,000`)

For exact downstream publication from live bag $A$ (frozen at $F_{\text{old}}$) to candidate bag $C$ (at $F_{\text{cut}}$):
$$D = \sum_{x} \bigl|m_C(x) - m_A(x)\bigr| \;\ge\; \bigl|\,|C| - |A|\,\bigr| = G + \int_{t_{\text{old}}}^{t_{\text{cut}}} \lambda_{\text{net}}(t)\,dt$$
Under the unchanged 5M cap and 1:1 insert projection:
- At $\lambda = 5{,}000\text{ inserts/s}$ and $G = 0$: maximum total elapsed time $T_{\max} = 5{,}000{,}000 / 5{,}000 = \mathbf{1{,}000\text{ s}}$ (with Attempt A's 63,002 starting gap: **987.4 s**).
- At $\lambda = 5{,}500\text{/s}$ stress: $T_{\max} = \mathbf{909.1\text{ s}}$ (**897.6 s** with 63K gap).
- At 5K net + 500 updates + 500 deletes + compensating inserts ($\lambda_{\text{img}} = 7{,}000\text{/s}$ without cancellation): $T_{\max} = \mathbf{714.3\text{ s}}$.

Both historical 25M serial builds (**1,174.6 s** and **1,299.7 s**) exceed $T_{\max}$ **before replay begins**. Faster diff SQL, segment references, or direct readers cannot change this lower bound because $D$ is an information-theoretic property of the two endpoint multisets $A(F_{\text{old}})$ and $C(F_{\text{cut}})$.

### Wall 2: The Pinned Physical CDC Retention Wall (`P ≤ 2 GiB`)

At the empirically observed physical cost of `~412–414 B/image` (Attempt A: 412 B, Attempt B: 413.2 B, 1851 screen: 410–411 B), the 2 GiB (`2,147,483,648 B`) cap accommodates at most:
$$N_{\text{pin,max}} = \frac{2{,}147{,}483{,}648 - 65{,}536}{414} \approx \mathbf{5{,}187{,}000\text{ images}} \;\approx\; \mathbf{1{,}037.4\text{ s at } 5{,}000\text{/s}} \;\;(\mathbf{943.1\text{ s at } 5{,}500\text{/s}})$$
Crucially, garbage collection (`compute_locked_source_safe_gc_lsn`, `src/refresh/shadow_lifecycle.rs:428`) is governed by $\min(F_{\text{live}}, F_{\text{cand}})$:
- Under **frozen live**, `live` pins $F_{\text{old}}$ across the *entire* lifecycle (build + indexing + all catch-up rounds + diff staging + cutover), producing 7.45–9.70 GB in Attempts A and B.
- Under **moving live with monolithic candidate construction (Family B)**, `candidate` itself still pins $F_0$ across the entire monolithic build + indexing (`C`) **plus** Round 1 of catch-up ($t_1 = \lambda C / \mu_{\text{cand}} + h$). Peak pinned images before Round 1 commits are:
  $$P_{\text{peak,B}} = \lambda C \left(1 + \frac{\lambda}{\mu_{\text{cand}}}\right) \times 414\text{ B}$$
  At historical $C = 1{,}174.6\text{ s}$, $\lambda = 5{,}000\text{/s}$, and $\mu_{\text{cand}} = 7{,}675\text{/s}$: end-of-build pin is already **2.26 GiB** ($> 2\text{ GiB}$), and Round 1 peak pin reaches **3.74 GiB**! Even at an optimistic $C = 600\text{ s}$ and 5.5K/s stress, Round 1 peak pin hits **2.19 GiB** (breaching 2 GiB).
- Furthermore, `shadow_catchup.rs:212–236` measures `pg_total_relation_size(buffer_oid)` — **physical relation + index + TOAST bytes**, not logical row counts. Advancing `min(F_live, F_cand)` only bounds physical disk bytes if either **partitioned change buffers** (`detach_consumed_partitions`, `src/cdc/mod.rs:2519`) drop consumed partitions or autovacuum/FSM space reuse demonstrably plateaus physical relation size.

### Wall 3: Catch-Up Snowballing, the Fixed-Overhead Asymptote, and Wide-Diff Spilling

When monolithic construction produces an initial backlog $Q_0 = \lambda C$, discrete fenced catch-up rounds with service rate $\mu$ and per-round coordination overhead $h$ follow $Q_{i+1} = \lambda (Q_i / \mu + h)$, which has:
1. **A strict non-zero asymptote:** $Q_\infty = \frac{\lambda h}{1 - \lambda/\mu}$. At $h = 0.5\text{ s}$:
   - $\lambda = 5{,}000, \mu = 6{,}587 \implies Q_\infty = \mathbf{10{,}376 > 10{,}000}$ (mathematically **impossible** to ever reach $\le 10{,}000$ pending in any number of rounds!).
   - $\lambda = 5{,}000, \mu = 7{,}675 \implies Q_\infty = 7{,}173$ (leaving only 2,827 rows of transient decay margin over 10 rounds).
   - $\lambda = 5{,}500, \mu = 7{,}675 \implies Q_\infty = 9{,}704$ (virtually no margin).
   - $\lambda = 7{,}000, \mu = 9{,}000 \implies Q_\infty = 15{,}750 > 10{,}000$.
2. **Severe geometric amplification of total work:** Total replayed rows across convergence scale as $\frac{Q_0}{1 - \lambda/\mu}$. At $\lambda/\mu = 5000/7675 = 0.651$, a 6.5M initial backlog snowballs to **18.6M replayed rows** and **2,349+ seconds**, immediately blowing the 1,800 s global clock.
3. **Monolithic comparison spill:** Computing `shadow ⊖ live` across two full 25M–43M × 61-column heaps via `row_number() OVER (PARTITION BY __pgt_row_id ...)` spilled **46.716 GB** temp and took **3,321.97 s** — blowing the 1,800 s clock and 32 GiB workspace even if the actual difference had been small.

**Architectural Consequence:** Only an architecture that **simultaneously** (a) breaks monolithic construction into bounded units whose frontier advances incrementally, (b) allows `live` to advance independently, and (c) replaces monolithic full-table diffing with unit-scoped exact comparison + residual cancellation can escape all three walls at once.

---

## 4. Decomposition of FULL Refresh Use Cases and Correctness Requirements

The current programme conflates eight distinct objectives under one monolithic mechanism: (1) reconstructing exact results from source data, (2) recovering potentially invalid derived state, (3) maintaining live freshness during reconstruction, (4) avoiding long source/target blocking, (5) publishing an exact replacement at a proven boundary, (6) reconciling downstream incremental changes, (7) supporting semantic query changes, and (8) preserving database/application contracts.

A single internal mechanism should **not** be forced to serve all seven operational use cases:

| FULL Refresh Use Case | Existing State Trusted? | Must Be Independently Reconstructed? | Safe State Reuse? | Partial Progress Committable? | Source History Pinned? | Atomic Logical Switch Required? | Correct Internal Mechanism |
|---|---|---|---|---|---|---|---|
| **1. Elective FULL for economic reasons** (e.g., bursty large delta under `AUTO`) | **Yes** (live is exact at $F_{\text{old}}$) | No — incremental DVM from $F_{\text{old}}$ is already exact | Yes — keep live storage | Yes (ordinary differential ticks) | Only normal consumer frontier | No (ordinary differential commit) | **Ordinary `DIFFERENTIAL`** + lock-aware cost model (`#1503`, `#1504`, `#1516`). Already handles 1M-row bursts in 57.3 s on `#1486`. No FULL rebuild needed. |
| **2. Correctness-driven reinitialization** (suspected drift, post-bug repair, manual FULL on populated table) | **No** (live may be corrupt/drifted) | **Yes** — every row must be independently reconstructed from sources; never trust live as oracle | **No** (reusing unverified live violates fail-closed correctness; only independently byte-verified regions could ever be reused, which still costs a full source scan) | Yes **privately** per candidate unit (never exposed to readers until global publication) | Only between `min(F_live, F_cand)` and head (bounded per unit in A2) | **Yes** (single global publication boundary; no mixed corrupt/repaired generation) | **Family A2** (for partition-decomposable queries) or **Locked FULL** (for non-decomposable queries / when live CDC cannot advance safely). |
| **3. Recovery after uncertain or incomplete CDC** (lost/corrupted buffer, unlogged crash, `frontier IS NULL`, `TRUNCATE` barrier) | **No** (continuity broken; live cannot safely advance via DIFFERENTIAL!) | **Yes** — complete fresh reconstruction from a new proved snapshot | **No** | **Cannot advance live** via broken CDC! Must establish new clean CDC boundary first | From new `Snap_0` / `Snap_u` onward (old CDC untrusted) | **Yes** (atomic reset to new proved frontier) | **Locked FULL** (default fail-closed recovery; or A2 only if CDC capture is already restored/clean before unit 1 and live remains frozen/read-only ONLY for low-write-rate workloads — otherwise **Locked FULL**). |
| **4. Physical storage repair** (heap/index bloat, fillfactor/tablespace compaction, dead-tuple reclamation) | **Yes** (logical rows valid, physical layout degraded) | Physical heap & indexes must be freshly written; logical rows match sources | **No** for physical pages; logical live can serve and advance normally | Yes privately per unit in new heap | Rolling `min(F_live, F_cand)` | **Yes** (atomic rename swap to fresh heap) | **Family A2** (builds fresh compact heap + indexes without blocking) or **Locked FULL** (for non-decomposable queries). |
| **5. Query definition changes (non-breaking / Phase 7 compatible semantic deployment)** | Old generation trusted **only for old semantics**, NOT for new query | **Yes** — full evaluation of new defining query over union of old/new sources | **No** (new SQL may alter any column/row) | Yes privately per candidate unit under frozen new contract | Union of old and new sources from `min(F_live, F_cand)` | **Yes** (zero mixed old/new rows; atomic cutover of query + storage + downstream diff) | **Family A2 + Phase 7** (when new query is partition-decomposable AND output-schema compatible AND downstream diff $\le 5\text{M}$); otherwise **Locked `ALTER QUERY`** (when $>5\text{M}$ rows change semantically, no differential downstream delta can fit 5M!). |
| **6. Compatible semantic deployments with massive (>5M row) semantic change** | Old generation valid for old semantics only | **Yes** | **No** | Yes privately, **if no downstream ST** (no 5M downstream diff!). If downstream ST exists, `D > 5M` is an information-theoretic lower bound! | Rolling per unit | **Yes** | **Family A2** (leaf ST with zero downstreams); **Locked FULL / cascaded reinit** when downstream ST exists and semantic diff $> 5\text{M}$. |
| **7. Incompatible schema, DDL, or OID-dependent changes** (changed output columns/types, external views, FKs, publications, Delta V1 outbox, `FullOnly` / non-decomposable queries) | N/A | **Yes** | **No** | No safe live-compatible incremental migration | Full fence | **Yes** (transactional DDL) | **Existing Locked FULL / transactional `ALTER QUERY`** (or explicit fail-closed `defer` / rejection under `shadow_required`). |

**Critical Fail-Closed Rules Preserved:**
- Never reuse existing state when correctness or CDC continuity is uncertain.
- Never use `live` as the truth reference when verifying `candidate` (non-circularity).
- When `frontier IS NULL` or CDC continuity is lost (Use Case 3), `live` **cannot** safely run `DIFFERENTIAL` refreshes; therefore moving-live architectures (A2/B/D) cannot run in moving-live mode for broken-CDC recovery and must fail closed to `locked` FULL unless CDC continuity is intact.

---

## 5. Materially Different Architectural Alternatives

We evaluate seven architectures: the existing monolithic reference baseline plus Families A (split into A1 and A2), B, C, D, E, and F (split into F-mono and F-scoped).

### Reference Baseline (Ref): Monolithic Same-Heap, Frozen Live (Shadow FULL v1 + Parallel Screen)
Single `Snap_0`, monolithic 25M-row heap + 5 indexes, frozen live, ≤10 catch-up rounds, monolithic full-table `shadow ⊖ live`, bounded rename.
- **Status:** Experiment 1 **FAIL**. Historical builds (1,175–1,300 s) fail the 1,000 s / 5M image wall before replay; ten-round floor allows only 31–145 s at historical replay rates; optimistic 5-lane projection stays ~419 s; reporting waves alone (9.11 s) exceed the stricter historical A allowance (8.67 s); wide diff took 3,322 s / 46.7 GB temp.

### Family A1: Incrementally Constructed Replacement Units, Frozen Live
Construct candidate in $m$ key-range units with rolling snapshots while keeping `live` frozen at $F_{\text{old}}$.
- **Verdict: MATHEMATICALLY REJECTED.** Although candidate snapshots are short, the **frozen live table** still pins source CDC at $F_{\text{old}}$ for the entire construction duration $T_C$ (breaching 2 GiB pin whenever $T_C > 1{,}037\text{ s}$) and still requires $D \ge \lambda T_C$ signed images at cutover (breaching 5M whenever $T_C > 1{,}000\text{ s}$). Splitting construction adds coordination and mid-build catch-up work without removing either frozen-live wall.

### Family A2 (Recommended): Rolling Key-Range Unit Construction + Independently Advancing Live on a Single Logged Heap (`relkind = 'r'`)
Combines **Family A** (bounded incremental construction units) + **Family B** (independently advancing live, `#1800`) + **Family F** (explicitly scoped to partition-decomposable queries) on the **existing plain PostgreSQL logged heap**.
- **Core mechanism:**
  1. Partition the query's key domain into $m$ disjoint, exhaustive key ranges $R_1, \dots, R_m$ (e.g., $m = 25$, ~1M rows each; `IS NULL` assigned explicitly to $R_1$, outer boundaries open-ended $(-\infty, k_1], \dots, (k_{m-1}, +\infty)$; ordered cold-to-hot when monotonic keys exist, without relying on hot-tail skew for safety bounds).
  2. Create one extension-owned private logged heap `__pgt_shadow_<id>_<gen>` with the DML guard trigger **and** pre-created non-unique `__pgt_row_id` B-tree (`sc0`) before Unit 1. Note: in `src/dvm/row_id_v2.rs:1082`, `encode_signed_i64` uses `(value ^ i64::MIN).to_be_bytes()` with order-preserving `0x00 -> 0x00 0xFF` stuffing, so loading unit $u$ in `(branch, key)` order appends sequentially along the right edge of each branch's B-tree subtree.
  3. While `live` continues ordinary `DIFFERENTIAL` refreshes (priority-protected), build units $u = 1 \dots m$ sequentially (or 2× parallel sub-lanes within unit $u$):
     - Establish unit snapshot boundary $Snap_u \equiv F_u$ (via bounded `<100 ms` `SHARE` fence — requiring `#1561` revision — **or** lock-free `xid8` `source_xid` Protocol S2).
     - Load $Q(D(F_u))|_{R_u}$ under $Snap_u$ and commit immediately (releasing `xmin` after ~25–40 s).
     - Catch up already-built units $B_{u-1} = \bigcup_{j<u} R_j$ across $(F_{u-1}, F_u]$ using `sc0`, properly handling all cross-unit key movements, deletes, and duplicates (proven exact in §7).
     - Advance `candidate.pin_frontier` to $F_u$! Source CDC $\le \min(F_{\text{live}}, F_u)$ is immediately eligible for reclamation.
     - Compute exact unit-scoped multiset comparison $D_u = C|_{R_u}(F_u) \ominus A|_{R_u}(A_u)$ on ~1M rows (`<1 GiB` temp, ~10–14 s), tracking subsequent committed deltas $(\Delta C|_{R_u}, \Delta A|_{R_u})$ via `#1845` residual cancellation.
  4. After Unit $m$, build reporting indexes `sc1..sc4` in **two interleaved waves** (`sc1 || sc2` ~49 s → catch up → `sc3 || sc4` ~40 s → catch up, or single-index waves ~35–49 s each). Final drain starts from `~190K–250K` rows instead of 6.5M rows!
  5. Reconcile exact residual $D_{\text{final}}$, append at fresh $L_{\text{pub}}$ before `ACCESS EXCLUSIVE`, and execute the existing atomic metadata rename + deferred retirement.
- **Why it is strong:** Preserves `relkind = 'r'`; cuts peak pinned CDC from 7.45–9.70 GB to **0.12–0.29 GiB**; cuts cutover diff from 18.09M to **~50K–150K**; eliminates the 46.7 GB wide comparison; unifies Phases 4, 6, and 7; requires zero `unsafe` C catalog surgery.
- **Honest weaknesses:** Restricted to partition-decomposable queries; adds dual-maintenance CPU/I/O/WAL load (~61 GB total WAL generated vs 45–55 GB historically); requires either periodic `<100 ms` `SHARE` fences or `xid8` CDC migration; inline `sc0` insert cost and physical CDC buffer reclamation are unmeasured; serial uniform-mixed wall clock (~1,992 s) slightly exceeds 1,800 s unless 2× unit loading (~1,134–1,198 s) is used.

### Family B: Monolithic Candidate + Independently Advancing Live (Phase 6 Alone)
Keep monolithic build + 5 indexes from one `Snap_0`, while letting `live` run ordinary `DIFFERENTIAL` refreshes (`#1800`).
- **Verdict: INSUFFICIENT ON ITS OWN.** Advancing `live` eliminates the frozen-live 5M output-diff wall for same-query FULL and preserves live freshness, **but** does NOT solve Wall 2 or Wall 3: during monolithic construction (`1,175–1,300 s`, likely `1,400+ s` under live contention), `candidate` itself still pins source CDC at $F_0$, hitting **2.26–2.72 GiB** before catch-up starts and **3.74–4.98 GiB** before Round 1 commits (breaching 2 GiB), taking **3,352–7,337 s** (breaching 1,800 s), and still requiring non-monolithic comparison against moving `A`.

### Family C: Reuse of Independently Verified Existing State + Selective In-Place Repair
Verify existing `live` regions independently against source queries and patch only differing rows in place (MVCC DML / overlay).
- **Verdict: AUXILIARY AUDIT/SPARSE-REPAIR MECHANISM ONLY, NOT A FULL-REFRESH REPLACEMENT.**
  1. **Non-circular verification floor:** Proving `live` is valid without trusting `live` still requires scanning all 25M source rows and evaluating all 61 expressions (~330 s) + scanning 25M live rows (~200 s) + exact comparison (~300 s) = ~830 s of heavy I/O even when 0 rows differ.
  2. **Cannot perform physical repair:** Does not reclaim heap/index bloat; dense MVCC writes caused **1.255–1.323 GB WAL** and **3× table bloat (219.6→657.4 MB)** in the historical stable-OID trial (`59ef6e26`).
  3. **Violates atomic semantic switch:** Patching unit-by-unit in place exposes a **mixed generation** (half old query, half new query), disqualifying it for Phase 7 semantic deployments and multi-row correctness repair.

### Family D: Segmented Physical Storage via PostgreSQL-Native Partitioning (`relkind = 'p'`) + A2
Represent the stream table as an **opt-in** PostgreSQL-native partitioned table ($m = 16\text{–}25$ range partitions on an indexed source key) and build + locally index ALL 5 indexes per partition incrementally alongside advancing `live`.
- **Material difference from stopped PR `#1739`:** PR `#1739` wrapped one monolithic 25M-row leaf behind a stable view and did not segment construction or indexing. Family D segments the heap *and* all 5 B-trees into independent ~1M-row PostgreSQL native partitions, eliminating the end-of-build `sc1..sc4` global index build completely (`peak_pin ~0.08–0.16 GiB`, `total ~1,137–1,320 s` at 2× parallel per-partition). Furthermore, atomic multi-partition `DETACH` + pre-validated `ATTACH` in one transaction can preserve the parent `pg_class.oid` (or rename swap of a replacement partitioned parent does 1 rename).
- **Why ranked #2 (opt-in contingency) rather than #1:**
  1. **Changes the table contract (`relkind = 'p'` vs `'r'`):** Existing plain stream tables cannot silently become partitioned tables; requires opt-in schema design and migration.
  2. **PostgreSQL unique-index and cross-partition query penalties:** Every `UNIQUE` index on `relkind = 'p'` must include the partition key; partitioning by `RANGE(satz_id)` forces `sc0(row_probe_v1(__pgt_row_id))`, `sc2`, `sc3`, and `sc4` queries to probe all $m$ partitions unless DVM/user queries carry partition-key predicates; partitioning by `HASH(__pgt_row_id)` forces $m\times$ full source rescans during loading!
  3. **Larger allocation/recovery surface:** $m$ child heaps + $5m$ local indexes (150 objects for $m=25$) multiply the physical-recovery inventory surface before the 49,152-byte uncommitted-leak gate is solved.
  4. **Retain as the clear opt-in #2 architecture** if Experiment N1/N2 shows inline `sc0` or end-of-build `sc1..sc4` on a single heap remains prohibitive, or for users who already opt into partitioned stream tables.

### Family E: Alternative Physical Storage or Indirection
- **E1 (Stable view + anchor, PR `#1739`):** STOPPED under closeout `#1739#issuecomment-7834733621`. Does not reduce monolithic construction or catch-up (49.587 s direct vs 51.565 s shadow; 35.9M staged row visits). Do not repackage.
- **E2 (`relfilenode` / `swap_relation_files` surgery):** `swap_relation_files` is `static` in PG 18 `cluster.c`; `finish_heap_swap` reindexes inside `ACCESS EXCLUSIVE`; fragile across TOAST, `attisdropped`, `pg_depend`, relcache, WAL, backup/restore, and PG 19; still does not eliminate monolithic construction.
- **E3 (Custom Table AM with versioned segments/COW):** Multi-year storage-engine undertaking incompatible with standard `heap` operational ecosystem; disproportionate complexity and crash-recovery risk.
- **E4 (Continuously maintained standby heap):** Permanent 2× write/WAL/storage cost forever; inherits DVM drift; cannot serve arbitrary Phase 7 query changes without cold construction.
- **Verdict: REJECTED.**

### Family F: Narrowed Availability-Preserving FULL Contract with Explicit Safe Fallback
Evaluated in two distinct forms:
- **F-scoped (integrated into A2):** Restrict availability-preserving FULL to partition-decomposable queries (including `#1486`) and explicitly keep non-decomposable queries, broken-CDC recovery, and OID-bound dependents on `locked` FULL / `defer`. This is a core design principle of Rank #1 (A2).
- **F-mono (Standalone narrowed workload rate on existing monolithic frozen-live):** Keep monolithic frozen-live Shadow FULL, admit ONLY workloads where sustained write rate $\le 1{,}000\text{–}1{,}500\text{/s}$ (or tables $\le 5\text{M}$ rows), and fall back to `locked` FULL / `defer` above that.
  - At $\lambda = 1{,}000\text{/s}$ and historical $C = 1{,}175\text{–}1{,}300\text{ s}$, frozen-live accumulates only 1.35–1.50M images and ~0.64–0.69 GiB pin (3 catch-up rounds, `T* = 1,352–1,496 s`).
  - **CRITICAL CATCH:** Even at $\lambda = 1{,}000\text{/s}$, F-mono STILL requires replacing the 3,322 s / 46.7 GB wide comparison (unit-scoped or narrow diff), STILL leaves `live` frozen/stale for 25+ minutes (failing Phase 6/7 freshness), STILL fails the original `#1561` 5,000/s contract (requiring an explicit owner scope reduction), and STILL requires physical recovery + mixed replay fixes. Ranked #3 as a pragmatic fallback if A2's dual-maintenance or unit-reconciliation experiment fails.

---

## 6. Ranked Architecture Comparison Matrix

All 16 mandatory evaluation dimensions across all families, including the existing monolithic same-heap design as a reference alternative.

| Dimension | **Rank 1: Family A2** (Rolling Units + Moving Live, Plain Heap `r`, F-scoped) | **Rank 2: Family D+A+B** (Opt-in PG Native Partitions `p` + Rolling Units + Moving Live) | **Rank 3: Family F-mono** (Narrowed Rate/Size Contract on Monolithic Frozen-Live) | **Rank 4: Family B** (Monolithic Candidate + Moving Live Only) | **Rank 5: Family C** (Verified Reuse + In-Place Sparse Repair) | **Rank 6: Ref Baseline** (Monolithic Same-Heap, Frozen Live) | **Rank 7: Family A1** (Rolling Units, Frozen Live) | **Rank 8: Family E** (Physical Indirection / Table AM / Standby) |
|---|---|---|---|---|---|---|---|---|
| **Avoidance of monolithic reconstruction** | **High:** Breaks 25M bulk into $m$ ~1M units (~30–40 s), diffs per unit (~1M), interleaves `sc1–4` in ~40–49 s waves. Remaining global work: 2×2 `sc1–4` waves + 1 rename. | **Highest:** Breaks 25M bulk, ALL 5 local indexes, and diffs into $m$ ~1M partitions (~25–50 s). Zero global index build. | **None:** Monolithic build + 5 indexes intact; only avoids wall by refusing >1–1.5K/s write rates (still needs bounded diff). | **Low:** Monolithic 25M build + 5 indexes + catch-up intact; only decouples live freshness & cutover residual. | **Partial:** Avoids bulk heap/index write for unchanged rows; still scans all 25M source + 25M live rows. | **None:** Monolithic build, index, catch-up, and diff inside one interval. | **Partial (ineffective):** Units break candidate snapshots only; frozen live keeps global interval monolithic. | **None (E1/E2)** or permanent 2× write path (E4) / new storage engine (E3). |
| **Signed-image budget (peak & cumulative)** | **Pass (cutover residual ~50K–150K $\ll$ 5M).** Live emits normal steady-state CDC separately; intermediate unit deltas cancel. Semantic >5M change still bounded by info theory. | **Pass (cutover residual ~50K–150K $\ll$ 5M).** Same accounting as A2. | **Pass only at $\le 1\text{–}1.5\text{K/s}$** (1.35–2.19M); **FAILS** 5K/s (5.87–6.50M before replay). | **Pass for same-query cutover (~50K–150K)**, but cumulative candidate replay stays huge (18M+ rows). | **Pass for sparse drift** (<5M drifted rows); **FAILS** dense/semantic changes. | **FAIL** at 5K/s (5.87–6.50M before replay; 18.09M observed in A). | **FAIL** at 5K/s (frozen live still accumulates $\lambda T_C > 5\text{M}$). | E1/E2: **FAIL** (unchanged). E4: 0 cold diff for same-query, fails arbitrary new query. |
| **Physical retention (oldest consumer & lifecycle)** | **0.12–0.29 GiB logical peak** ($\ll$ 2 GiB). Oldest consumer `min(F_live, F_cand)` advances every ~30–50 s. **Requires partitioned CDC buffers or verified vacuum reuse.** | **0.08–0.16 GiB logical peak** ($\ll$ 2 GiB). Same CDC buffer physical-reclamation requirement. | **0.64–1.02 GiB** at 1–1.5K/s; **FAILS** 5K/s (7.45–9.70 GB observed). | **FAILS 2 GiB at historical C** (2.26–2.72 GiB end-build; 3.74–4.98 GiB R1 peak). Candidate pins $F_0$. | Bounded only if per-unit scan completes without long snapshot; live advances normally. | **FAIL** (7.45–9.70 GB observed; 55 MB margin even at unproven 300 s / 11K/s). | **FAIL** (frozen live pins $F_{\text{old}}$ for entire $T_C$). | E1/E2: **FAIL**. E4: permanent dual pin risk if standby lags. |
| **Convergence (per-unit & complete)** | Per-unit ~5–15 s; final drain after ~38–49 s wave converges in **6–10 rounds** at 5K/s (even at historical 7,675/s for single-index wave!). Stress 5.5K/s needs $\mu \ge 9\text{K/s}$. | Final drain after ~25 s unit converges in **9 rounds at historical 7,675/s** (5K/s) and 10 rounds at 5.5K/s. | 3–4 rounds at 1–1.5K/s; **FAILS** at 5K/s (14–20+ rounds). | **FAILS 10 rounds & 1,800 s** at historical C (3,352–7,337 s under live contention). | No catch-up phase, but concurrent live mutations complicate per-unit consistency locking. | **FAIL** (14–20 rounds, 2,349–3,562 s; 31–145 s max C at historical $\mu$). | **FAIL** (cumulative work > Ref; frozen live blocks exit). | E1/E2: **FAIL** (35.9M staged visits unchanged). |
| **Live freshness during construction** | **Fresh** (normal 5–30 s differential ticks, live-priority reserved). | **Fresh** (normal 5–30 s differential ticks). | **Stale/frozen** for 25–30 min. | **Fresh** (subject to live-priority CPU/I/O contention). | **Fresh** (except brief per-unit locks during repair). | **Stale/frozen** for 20–60+ min. | **Stale/frozen** for 25–40+ min. | E1/E2: stale unless paired with B. E4: fresh. |
| **Candidate freshness (exact progress & lag)** | Explicit per-unit `(u/m, F_cand)` progress; lag bounded to ~30–50 s once built. | Explicit per-partition `(u/m, F_cand)`; lag ~25–50 s. | Lag grows monotonically to ~1,300+ s before catch-up. | Lag grows monotonically to ~1,400+ s before catch-up. | N/A (no independent candidate generation). | Lag grows monotonically to ~1,300+ s. | Candidate advances per unit, but cannot publish without violating frozen diff. | E4: near-live (permanent overhead); E1/E2: same as Ref. |
| **Downstream reconciliation (exactness & amplification)** | Exact unit-scoped 1M-row diff (`<1 GiB` temp) + `#1845` residual cancellation; tiny final append (~50K–150K). | Exact per-partition diff (`<1 GiB` temp) + `#1845` residual cancellation. | Still needs bounded/unit diff to avoid 3,322 s / 46.7 GB wide sort; appends 1.35–2.2M rows. | Needs `#1845` reconciliation + non-monolithic base diff; high intermediate log volume over 3,500+ s. | Emits only drifted rows; **unsafe/non-atomic** for semantic changes. | Monolithic wide diff took 3,322 s / 46.7 GB temp (failed at 18.09M). | Same monolithic wide diff failure as Ref. | E1/E2: unchanged; E3: custom CDC engine needed. |
| **Atomic publication (feasibility, identity, lock)** | **Proven P1 metadata rename** (`<50 ms` `ACCESS EXCLUSIVE`); stable logical `pgt_id` & public name; physical OID changes (PO-4 caveats). | 1 atomic parent rename (OID changes) **or** $m$ `DETACH` + pre-validated `ATTACH` in 1 txn (preserves parent OID; lock duration for $m$ attaches unmeasured). | Proven P1 metadata rename (`<50 ms`). | Proven P1 metadata rename (`<50 ms`) after fencing both frontiers. | **NOT globally atomic** across units (mixed-generation hazard). | Proven P1 metadata rename (`<50 ms`). | Proven P1 metadata rename (never reached within budget). | E1: stopped; E2: unsafe kernel surgery; E3: unproved. |
| **PostgreSQL compatibility** | **100% documented SQL/SPI on plain `relkind = 'r'` heap**; full WAL, crash, backup/restore, `pg_upgrade`. | Documented PG 18 partitioning (`relkind = 'p'`), **changes relation kind**, unique-index partition-key restriction, cross-partition query planning overhead. | 100% documented SQL/SPI on `relkind = 'r'`. | 100% documented SQL/SPI on `relkind = 'r'`. | Standard SQL DML, but causes 2–3× bloat/WAL on dense changes. | 100% documented SQL/SPI on `relkind = 'r'`. | 100% documented SQL/SPI on `relkind = 'r'`. | **Poor:** E1 breaks `relkind='r'`; E2 breaks PG internals/upgrades; E3 custom Table AM. |
| **Crash recovery (ownership, rollback, cleanup)** | Single candidate heap + 5 indexes + 1 diff table (same allocation count as Ref). **49,152-byte uncommitted leak & `#1643–#1649` remain mandatory.** | **$m$ heaps + $5m$ local indexes** (~150 relations at $m=25$); larger recovery/quarantine surface; 49,152-byte leak mandatory. | Same as Ref; 49,152-byte leak & `#1643–#1649` mandatory. | Same as Ref + two recoverable frontier/history records; 49,152-byte leak mandatory. | In-place partial repair leaves partially-repaired live state on crash (no clean rollback across units). | Unqualified (49,152-byte leaks + `#1643–#1649` open). | Same as Ref + per-unit progress checkpoints. | E1: 215.6 MB + 49,152 B leaks; E2/E3: severe crash/WAL risks. |
| **Query eligibility** | **Partition-decomposable queries only** (Scans, Filters, Projections, key-partitioned `UNION ALL` incl. `#1486`, key-colocated Joins/Aggs/Distinct). Non-decomposable → `locked` FULL. | Same partition-decomposable class **plus** requires partition key aligned with indexed source key AND acceptable cross-partition query cost. | Broader query class (incl. Phase 5 joins/aggs), **narrower workload rate/size** ($\le 1\text{–}1.5\text{K/s}$ or smaller tables). | Same query class as Ref/Phase 5 (no partitionability requirement), **but fails 5K/s resource envelope**. | Same-query sparse drift audit only; excludes bloat repair & atomic semantic changes. | Phase 2 scans/filters/proj/`UNION ALL`; Phase 5 joins/aggs. | Partition-decomposable only (no benefit over A2). | E1/E2: same; E4: same-query only. |
| **Resource consumption (fit within existing limits)** | **Plausible with 2× unit loading** (~1,134–1,198 s, pin 0.26–0.29 GiB, temp `<1 GiB`, 2.5× disk OK). Serial uniform mixed (~1,992 s) tight on 1,800 s; ~61 GB generated WAL. | **Fits 1,800 s & 2 GiB pin** (~1,137–1,320 s at 2× par, pin 0.08–0.16 GiB, temp `<1 GiB`), higher catalog/planning overhead. | Fits 1,800 s / 2 GiB / 5M **only at $\le 1\text{–}1.5\text{K/s}$** (and only after replacing wide diff). | **FAILS** 2 GiB pin (3.74–4.98 GiB) & 1,800 s clock (3,352–7,337 s) at 5K/s. | High I/O even at 0% drift; fails WAL/bloat bounds on dense changes. | **FAILS** 5M images, 2 GiB pin, 10 rounds, 1,800 s, 32 GiB workspace (46.7 GB diff). | **FAILS** 5M images, 2 GiB pin, 1,800 s. | E4: permanent 2× disk/WAL/CPU. E1/E2: same as Ref. |
| **Implementation complexity** | **Medium-High:** Unit planner, rolling unit snapshots (or `xid8`), filtered mid-build catch-up, Phase 6 moving-live reconciliation, interleaved index waves. Reuses P1 rename & DVM. | **High:** Everything in A2 **plus** native partition DDL management, `CHECK` pre-validation, local-index attachment, partition-pruning DVM planner integration. | **Low-Medium:** Reuses most existing Shadow v1 code + bounded diff + admission rate guard + `#1643–#1649` + recovery. | **High:** Phase 6 dual frontiers & reconciliation without solving monolithic build/pin wall. | **Medium:** Per-unit verifier + live-locking patcher, but cannot serve Phase 7 or physical repair. | **Medium** (already partially written & contained), but lacks credible schedule. | **Medium-High** for zero gain over Ref. | **Very High** (E2/E3) or **Stopped** (E1). |
| **Phase 6–8 compatibility** | **Excellent:** Unifies Phase 6 (`#1800`) directly; directly enables Phase 7 (`#1801`) & Phase 8 dbt (`#1802`) for partition-decomposable models. | **Good** for opt-in partitioned models; dbt/user schemas must declare partitioning. | **Poor for Phases 6–7:** Live stays frozen; does not provide live freshness during semantic deployments. | Directly targets Phase 6–8, but fails resource envelope at 25M × 5K/s. | **Incompatible** with atomic Phase 7 semantic deployments. | Preserves Phase 6–8 seams on paper, blocked at Phase 4. | Blocks Phase 6–8 on frozen-live failure. | Poor (breaks table contract or incompatible with semantic change). |
| **Evidence quality** | **Analytically supported** (built on real 25M & 3.551M PG 18.7 measurements); inline `sc0`, unit reconciliation, and dual-load $\mu_{\text{cand}}$ **unmeasured**. | **Analytically supported**; multi-partition `DETACH`/`ATTACH` hold time & cross-partition DVM latency **unmeasured**. | **Partially measured** (1,175–1,300 s build observed); bounded diff & mixed replay **unmeasured**. | **Analytically falsified** at historical C against 2 GiB pin & 1,800 s. | **Negative evidence** on dense MVCC WAL/bloat (`59ef6e26`); sparse streaming audit unmeasured. | **Empirically failed** Experiment 1; 5-lane screen inconclusive (`39d0cd14`). | **Mathematically falsified** under frozen-live walls. | **Empirically stopped** (E1 `#1739`) or rejected on PG 18 internals (E2/E3). |
| **Falsifiability (cheapest decisive test)** | **Very High (cheap):** 20K/200K test (Experiment N1) directly proves/falsifies rolling snapshots, key movement, live reconciliation, pin release, and inline `sc0` overhead in <20 min. | **Medium:** Needs N1 **plus** partition-pruning & multi-partition `DETACH`/`ATTACH` lock benchmarks. | **High:** 20K/200K physical recovery + mixed replay + narrow diff test (but requires owner scope reduction first). | Already falsified analytically at historical C; needs unproved 2× build speedup first. | Cheap 20K verification benchmark, but already disqualified for atomic Phase 7 & bloat repair. | Expensive (already consumed `#1848`–`#1852` without resolving first-scan or 11K/s). | Already mathematically falsified (zero spend needed). | Already stopped / prohibitively expensive to prototype (E3). |

---

## 7. Proposed Correctness Model and Invariants (Family A2)

### 7.1 Partition-Decomposability Condition (Exact Admission Rule)

A stream table defining query $Q$ over base relations $S_1, \dots, S_k$ is **partition-decomposable** with respect to a deterministic partition-key extraction function $\pi$ and a disjoint, exhaustive partition of its totally ordered domain $\mathcal{P} = \{R_1, \dots, R_m\}$ ($\bigsqcup_{u=1}^m R_u = \text{Dom}(\pi) \cup \{\text{NULL}\}$) if and only if, for every database state $D$ and every $R_u \in \mathcal{P}$:
$$Q(D)\big|_{R_u} \;\equiv_{\text{bag}}\; Q\bigl(D\big|_{R_u}\bigr)$$
where $X|_{R_u} = \{t \in X : \pi(t) \in R_u\}$ preserves complete multiset multiplicity, typed V3 `__pgt_row_id`, observable representations (including numeric scale, `-0.0` vs `0.0`, `NULL` vs empty string), and auxiliary columns.

- **Provably admitted operators:** `Scan` (with indexed key column $\pi$), `Filter`, `Project`, `Subquery`, `UnionAll` (where every branch maps cleanly onto $\pi$, e.g. `#1486`'s `satz_id`), and (in Phase 5+) `InnerJoin`/`LeftJoin`/`FullJoin`/`SemiJoin`/`AntiJoin`/`Aggregate`/`Distinct`/`Window` **strictly when** all join equijoin keys, `GROUP BY` keys, `DISTINCT` keys, or `PARTITION BY` keys include $\pi$ (exact key colocation).
- **Fail-closed rejected operators:** Non-colocated joins, global aggregates without `GROUP BY` containing $\pi$, unpartitioned windows, `LIMIT`/`OFFSET`, recursive CTEs, volatile/non-deterministic functions, and any query where $\pi$ cannot be statically verified at preflight. Rejected queries never enter A2; they use explicit `locked` FULL or `defer`.
- **Exhaustive domain coverage:** Define boundaries $-\infty < k_1 < k_2 < \dots < k_{m-1} < +\infty$:
  - $R_1 = \{v : v \text{ IS NULL} \lor v \le k_1\}$
  - $R_u = \{v : k_{u-1} < v \le k_u\}$ for $2 \le u \le m-1$
  - $R_m = \{v : v > k_{m-1}\}$
  Every possible key value — including `NULL`, negative values, boundary values, and future newly inserted keys — falls into **exactly one** $R_u$.

### 7.2 Inductive Multi-Snapshot Correctness Proof (Including Cross-Unit Key Movement)

Let $B_u = \bigcup_{j=1}^{u} R_j$ be the completed key domain after unit $u$ ($B_0 = \emptyset$, $B_m = \text{Dom}(\pi) \cup \{\text{NULL}\}$).

**Invariant A2-1 (Unit-Prefix Bag Equality):** After step $u$ commits at proved source frontier $F_u \ge F_{u-1}$:
$$C_u \;\equiv_{\text{bag}}\; Q\bigl(D(F_u)\bigr)\big|_{B_u}$$

**Proof by induction on $u$:**
- *Base case ($u = 0$):* $B_0 = \emptyset$, $C_0 = \emptyset = Q(D(F_0))|_{\emptyset}$.
- *Inductive step ($u-1 \to u$):* Establish a proved snapshot-to-CDC boundary $Snap_u \equiv F_u$ with $F_u \ge F_{u-1}$ (via bounded `SHARE` fence or lock-free `xid8` Protocol S2; see §7.4). By partition-decomposability and disjointness ($B_{u-1} \cap R_u = \emptyset$, $B_{u-1} \cup R_u = B_u$):
  $$Q\bigl(D(F_u)\bigr)\big|_{B_u} \;=\; Q\bigl(D(F_u)\bigr)\big|_{B_{u-1}} \;\uplus\; Q\bigl(D(F_u)\bigr)\big|_{R_u}$$
  Because DVM delta $\Delta Q((F_{u-1}, F_u])$ is exact on the complete proved CDC interval $(F_{u-1}, F_u]$ and $Q$ is partition-decomposable:
  $$Q\bigl(D(F_u)\bigr)\big|_{B_{u-1}} \;=\; Q\bigl(D(F_{u-1})\bigr)\big|_{B_{u-1}} \;+\; \Delta Q\bigl((F_{u-1}, F_u]\bigr)\big|_{B_{u-1}} \;=\; C_{u-1} \;+\; \Delta Q\bigl((F_{u-1}, F_u]\bigr)\big|_{B_{u-1}}$$
  Loading $Q(D(F_u))|_{R_u}$ directly under $Snap_u$ and applying the filtered delta $\Delta Q((F_{u-1}, F_u])|_{B_{u-1}}$ to $C_{u-1}$ yields $C_u \equiv_{\text{bag}} Q(D(F_u))|_{B_u}$ **exactly**. $\blacksquare$

**Explicit verification of all four cross-unit key-movement cases during $(F_{u-1}, F_u]$:**
In `pg_trickle` CDC, an `UPDATE` changing $\pi$ from $k_{\text{old}}$ to $k_{\text{new}}$ emits a signed pair: `D(old_row, k_old)` and `I(new_row, k_new)`.

| Case | $k_{\text{old}}$ | $k_{\text{new}}$ | Filtered $\Delta Q|_{B_{u-1}}$ effect on $C_{u-1}$ | $Snap_u$ load effect on $R_u$ | Future $Snap_v$ ($v > u$) effect | Net Result at $F_m$ |
|---|---|---|---|---|---|---|
| **1. Built → Unbuilt** | $\in B_{u-1}$ | $\in R_v$ ($v > u$) | Applies `D(old_row)` → removes old row from $C_{u-1}$; ignores `I` | None | Sees `new_row` in $Snap_v$ | **Exact** (old gone, new present once) |
| **2. Unbuilt → Built** | $\in R_v$ ($v > u$) | $\in B_{u-1}$ | Ignores `D`; applies `I(new_row)` → inserts new row into $C_{u-1}$ | None | Old row absent from $Snap_v$ | **Exact** (old absent, new present once) |
| **3. Built → Current $R_u$** | $\in B_{u-1}$ | $\in R_u$ | Applies `D(old_row)` → removes old row from $C_{u-1}$; ignores `I` | Sees `new_row` in $Snap_u$ | None | **Exact** (old gone, new present once) |
| **4. Current $R_u$ → Built** | $\in R_u$ | $\in B_{u-1}$ | Ignores `D`; applies `I(new_row)` → inserts new row into $C_{u-1}$ | Old row absent from $Snap_u$ | None | **Exact** (old absent, new present once) |

**Duplicates, NULLs, and Collision Rechecks:** Every apply to $C_{u-1}$ preserves the existing `row_probe_v1(__pgt_row_id)` + complete bytea `__pgt_row_id` + full `record_image_eq` payload check and counted occurrence matching (`src/refresh/codegen.rs:1904–1942, 2171–2252`). Duplicate rows with identical keys or colliding probes are never deduplicated or collapsed.

### 7.3 Unit-Scoped Exact Reconciliation and Moving-Live Publication Identity

Once unit $u$ completes at $F_u$, capture a brief `AccessShareLock` read snapshot of `live` at committed frontier $A_u$ and compute the **exact unit-scoped base diff** over ~1M rows:
$$D_u^{\text{base}} \;=\; C\big|_{R_u}(F_u) \;\ominus\; A\big|_{R_u}(A_u)$$
using exact occurrence-numbered binary comparison (preserving all columns, `__pgt_row_id`, NULLs, numeric scale, signed zero, and duplicates). Because $\mathcal{P}$ exhaustively covers $\text{Dom}(\pi) \cup \{\text{NULL}\}$, even stale or corrupted rows in `live` fall into a unique $R_u$ and are caught without circularly trusting `live`.

Thereafter, record every exact committed delta applied to unit $R_u$ on the candidate ($\Delta C|_{R_u}(F_u, F_{\text{cut}}]$) and every exact committed downstream delta published by live ($\Delta A|_{R_u}(A_u, F_{\text{live}}]$, already written to `changes_pgt_<id>`). Because $C|_{R_u}(F_{\text{cut}}) = C|_{R_u}(F_u) + \Delta C|_{R_u}(F_u, F_{\text{cut}}]$ and $A|_{R_u}(F_{\text{live}}) = A|_{R_u}(A_u) + \Delta A|_{R_u}(A_u, F_{\text{live}}]$, summing over all disjoint exhaustive $u \in \{1 \dots m\}$ gives the exact `#1845` global residual:
$$D_{\text{final}} \;=\; C(F_{\text{cut}}) - A(F_{\text{live}}) \;=\; \sum_{u=1}^{m} \Bigl(\bigl(C\big|_{R_u}(F_u) - A\big|_{R_u}(A_u)\bigr) \;+\; \Delta C\big|_{R_u}(F_u, F_{\text{cut}}] \;-\; \Delta A\big|_{R_u}(A_u, F_{\text{live}}]\Bigr)$$
Canonical exact cancellation of matching `(I, D)` pairs with identical `(__pgt_row_id, full_image)` is performed incrementally as both generations advance past each frontier, keeping the staged diff table tiny (`~50K–150K` rows for same-query FULL) while preserving **exact multiset equality** against independent full-table subtraction.

**Fail-closed publication invariants (preserving `#1845` and ADR-004):**
- Candidate never emits downstream output or advances `pgt_stream_tables.frontier` prior to cutover.
- Under cutover serialization (sorted `{self} ∪ direct_downstreams` advisory + `FOR UPDATE` locks), re-verify both generation identities, live frontier $F_{\text{live}}$, candidate frontier $F_{\text{cut}}$, `storage_fingerprint`, `shadow_fingerprint`, topology, and residual cap `|D_final| ≤ 5,000,000`.
- If `live` overtakes `candidate` ($F_{\text{live}} > F_{\text{cut}}$), never regress visible progress: run one bounded catch-up/reconciliation step or defer cleanly.
- Append $D_{\text{final}}$ to `changes_pgt_<id>` at a fresh output LSN $L_{\text{pub}}$ strictly *after* prior live output and *before* acquiring `ACCESS EXCLUSIVE` on `live`/`shadow`.
- Atomically commit rename, ownership transfer, catalog/dependency updates, frontiers, pin release, history, and durable operation receipt in one transaction; retire `__pgt_retired_*` separately.

### 7.4 Transaction & Snapshot Boundary Options (Owner Decision Required)

A2 requires a proved snapshot-to-CDC boundary $Snap_u \equiv F_u$ for each unit $u = 1 \dots m$:

| Mechanism | Source Writer Lock per Unit | Correctness & Schema Prerequisites | Trade-off |
|---|---|---|---|
| **Option S1-periodic: Bounded per-unit `SHARE` fence** | $m$ fences of `<100 ms` (`lock_timeout = 25ms`), spaced ~30–50 s apart (~2.5 s cumulative over 20 min) | Reuses already-proven Phase 0 `Exported → Imported → PinCommitted` handoff (`e2e_shadow_primitives_tests.rs`). Zero CDC buffer schema change. | **Violates literal `#1561` rule** ("0 ms attributable source `SHARE` in Phases 2–4"); requires explicit owner revision permitting bounded periodic fences with a cumulative cap. |
| **Option S2-xid8: Lock-free `pg_snapshot` + `xid8` `source_xid`** | **0 ms** on every unit (and 0 ms at start!) | Migrate `changes_<oid>.source_xid` from nullable 32-bit `XID` to non-null `xid8` (`pg_current_xact_id()`), add index/filter support on `(lsn, source_xid)`, retain a proved safe floor $L_{\text{floor}} \le \text{oldest active writer}$ before taking `pg_current_snapshot()`, and filter Round-$u$ overlap using `NOT pg_visible_in_snapshot(source_xid, snap_u)`. Still requires `TRUNCATE` barrier + `pg_inherits` DDL guard + 2PC visibility verification. | **Preserves 0 ms source `SHARE` blocking**, completely eliminates the Helper BGW handoff complexity, and unblocks lock-free unit snapshots — at the cost of a clean CDC schema migration + Phase 0-style `xid8` primitive proof first. |

---

## 8. Quantitative Resource and Convergence Models

All calculations below were independently verified against exact retained constants: `N = 25,000,000`, `N₀ = 3,551,000` ($k = 7.04027$, $z = k \log(N)/\log(N_0) = 7.95125$), `CAP_IMAGES = 5,000,000`, `CAP_PIN = 2 GiB (2,147,483,648 B)`, `BYTES_PER_IMG = 414 B` + `65,536 B` base, `CAP_TIME = 1,800 s`, `CAP_ROUNDS = 10`, `PENDING_THRESHOLD = 10,000`, round coordination overhead `h = 0.5 s`, historical bulk `B = 665.579 s` / `A = 756.047 s`, historical indexing `B = 509.065 s` / `A = 543.638 s`, historical replay `μ_A = 7,674.6/s` / `μ_B = 6,586.8/s`. **The 300 s construction and 11,000/s replay assumptions remain unproved analytical inputs.**

### 8.1 Applicability of Both Historical Scale Models

1. **Absolute size scaling ($k = N/N_0$, $z = k \log N / \log N_0$):** Scaling the 3.551M serial control (`sc1–4`: 6.147, 4.371, 4.979, 4.739 s) to 25M gives `[48.88, 34.75, 39.59, 37.68]` s (**160.90 s** serial; **88.47 s** in two parallel waves `max(sc1,sc2) + max(sc3,sc4)` = 48.88 + 39.59 s; **110.59 s** with +25% contention). For Family D ($m = 25$ partitions), per-partition local indexing scales by $\log(N/m)/\log(N) = 0.811$ (less sort depth per partition).
2. **Historical phase-ratio models (A and B):** Applying the 3.551M serial `sc1–4` share (`20.236 / 63.849 = 31.69%`) to historical 25M indexing gives **172.30 s** (A) and **161.34 s** (B) for serial `sc1–4` — remarkably consistent with the 160.90 s absolute scaling! However, the *monolithic* frozen-live phase-ratio threshold (`8.67 s` for all index DDL at 3.551M) was derived from forcing the entire 25M build + 5 indexes into $\le 300\text{ s}$ before replay; it **does not bind** A2 or D because neither holds a monolithic frozen-live build window. Conversely, total cumulative work (bulk + live + mid-build catch-up + reporting indexes + unit diff) **must** still be priced against the **1,800 s global clock** and **CPU/I/O/WAL limits** — we do NOT discard unfavorable totals.

### 8.2 Model Comparison at 25M Rows, 61 Columns

#### A. Monolithic Moving-Live (Family B) — Fails Pin & Clock at Historical Build Times

| Family B Scenario | End-Build Pin (GiB) | Round-1 Peak Pin (GiB vs 2.00) | Catch-Up Rounds / Rem Pending | Total `T*` (s vs 1,800) | Verdict |
|---|---:|---:|---:|---:|---|
| Historical B (`C = 1,175 s`), 5K/s, `μ = 7,675` | **2.26** | **3.74 (FAIL)** | 10 / 87,945 (FAIL) | **3,352 (FAIL)** | **FAIL (3 gates)** |
| Historical A (`C = 1,300 s`), 5K/s, `μ = 7,675` | **2.51** | **4.14 (FAIL)** | 10 / 96,554 (FAIL) | **3,707 (FAIL)** | **FAIL (3 gates)** |
| Historical B + 20% live contention, 5K/s, `μ = 6,000` | **2.72** | **4.98 (FAIL)** | 10 / 1,150,847 (FAIL) | **7,337 (FAIL)** | **FAIL (3 gates)** |
| Optimistic `C = 600 s`, 5K/s, `μ = 7,675` | 1.16 | 1.91 (97 MB margin) | 10 / 48,382 (FAIL) | 1,718 (no diff reserve) | **FAIL (rounds/clock)** |
| Optimistic `C = 600 s`, 5.5K/s, `μ = 7,675` | 1.27 | **2.19 (FAIL)** | 10 / 127,215 (FAIL) | **2,076 (FAIL)** | **FAIL (3 gates)** |

#### B. Family A2 (Rolling $m = 25$ Units + Moving Live on Single Logged Heap)

Assumptions explicitly stated: `base_load = 665.6 s` (Historical B) × `1.15` live-contention penalty × `1.25` unmeasured inline-`sc0` append overhead (`957 s` serial; `478 s` at 2× unit loading); unit-scoped exact diff `250 s` total (~10 s per 1M-row unit); live within 10 s of candidate at cutover (`pub_diff ~50K–70K`).

| Family A2 Scenario ($m = 25$ units) | Load (s) | Mid-Build Catch-Up (s) | `sc1–4` (s) | Post-Index Drain (s) | Unit Diff (s) | **Total Clock (s vs 1,800)** | **Peak Logical Pin (GiB vs 2.00)** | **Cutover Diff (vs 5M)** |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Serial load, hot-tail-last (`0%` mid-cu), 5K/s, `μ = 7,675`, serial `sc1–4` (161 s) | 957 | 12 | 161 | 308 (10r, 18.2K) | 250 | **1,689** | **0.514** | ~50,000 |
| Serial load, uniform 50% mixed, 5K/s, `μ = 7,675`, serial `sc1–4` (161 s) | 957 | 316 | 161 | 308 (10r, 18.2K) | 250 | **1,992 (OVER)** | **0.514** | ~50,000 |
| Serial load, uniform 50%, 5.5K/s, `μ = 7,675`, parallel `sc1–4` (80 s) | 957 | 346 | 80 | 208 (10r, 25.1K) | 250 | **1,841 (OVER)** | **0.292** | ~55,000 |
| **2× unit load, uniform 50%, 5K/s, `μ = 7,675`, 2-wave interleaved `sc1–4`** | 478 | 166 | 89 | 85 (10r, **9.8K PASS**) | 250 | **1,068 (PASS)** | **0.127** | ~50,000 |
| **2× unit load, uniform 50%, 5.5K/s, `μ = 9,000`, 2-wave interleaved `sc1–4`** | 478 | 155 | 89 | 71 (9r, **9.6K PASS**) | 250 | **1,043 (PASS)** | **0.136** | ~55,000 |
| **2× unit load, uniform 50%, 7K/s mixed, `μ = 11,000` (unproved), 2-wave `sc1–4`** | 478 | 158 | 89 | 80 (10r, 12.5K FAIL) | 250 | 1,055 | **0.176** | ~70,000 |

#### C. Interleaved Reporting-Wave Final Drain & Asymptote Sensitivity (A2)

Interleaving `sc1..sc4` as two waves (`sc1 || sc2` ~48.9 s → catch up → `sc3 || sc4` ~39.6 s → catch up) or single-index waves (`sc4` = 37.7 s) dramatically reduces the final drain queue $Q_{\text{final}} = \lambda \cdot w_2$, exposing the exact service-rate requirement:

| Last Index Wave Duration | $\lambda$ (img/s) | $\mu_{\text{cand}}$ (img/s) | Rounds / Rem Pending ($\le 10\text{K}$) | Final Drain (s) | Peak Pin (GiB) | Outcome |
|---|---:|---:|---:|---:|---:|---|
| `w2 = 39.6 s` (no contention) | 5,000 | 6,587 (Hist B) | 10 / 22,289 | 131.4 | 0.135 | **FAIL** (asymptote 10,376) |
| `w2 = 39.6 s` (no contention) | 5,000 | 7,675 (Hist A) | **10 / 9,800** | **84.7** | **0.127** | **PASS (tight)** |
| `w2 = 39.6 s` (no contention) | 5,000 | 9,000 | **7 / 8,766** | **55.2** | **0.120** | **PASS** |
| `w2 = 49.5 s` (+25% contention) | 5,000 | 7,675 (Hist A) | 10 / 10,481 | 102.9 | 0.159 | **FAIL (481 over)** |
| `w2 = 49.5 s` (+25% contention) | 5,000 | 9,000 | **7 / 9,575** | **67.3** | **0.149** | **PASS** |
| `w2 = 49.5 s` (+25% contention) | 5,500 | 7,675 (Hist A) | 10 / 19,078 | 134.0 | 0.181 | **FAIL (asymptote 9,704)** |
| `w2 = 49.5 s` (+25% contention) | 5,500 | 9,000 | **10 / 8,997** | **88.1** | **0.170** | **PASS** |
| `w2 = 49.5 s` (+25% contention) | 5,500 | 11,000 (unproved) | **6 / 9,667** | **53.7** | **0.159** | **PASS** |
| `single sc4 = 37.7 s` | 5,000 | 7,675 (Hist A) | **10 / 9,668** | **81.2** | **0.121** | **PASS** |

#### D. Family D+A+B (Native Partitioned Storage, $m = 16\text{–}25$, All 5 Local Indexes Built per Partition)

| Family D+A+B Scenario | Load (s) | Local Indexes (s) | Unit Time (s) | Mid-Build CU (s) | Final CU (s) | Unit Diff (s) | **Total Clock (s)** | **Peak Pin (GiB)** |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| $m=25$, serial, hot-tail-last, 5K/s, `μ=7,675` | 765 | 475 | 49.6 | 12 | 104 (10r) | 250 | **1,607** | **0.161** |
| $m=25$, serial, uniform 50%, 5K/s, `μ=7,675` | 765 | 475 | 49.6 | 404 | 104 (10r) | 250 | **1,999 (OVER)** | **0.161** |
| $m=25$, 2× per-part, uniform 50%, 5K/s, `μ=7,675` | 383 | 237 | 24.8 | 210 | 57 (9r PASS) | 250 | **1,137** | **0.082** |
| $m=25$, 2× per-part, uniform 50%, 5.5K/s, `μ=7,675` | 383 | 237 | 24.8 | 230 | 75 (10r) | 250 | **1,175** | **0.093** |
| $m=16$, 2× per-part, uniform 50%, 5.5K/s, `μ=6,587` | 383 | 245 | 39.2 | 257 | 185 (10r) | 250 | **1,320** | **0.156** |

#### E. Family F-mono (Narrowed Write-Rate Admission on Existing Monolithic Frozen-Live, `μ = 7,675/s`)

| Monolithic Build `C` | Admitted $\lambda$ | Rounds / Rem | `T*` (s) | `T* + 300 s` (vs 1,800) | Frozen Diff `D*` (vs 5M) | Pin at `T* + 300` (GiB vs 2.00) |
|---|---:|---:|---:|---:|---:|---:|
| Hist B (1,175 s) | 500/s | 2 / 2,759 | 1,257 | **1,557 (PASS)** | **0.63M** | **0.30** |
| Hist B (1,175 s) | 1,000/s | 3 / 3,172 | 1,352 | **1,652 (PASS)** | **1.35M** | **0.64** |
| Hist B (1,175 s) | 1,500/s | 4 / 3,502 | 1,462 | **1,762 (PASS)** | **2.19M** | **1.02** |
| Hist B (1,175 s) | 2,000/s | 5 / 4,174 | 1,591 | **1,891 (OVER)** | 3.18M | 1.46 |
| Hist A (1,300 s) | 1,000/s | 3 / 3,449 | 1,496 | **1,796 (PASS)** | **1.50M** | **0.69** |
| Hist A (1,300 s) | 1,500/s | 4 / 3,776 | 1,617 | **1,917 (OVER)** | 2.43M | 1.11 |

### 8.3 Bounded Outstanding Work vs. Bounded Cumulative Work (Explicit Contract Check)

**We explicitly refuse to reset global resource counters at unit boundaries.** Distinguishing peak from cumulative work in A2:

- **Peak outstanding work (dramatically reduced):**
  - Peak pinned CDC: `~0.12–0.29 GiB` logical (vs `7.45–9.70 GB` historical; `2 GiB` limit).
  - Peak comparison temp: `<1 GiB` per 1M-row unit (vs `46.716 GB` historical; `32 GiB` workspace limit).
  - Peak snapshot `xmin` age: `~30–50 s` per unit (vs `756 s` historical), preserving autovacuum health across the cluster.
  - Peak downstream publication diff at cutover: `~50K–150K` images for same-query FULL (vs `18.09M` historical; `5M` cap).
- **Cumulative work (HIGHER than monolithic frozen-live — must be priced honestly):**
  - **Total generated WAL:** Scaling the 3.551M build WAL (`5.382 GB` → `~37.9 GB` at 25M) + live differential refreshes (`~6M` rows over 1,200 s ≈ `~12 GB`) + mid-build candidate unit catch-up (`~3M` rows uniform ≈ `~6 GB`) + unit diffs/reporting indexes (`~5 GB`) = **`~61 GB` generated WAL** (vs `45.0–54.9 GB` in Attempts A/B). Retained WAL remains bounded near `max_wal_size` (`~4.3 GB`) only if checkpoints keep up without saturating disk I/O.
  - **Combined CPU/I/O throughput:** Under 5,000/s sustained ingestion, PostgreSQL must simultaneously service 5K/s source writers + 5K/s live differential refresh + candidate unit loads + candidate catch-up (`μ_cand ≥ 9,000/s` needed for 5.5K/s stress). Within 10 CPUs and 8 GiB RAM, live-priority throttling must explicitly cap candidate concurrency so live freshness never degrades beyond an owner-approved threshold.
  - **Global 1,800 s clock:** Remains an active constraint — serial A2 under uniform 50% mixed load (`~1,992 s`) exceeds 1,800 s; fitting 1,800 s under uniform mixed load requires ~2× parallel unit loading (`~1,043–1,198 s`) OR an explicit owner contract revision for total build duration once live freshness and pin retention are bounded.
  - **Cumulative `SHARE` disruption (if Option S1-periodic is chosen):** $m = 25$ fences × `<100 ms` = up to `2.5 s` cumulative across 20 minutes — a **contract change** vs `#1561`'s zero post-Phase-1 `SHARE` rule (avoided completely if Option S2-xid8 is chosen).
  - **Disk headroom (`2.5×` live size = 29.3 GB admission floor):** Simultaneous live (~11 GB + indexes) + candidate (~11 GB + indexes) + `<1 GiB` unit temp + `<0.5 GiB` pinned CDC + `~4.3 GiB` retained WAL + retired table remains within the existing 2.5× headroom model (dramatically better than Attempt A's ~122.4 GB peak growth caused by 46.7 GB diff temp + 7.45 GB CDC + 43M-row candidate!).

---

## 9. PostgreSQL Compatibility and Storage Implications

### 9.1 Family A2 on Plain Logged Heap (`relkind = 'r'`)

- **Supported APIs only:** Uses standard PostgreSQL 18 SQL/SPI DDL (`CREATE TABLE`, `CREATE INDEX`, `ALTER TABLE ... RENAME`, `ALTER TABLE ... OWNER TO`, `ANALYZE`), `pg_export_snapshot()` / `ImportSnapshot()` (or `pg_current_snapshot()` + `xid8` if S2-xid8 is selected), `pg_advisory_*lock`, and `ddl_command_end` event triggers. **Zero `unsafe` C catalog surgery**, zero `relfilenode` swapping.
- **Order-preserving V3 `sc0` inline insertion:** `src/dvm/row_id_v2.rs:1082` encodes `i64` with sign-bit flip big-endian `(v ^ i64::MIN).to_be_bytes()`, and `encode_bytes` escapes `0x00 -> 0x00 0xFF` with `0x00 0x00` terminator. For `SET_KEY(int4 branch, SCAN_KEY(int8 satz_id))`, loading each unit ordered by `(branch, satz_id)` appends monotonically at the rightmost leaf of each branch's B-tree subtree — avoiding random B-tree page splits while keeping `sc0` live for mid-build catch-up. (Actual insert overhead vs post-load `sc0` build must be measured in Experiment N1/N2.)
- **Interleaved reporting indexes (`sc1..sc4`):** Uses ordinary `CREATE INDEX` (NOT `CREATE INDEX CONCURRENTLY`) on the private candidate heap in two waves (`sc1 || sc2`, catch-up, `sc3 || sc4`, catch-up). Avoids `INVALID` concurrent-index crash states and double heap scans.
- **Relation OIDs, snapshots, prepared statements, dependencies, privileges, replica identity:** Identical to the proven Phase 0 `PO-4` contract (`PLAN_FULL_REFRESH_AVAILABILITY.md` §7.3): public name and logical `pgt_id` stay stable; physical `pg_class.oid` changes at rename; custom/generic `PREPARE` and PL/pgSQL cached plans replan transparently; queued `READ COMMITTED` readers observe complete new storage with zero OID errors; untouched pre-existing `REPEATABLE READ` snapshots and late-resolving long `READ COMMITTED` statements retain the documented MVCC caveat; external views, FKs, composite types, logical publications, RLS/non-default ACLs, and Delta V1 outbox bindings remain fail-closed rejected before mutation and rechecked under lock; `REPLICA IDENTITY FULL` preserved.
- **WAL, crash recovery, backup/restore, `pg_upgrade`:** All candidate storage, CDC buffers, and catalog state remain `WAL`-logged (`relpersistence = 'p'`). Standard `pg_basebackup`, PITR, logical/physical streaming replication, and `pg_upgrade` work without special hooks.
- **Physical CDC buffer reclamation:** `pg_trickle` already implements partitioned change buffers (`is_buffer_partitioned` / `detach_consumed_partitions`, `src/cdc/mod.rs:2505–2526`). Requiring partitioned change buffers (or empirically proving autovacuum FSM reuse plateaus `pg_total_relation_size`) is essential so advancing `min(F_live, F_cand)` physically bounds the 2 GiB pin metric.

### 9.2 Comparison with Family D (`relkind = 'p'`) and Family E

- **Family D** changes `relkind` from `'r'` to `'p'`, imposes PostgreSQL's partition-key-in-unique-index rule, and adds cross-partition planning/probe latency on non-partition-key indexes (`sc0`, `sc2`, `sc3`, `sc4`) unless queries carry partition-key predicates. It is viable only as an **opt-in** layout for explicitly partitioned stream tables.
- **Family E** (`relfilenode` swaps, stable-view wrappers, custom Table AMs) violates PostgreSQL's supported extension boundary or introduces multi-year kernel/upgrade/crash-recovery risk without solving the underlying reconstruction work.

---

## 10. Physical Recovery and Ownership Requirements

**Physical crash recovery remains an independent, cross-cutting mandatory veto** that no architectural change can bypass:

1. **Preserved negative evidence:** Three separate uncommitted allocation crashes in PR `#1739` left **49,152 unidentified bytes each** (six 8 KiB relation/FSM files) despite durable pre-allocation intent; the earlier adapter crash left **215,621,632 bytes**. Because PostgreSQL creates physical storage files and records pending-unlink entries in backend-local memory (`src/backend/catalog/storage.c:38–70`), a backend crash (`SIGKILL`/postmaster crash) before transaction commit leaves physical files with no committed `pg_class` row. A reservation proves budget responsibility, not file-level provenance.
2. **Mandatory recovery proof before production implementation (Experiment 2 lineage):**
   - Compare fresh candidate creation against **pre-committed empty private storage** (committing an empty tagged heap + `sc0` before heavy data writes so every allocation has a committed `pg_class` OID and generation comment tag, narrowing the uncommitted window to an empty 0-byte or tiny catalog-only transaction) AND explicitly test `TRUNCATE`/`REINDEX` filenode rotation.
   - Interrupt before allocation, after file creation before registration commit, after registration, during unit load, during `sc1..sc4` creation, during unit-diff staging, pre-commit cutover, post-commit pre-acknowledgement, and during deferred retirement — repeating ambiguous windows at least 3×.
   - Require exact old or new committed state, reconciled receipts, zero unexplained bytes before readmission, preserved quarantine on any ambiguity (never unlinking unowned files), and verified subsequent readmission.
3. **All five open Shadow safety blockers remain mandatory prior to any production activation:**
   - `#1643` — Whole-command rollback across returned errors / PostgreSQL `ERROR` / deferred precommit failures, recording failure durably in a separate transaction.
   - `#1644` — Generation-safe, OID-locked (`ConditionalLockRelationOid` + `performDeletion`) cleanup immune to concurrent DDL replacement races.
   - `#1645` — Post-commit reconciliation separating committed publication (receipt) from failed retirement housekeeping (never retrying or falling back to locked FULL after publication committed).
   - `#1646` — Enforcing remaining time, pinned CDC, and disk budgets through staging, lock queues, retries, and precommit (closing the 524,288 B vs 770,048 B overshoot).
   - `#1649` — Rejecting suppressed writes (private rules/triggers, execution-time descriptor checks, independent expected row counts).

---

## 11. Treatment of Previously Rejected Approaches (Evidence Ledger)

| Historical Approach | 1. Original Objective | 2. Mechanism Tested | 3. Measured Results | 4. Established Failure Modes | 5. Unresolved Uncertainties | 6. Shared by Family A2? | 7. What Materially Changes in A2 | 8. Does Previous Negative Evidence Still Apply? |
|---|---|---|---|---|---|---|---|---|
| **1. Repeated scanning of staged CDC** | Fast mixed-workload DVM catch-up (`#1601`, `#1739`) | Unindexed `pg_temp.__pgt_cdc_*` joined to `__pgt_cte_pk_stats_*` without `ANALYZE` | 20K mixed: **35,892,072** staged-row visits (51.565 s shadow, 49.587 s direct for 11,988 images). Temp row-ID index + stats cut materialization 42.390→7.252 s. | Quadratic nested-loop rescans on mixed windows; collapsed planner row estimates (94/1,000 vs 6.1M). | Exact cause of 91-min 25M mixed stall (`#1601`) remains unattributed. | **Yes** (A2 still runs `DeltaStage` + DVM catch-up on completed units & final drain). | Windows are much smaller (~50K–250K rows vs 6.5M), **but** mixed scan pathology still hits small windows (proved at 20K!). | **YES — still applies.** Must fix staged-CDC indexing/statistics and verify mixed replay before scaling A2. |
| **2. Segment-based direct reading (`#1711`)** | Avoid copying downstream diff into `changes_pgt_<id>` | Immutable signed segment reference + security-barrier direct reader | Segment pub: 11.377 vs 11.473 s. Direct reader: 211.273 vs 210.617 ms; blocked writers; retained 4.35 MB + 115 KB; pre-barrier control leaked out-of-window row. | No end-to-end gain, writer blocking, repeated row ranking, security-barrier complexity. | Multi-consumer and post-frontier reconstruction behavior untested. | **No.** A2 uses the ordinary durable signed `changes_pgt_<id>` buffer. | A2 shrinks cutover diff to ~50K–150K rows via moving live, making ordinary buffer append trivial (`<100 ms`). | **Remains STOPPED.** Not revived or repackaged. |
| **3. Stable-view generation storage (`#1739`)** | Preserve stable logical anchor & old-snapshot reads | Stable view / empty anchor routing reads/writes to replaceable monolithic leaf table | 20K mixed: 49.587 s direct vs 51.565 s shadow; 8 snapshot handoff timeouts in wide preflight; 3 GiB cgroup ceiling touched. | Left monolithic construction and catch-up completely intact; broke plain `relkind='r'` contract (`CREATE INDEX`, routing, caches). | Scaling, attribution, and storage bounds under 2.5× headroom unproven. | **No.** A2 keeps plain `relkind = 'r'` heap and P1 bounded rename. | A2 breaks up *construction* itself rather than wrapping a monolithic heap behind a view. | **Remains STOPPED** per `#1739` closeout. Not revived. |
| **4. Generation lifecycle experiments (`#1739`)** | Prove scheduled generation swaps, capacity accounting, & retirement | 2-slot overlay with 768 MiB reservation / 3 GiB DB cap; 20K wide scheduled FULL | 5 exact cycles + 4 differentials under retained reader; 57 retirement lock refusals survived; 8 snapshot timeouts; 146 s retirement wait. | Reservation formula failed to bound physical disk/WAL; snapshot handoff timeouts; incomplete lock attribution. | Exact attribution of 8 snapshot timeouts; physical storage envelope at scale. | **Partially** (A2 uses deferred retirement & multi-generation coordination with moving live). | A2 uses real physical admission checks + live-priority scheduling + bounded per-unit pins, not fixed 2-slot reservations. | **YES — lessons apply.** Must prove live-priority scheduling, bounded retirement, and exact wait attribution. |
| **5. Physical allocation leaks (`#1739`)** | Crash-safe private storage creation & cleanup | Durable intent + crash injection during uncommitted allocation | Adapter crash: **215.6 MB** leaked. Three uncommitted crashes: **49,152 bytes** (6 × 8 KiB) leaked each. | PG `storage.c` keeps pending-unlink list in backend RAM; uncommitted crash leaves unowned files. | Whether pre-committed empty storage + DML reuse eliminates or bounds orphan bytes across all phases. | **Yes** (A2 creates private heap, indexes, and unit diff tables). | Same allocation count as Ref (unlike Family D's $6m$ relations), making pre-committed empty storage testable cleanly. | **YES — mandatory independent veto.** Must be proven in physical-recovery tests before implementation. |
| **6. Frozen-live construction (`#1848`, `#1850`)** | Simplify Phase 4 by freezing live at $F_{\text{old}}$ | Single `Snap_0` + monolithic build + 5 indexes + frozen diff | 1,175–1,300 s builds exceed 1,000 s / 5M cap before replay; 18.09M exact diff; 7.45–9.70 GB pin; 31–145 s max C under 10-round model. | Mathematically impossible at 5K/s for historical build durations; breaches 5M, 2 GiB, and 1,800 s simultaneously. | Whether any ultra-fast frozen schedule <300 s exists remains unproved. | **No.** A2 explicitly abandons frozen-live by advancing `live` continuously. | Moving `live` collapses cutover diff to ~50K–150K and enables rolling pin release. | **Superseded by A2** (requires explicit owner decision revising `#1844`/`#1845`). |
| **7. Parallel same-heap construction (`#1851`)** | Cut monolithic 25M build+index below 300 s | 5 disjoint `satz_id` range loaders + 5 simultaneous B-trees on one heap | 200K mixed: **1.723×** (34.5% efficiency; 2.23× load, 1.31× index; 21 extension waits; skewed last lane). 3.551M control hit 8 GiB RAM during verification; **0 large pairs**. Optimistic projection ~419 s. | Poor scaling efficiency (skew + relation-extension waits + serial `ANALYZE` + `sc0` floor); unverified at 3.551M. | Actual large-scale 2×–5× load speedup under continuous writes. | **Optional (modest 2× only).** A2 does NOT require 5× scaling or <300 s construction! | A2 needs only ~1× (hot-tail) to ~2× (uniform mixed) load throughput to stay under 1,800 s, not 4–5× to beat 300 s. | **Partially applies:** Do not assume >2× parallel heap load scaling; measure real 2× efficiency & skew. |
| **8. Row-probe index construction (`#1852`)** | Cut `sc0` from 34.83 s to ≤19.83 s via index-order swap (`P→K` vs `K→P`) | Swap `sc0` and `sc1` order on 3.551M heap | Offline: 20.5 s of 34.83 s in first scan (`DataFileWrite` 465/506). Reporting waves alone (9.11 s) > 8.67 s allowance. Stage B stopped in setup before either index. | Even eliminating `sc0` delay failed the stricter 8.67 s historical A all-five allowance. | Whether first-scan write pressure transfers to `sc1` remains unresolved. | **No (eliminated).** A2 pre-creates `sc0` before Unit 1 and appends in key order; `sc1–4` run in interleaved ~40–49 s waves. | Eliminates the 277 s monolithic post-load `sc0` build entirely, shifting cost to inline ordered B-tree appends (must be measured in N1/N2!). | **Does not block A2**, though first-pass dirty-buffer write pressure during `sc1` after bulk load remains a real cost to measure. |
| **9. Large-workload exact verification (`#1851`, `#1852`)** | Exact multiset comparison inside 6 GiB / 8 GiB ceiling | Replaced SQL `EXCEPT ALL` (hit 8 GiB + 4 KiB) with bounded external binary run-merge + 1 MiB discard hints | File-only 3.551M test: **0/0 diffs**, 5.44 GB, 82 runs, **68,760 KiB RSS**, 92.65 MB file counter, 153.67 MB group peak, 65.7 s, 79 ms TERM cleanup. | SQL `EXCEPT ALL` blew 8 GiB RAM; file-only pass did not run alongside live PostgreSQL. | Simultaneous PostgreSQL + verifier memory residency on quota-backed DB volume. | **Retained as research oracle.** | In A2, both runtime unit-diff and research verification operate on bounded ~1M-row units, keeping memory/temp far smaller. | **Retain bounded binary verifier**; do not claim file-only pass certifies large PostgreSQL runs. |
| **10. Research harness monitoring (`#1852`)** | Enforce ≤100 ms monitoring gap and 25 ms lock timeout | In-container `watch.c` polling cgroup + `/proc` + VirtioFS flush; `psql` setup without `lock_timeout` | Setup failed on **186.160 ms** monitor gap and **52.254 ms** setup `ShareLock` behind autovacuum. | Monitor competed inside container cgroup & flushed to VirtioFS; setup connection omitted `lock_timeout`. | None — root cause directly identified in `watch.c` and `pair.py`. | **Yes (applies to any future DB experiment).** | Mandatory harness remediation specified in §14.1 before Experiment N1 executes. | **YES — mandatory prerequisite** before any future database execution. |

---

## 12. Recommended Initial Query and Feature Scope

Availability-preserving FULL refresh should be decomposed into **distinct, honest capabilities** rather than promised as one universal mechanism:

| Capability / Scope Tier | Supported Queries & Layouts | Internal Mechanism | Relationship to `#1519`, `#1561`, `#1562`, `#1800–#1802` |
|---|---|---|---|
| **Tier 0 (Shipping Today — Unchanged)** | All stream tables | Ordinary `DIFFERENTIAL` + `#1504`/`#1516`/`#1540`/`#1556` + `locked` FULL (`full_refresh_strategy = 'locked'`). | Already solves `#1486` elective FULL outages. Remains production default until full qualification & rollout decision. |
| **Tier 1 (Recommended Initial Availability-Preserving Scope — A2 Core)** | **Partition-decomposable** deferred stream tables on logged local plain heaps (`relkind = 'r'`), logged trigger CDC, partitioned (or vacuum-verified) change buffers: Scans, Filters, Projections, key-partitioned `UNION ALL` (including `#1486`'s `silver.umsatzstatistik → gold`!), and compatible Phase 7 SQL changes within the same query class. | **Family A2:** Rolling key-range unit construction + independently advancing live + unit-scoped exact diff + interleaved reporting indexes + bounded P1 rename + deferred retirement. | Satisfies `#1519` & `#1561` for `#1486` (with explicit owner revision of frozen-live & snapshot-boundary contracts), integrates `#1800` (Phase 6) early, and provides a direct foundation for `#1801` (Phase 7) and `#1802` (Phase 8 dbt) for this class. |
| **Tier 2 (Future Phase 5+ Expansion — Separate Qualification)** | Partition-key-colocated `InnerJoin`/`LeftJoin`/`FullJoin`/`SemiJoin`/`AntiJoin`, `GROUP BY` aggregates, `DISTINCT`, and `WINDOW (PARTITION BY key)`; plus opt-in **Family D** for explicitly partitioned stream tables (`relkind = 'p'`). | Same A2 unit engine with key-colocation static prover & auxiliary-column oracle (`#1562` revised). | Achieves the partition-colocated subset of `#1562`. |
| **Explicit Permanent / Long-Term Exclusions (Fail Closed to `locked` FULL or `defer`)** | Non-colocated joins, global aggregates without partition key, unpartitioned windows, `LIMIT`/`OFFSET`, `FullOnly` queries, broken-CDC recovery (`frontier IS NULL`), external views/FKs/publications/Delta V1 outboxes, strict/immediate graphs, semantic changes emitting `>5M` downstream images to downstream STs. | Explicit, observable diagnostic + `locked` FULL (or `defer` under `shadow_required`). | Prevents false promises and unbounded resource risk. Any narrowing of `#1519`/`#1561`/`#1562` acceptance criteria requires **explicit maintainer approval** — this report does not quietly close or redefine any existing obligation. |

---

## 13. Revised Phase 4–8 Roadmap and Superseded Owner Decisions

### 13.1 Explicit Evaluation of Phase Ordering Questions

1. **Must independently advancing live (`#1800` / Phase 6) move earlier?** **YES.** Mathematical analysis (§3, §8) proves that rolling unit construction cannot release source CDC pins or stay below the 5M diff cap while `live` is frozen. Phase 6's moving-live reconciliation is an architectural **prerequisite** to non-monolithic construction, not a later enhancement.
2. **Should Phase 4 become a narrower architectural proof stage?** **YES — split explicitly** into **Stage 4A (Architectural & Recovery Proof)** at 20K–200K scale (Experiment N1 + physical recovery + mixed replay + bounded exact publication) and **Stage 4B (Original 25M Qualification)**, preserving the distinction between research, architectural proof, implementation, bounded qualification, original full-scale qualification, and production activation.
3. **Should physical recovery precede prototype/implementation work?** **YES for implementation, parallel-gated for N1:** Experiment N1 is a minimal 20K/200K research falsification of the *correctness and mechanism* of A2 (zero production code). Before any production implementation resumes, **physical crash recovery** (solving the three 49,152-byte uncommitted leaks) and the five safety blockers (`#1643`, `#1644`, `#1645`, `#1646`, `#1649`) remain an unconditional hard gate.
4. **Does Phase 5 (`#1562`) eligibility need revision?** **YES.** Phase 5 must adopt the **partition-decomposability static prover** (admitting key-colocated joins/aggregates/distinct while explicitly excluding non-colocated joins and global aggregates from A2) alongside the three-identity generation model (`semantic_generation`, `storage_generation`, `cost_model_generation`).
5. **Do Phase 7 (`#1801`) live semantic deployments remain compatible?** **YES — strongly improved.** Because A2 already keeps `live` advancing via Phase 6 and computes unit-scoped exact diffs + `#1845` residual cancellation, Phase 7 adds frozen new-contract capture registration across old∪new sources without building a second engine.
6. **Does Phase 8 (`#1802`) dbt integration remain independent of unqualified mechanisms?** **YES.** `dbt-pgtrickle` stays 100% decoupled until engine Stages 4B–7 are qualified and containment is lifted by a separate rollout decision.

### 13.2 Proposed Revised Stages (Subject to Owner Approval)

| Stage | Kind | Gate & Required Evidence |
|---|---|---|
| **Stage R1 (This Report + Owner Decisions)** | Research / Decision | Owner decides: (1) adopt A2 vs narrow vs suspend, (2) snapshot boundary S1-periodic vs S2-xid8, (3) fund harness repair + Experiment N1. |
| **Stage P1 — Harness Repair + Experiment N1** | Architectural Proof (Research Only) | Fix both Stage B harness defects (§14.1). Execute N1 (20K/200K rolling units + key movement + advancing live + pin release + inline `sc0` overhead + physical CDC reclamation). **STOP if falsified.** |
| **Stage P2 — Physical Recovery & Mixed Replay Proof** | Architectural Proof (Research Only) | Independently prove zero unexplained bytes across repeated uncommitted/committed crashes (resolving 49,152-byte leaks), fix 35.9M staged-CDC scan pathology, and measure dual-maintenance $\mu_{\text{cand}}$ at 200K–3.5M scale. |
| **Stage I1 — Contained Implementation (A2 + `#1800` + `#1643–#1649`)** | Implementation (Contained) | Implement A2 lifecycle, moving-live reconciliation, 3-identity generations, `#1643–#1649` safety fixes, and partition-decomposability admission. Keep `full_refresh_strategy = 'locked'` and Shadow contained. |
| **Stage Q1 — Bounded Qualification** | Bounded Qualification | Installed E2E + fault/crash/2PC/DDL/restart/upgrade suites at 20K–3.5M under unchanged resource/availability budgets. |
| **Stage Q2 — Original 25M Qualification (`#1561` revised)** | Full-Scale Qualification | Matched Locked vs A2 25M-row, 61-col `silver → gold` insert + mixed runs with full attribution, exact oracles, and 5 differential cycles. |
| **Stage P5/P7/P8 — Colocated Eligibility, Semantic Deployments, dbt** | Expansion & Activation | Expand to key-colocated joins/aggregates (`#1562`), opt-in async `ALTER QUERY` (`#1801`), opt-in dbt (`#1802`), and separate production activation decision. |

### 13.3 Prior Owner Decisions Requiring Explicit Superseding Before This Roadmap Becomes Authoritative

1. **`#1844` (Phase 4 architecture & frozen-live gate):** Selected monolithic private heap with frozen live and Experiments 1→5 in strict order. Must be superseded to authorize non-monolithic unit construction + advancing live and replace monolithic Experiment 1 with Experiment N1.
2. **`#1845` (Phase 6–8 sequencing):** Kept frozen-live Phase 4 qualification strictly separate from Phase 6 moving-live (`#1800`). Its exact `#1845` reconciliation equation and live-priority / Phase 7 / Phase 8 constraints are **preserved intact**, while its sequencing (deferring `#1800` until after frozen-live Phase 4) must be superseded.
3. **`#1561` (Phase 4 acceptance contract):** Requires explicit owner decision on (a) whether bounded periodic `<100 ms` per-unit `SHARE` fences are permitted (Option S1-periodic) or 0 ms post-Phase-1 `SHARE` is retained via Option S2-xid8, and (b) explicit partition-decomposable query scope.
4. **`#1850`, `#1851`, `#1852`:** Closed/suspended incremental monolithic construction screens; their negative evidence and harness findings remain permanently preserved, and no monolithic schedule optimization resumes.

---

## 14. Harness Remediation Specification and Smallest Decisive Next Experiment

**This section is a design specification only — NOT authorization to execute any database workload.**

### 14.1 Mandatory Experimental Methodology & Harness Remediation (Before Any Future DB Run)

Root-cause inspection of the archived Stage B control (`1852-index-order-control-20261226/raw.tar.gz`) identified the exact code defects behind both failures:
- **186.160 ms monitoring gap (`watch.c`):** `watch.c` ran *inside* the container cgroup competing with PostgreSQL CPU/I/O, reopened `/sys/fs/cgroup/` files 9 times per 25 ms loop, walked all of `/proc/<pid>/status`, and called `fflush()` to a file on the macOS VirtioFS bind mount on every tick — stalling under PostgreSQL index-build I/O pressure.
- **52.254 ms setup lock wait (`pair.py:789`):** `pair.py` set `lock_timeout='25ms'` on Python `psycopg` connections (`c`, `helper`, `builder`) but omitted it on the `psql` setup subprocess creating `source_freshness_a_1`, which blocked behind autovacuum.

Before any future database experiment is admitted, the research harness **must** implement and preflight-verify all eight controls without relaxing any threshold:

1. **Enforced ≤100 ms monitoring gap without I/O stalls:** Run the cgroup watcher as a decoupled low-overhead process with pre-opened file descriptors (`pread` at offset 0 on `memory.current`, `memory.peak`, `memory.stat`, `memory.events`, `cpu.stat`, `statvfs`), elevated scheduling priority (or outside the contended DB CPU quota while reading the target container's cgroup path), writing fixed-size records into an in-memory `tmpfs` ring buffer flushed asynchronously/batched off the critical tick path. Keep the strict `100 ms` gap abort trigger unchanged — zero tolerance relaxation.
2. **Trustworthy complete high-water evidence:** Capture kernel-maintained `memory.peak`, `memory.events` (`max`, `oom`, `oom_kill`), `memory.swap.current`, `memory.stat` (`file`, `anon`, `file_dirty`, `file_writeback`), and disk high-water continuously from container boot through teardown. Any missing sample or gap `>100 ms` remains an immediate fail-closed abort.
3. **Universal `25 ms` lock timeout on every connection (including setup):** Pass `-c lock_timeout=25ms` as a **PostgreSQL server startup default** in `postgres` command arguments (covering `psql`, setup, background workers, and all test connections by default), plus explicit session verification. Any legitimate setup DDL (e.g., fixture loading before timed workload) must disable autovacuum on fixture tables during seeding or retry cleanly under the 25 ms budget rather than disabling `lock_timeout`.
4. **Pre-workload configuration verification gate:** Before admitting any workload, run a deterministic preflight assertion verifying `SHOW lock_timeout` (`25ms`), `SHOW wal_level` (`logical`), `SHOW fsync` (`on`), `SHOW synchronous_commit` (`on`), `SHOW full_page_writes` (`on`), `SHOW shared_buffers`, `SHOW work_mem`, `SHOW maintenance_work_mem`, cgroup `memory.max` (`6656 MiB`), `memory.swap.max` (`0`), host/VM free space (`>32 GiB`), and watcher latency (`max_gap < 50 ms` over a 5 s stress self-test).
5. **Fail-closed preservation:** Any preflight mismatch, guard trip, missing monitor sample, or lock-timeout violation immediately halts the arm and cancels all remaining arms with zero automatic retries.
6. **Complete monitoring and connection identity logging:** Log `application_name`, backend PID, `leader_pid`, `lock_timeout`, transaction isolation, and monotonic/UTC timestamps for every single connection (including setup `psql`, writers, readers, live refresh, candidate builder, and verifier) into a single machine-readable manifest.
7. **Demonstrated bounded cancellation and cleanup:** Retain the Stage A cancellation self-test (injecting `SIGTERM` mid-workload and mid-verification) proving clean exit, zero surviving processes/containers/volumes, and scratch removal within `<1 s`.
8. **Strict failure taxonomy:** Classify monitor gaps, mount rejections, or unverified connection configs as `HARNESS_FAILURE` (never `ARCHITECTURAL_FAILURE` and never a pass), preserving raw traces separately so architectural verdicts rest solely on valid, instrumented runs. Retain the verified memory-bounded binary merge comparator (`1852-file-merge-20261226`, 68.76 MiB RSS, 0/0 diffs on 3.551M rows) as the verification oracle, keeping file-only verification evidence strictly distinct from installed-PostgreSQL resource compliance.

### 14.2 Smallest Decisive Next Experiment: Experiment N1 — Non-Monolithic Unit Construction, Moving-Live Reconciliation, and Pin-Release Falsification

The cheapest experiment capable of **falsifying Family A2's core claim** tests **correctness, rolling CDC pin release, unit-scoped reconciliation, inline `sc0` overhead, and dual-maintenance behavior** on a **20K + 200K fixture** (NO 25M campaign).

1. **Hypothesis & architectural assumption:** Constructing a replacement logged heap in $m$ disjoint exhaustive key-range units with rolling proved snapshots while `live` advances via ordinary `DIFFERENTIAL` (a) produces exact multiset equality against an independent full-table oracle at one common publication boundary under all cross-unit key movements, duplicates, NULLs, and 2PC; (b) releases source CDC pins per unit so physical `pg_total_relation_size(changes_<oid>)` stays bounded well below monolithic pinning; (c) keeps inline ordered `sc0` insertion overhead modest (`≤35%` of load time); and (d) sustains candidate catch-up margin $\mu_{\text{cand}} > \lambda$ while `live` simultaneously refreshes.
2. **Exact mechanism tested:** (i) $m = 8$ disjoint exhaustive `satz_id` units ($R_1 \dots R_8$, including `NULL` and open outer ends) on one private logged heap with pre-created `sc0`; (ii) rolling unit snapshots (using the owner-selected Option S1-periodic or S2-xid8 prototype); (iii) filtered mid-build catch-up on $B_{u-1}$; (iv) concurrent live `DIFFERENTIAL` refreshes; (v) per-unit exact diff $D_u^{\text{base}}$ + `#1845` residual cancellation; (vi) 2-wave interleaved `sc1..sc4` + final drain + bounded rename; (vii) physical CDC reclamation comparing unpartitioned vs partitioned `changes_<oid>`.
3. **Minimal research prototype:** External SQL/Python research driver on the pinned PG 18.7 image (zero changes to shipping `pg_trickle` defaults or containment; optional isolated test-only branch ONLY if S2-xid8 `source_xid` column is selected by the owner).
4. **Pinned baseline & environment:** Source `f28cef3e04b97fc7bebab8a1a7d5404912882887` (or current reviewed `main` pinned at authorization), freshly verified digest-pinned PG 18.7 Testcontainer, 10 CPUs, 8 GiB hard RAM (`6 GiB` acceptance ceiling, `6,656 MiB` no-swap cgroup, `512 MiB` outside reserve), 1 GiB `shared_buffers`, 64 MiB `work_mem`, 32 GiB workspace, `wal_level = logical`, `fsync = on`, `synchronous_commit = on`, `full_page_writes = on`, logged statement CDC, remediated harness (§14.1).
5. **Representative query shape:** The exact `#1486` 92/8 2-branch computed `UNION ALL` (61 columns, casts + `rtrim(translate(...))`, `row_probe_v1(__pgt_row_id)` `sc0` + 4 reporting B-trees `sc1–4`, `REPLICA IDENTITY FULL`, deferred `SUM`/`COUNT` gold consumer).
6. **Smallest useful workload:**
   - **Arm N1-A (20K Adversarial Correctness, seed 1662, $m = 8$ units):** Deliberately slow unit pacing under continuous mixed I/U/D + adversarial injections to stress every boundary condition.
   - **Arm N1-B (200K Paired Mechanism Screen, seed 1662, $m = 8$ units, unpartitioned vs partitioned CDC buffer + inline `sc0` vs post-load `sc0` control):** Continuous mixed writes at 5,000 rows/s (with live refreshing every 2 s + gold downstream + 6 readers + 1 Hz unrelated stream) through build, interleaved `sc1–4`, final drain, atomic rename, and **5 post-cutover differential cycles**.
   - **Zero 25M runs.**
7. **Adversarial correctness cases (mandatory in N1-A):**
   - Cross-unit `UPDATE` key movement in **all 4 directions**: `Built → Unbuilt`, `Unbuilt → Built`, `Built → Current R_u`, `Current R_u → Built` (each crossing unit boundaries during $(F_{u-1}, F_u]$).
   - Duplicate rows with identical keys and distinct/identical payloads; `NULL` vs empty string; `NULL` partition keys in $R_1$; numeric `1.0` vs `1.00`; signed zero `-0.0` vs `0.0`; forced probe hash collisions.
   - Deliberately injected **stale/corrupted untouched live row** in $R_2$ (proving non-circular detection and exact repair in $D_{\text{final}}$).
   - Open **2PC prepared transaction** spanning a unit boundary (`COMMIT PREPARED` and `ROLLBACK PREPARED`).
   - **Live overtake** ($F_{\text{live}} > F_{\text{cut}}$ before cutover), **paused downstream consumer** retention check, **concurrent DDL** (`ALTER TABLE` / index drift on `live`), and **negative controls** (dropped, duplicated, and reordered reconciliation receipts — each must fail closed!).
8. **Independent exact oracle:** Reconstruct exact source state at $F_{\text{cut}}$ from deterministic seed + complete writer transaction ledger using native defining SQL (never trusting `live` or candidate SQL), and verify **both** `silver` (61 columns + exact V3 `__pgt_row_id` + multiplicities) and `gold` via the verified bounded binary run-merge comparator (`0/0` missing/extra) at cutover and after 5 subsequent differential cycles. Independently compare `D_final` against direct full-table `C(F_cut) ⊖ A(F_live)` at every cut!
9. **Expected resource behavior:** Aggregate memory `≤3 GiB` (well under 6 GiB ceiling); verifier RSS `≤100 MiB` (`≤256 MiB` limit); peak logical pinned CDC `≤1/4` of monolithic control; unit-diff temp `<100 MiB`; zero monitor gaps `>100 ms`.
10. **Required measurements:** Per-unit load time, inline `sc0` overhead vs post-load `sc0` control, per-unit mid-build catch-up time & rate ($\mu_{\text{cand}}$ under active live refresh), live refresh latency degradation vs live-alone control, `sc1–4` interleaved wave time, final drain rounds & residual, logical vs physical `pg_total_relation_size(changes_<oid>)` trajectory (unpartitioned vs partitioned), WAL generated/retained, unit-diff time/temp, cutover `ACCESS EXCLUSIVE` hold, per-unit `SHARE` wait (or 0 ms under S2-xid8), reader/writer/unrelated-stream latencies, and exact oracle diffs.
11. **Execution & arm budgets:** **Maximum 5 disposable arms, 45 minutes wall-clock total** (10 min harness preflight + self-test, 1 × 150 s N1-A adversarial arm, 3 × 300 s N1-B mechanism arms [live-alone baseline, A2 unpartitioned CDC, A2 partitioned CDC], 1 × 150 s cancellation arm, 5 min closeout). One container at a time, zero automatic retries.
12. **Acceptance criteria (all required to advance to Stage P2):**
    - Zero exact binary differences across all adversarial cases, cutover, `D_final` vs independent full subtraction, and 5 post-cutover differential cycles; 100% of negative controls fail closed.
    - Physical `pg_total_relation_size(changes_<oid>)` demonstrably plateaus / shrinks as `min(F_live, F_cand)` advances across units (at least in the partitioned-CDC arm).
    - Inline `sc0` bulk-load penalty `≤40%` vs unindexed load (or clearly bounded so 25M projection fits 1,800 s with ≤2× loading).
    - Live refresh p95 latency stays bounded and candidate maintains positive service margin ($\mu_{\text{cand}} > \lambda$) during simultaneous live refreshing.
    - All availability/lock/resource/monitor gates pass cleanly with zero `HARNESS_FAILURE`.
13. **Rejection criteria (any one falsifies A2):**
    - Any missed row, duplicate corruption, wrong `D_final`, key-movement error, or un-caught stale live row.
    - Inline `sc0` insert overhead explodes (`>100%` load slowdown / severe WAL amplification) making 25M unviable even at 2× loading.
    - Physical CDC buffer size fails to stay bounded across rolling units even with partitioned buffers.
    - Dual-maintenance contention collapses $\mu_{\text{cand}} \le \lambda$ or degrades live refresh unacceptably.
14. **Early termination conditions:** Immediate abort of the arm and cancellation of all remaining arms on any correctness mismatch, monitor gap `>100 ms`, memory `>6 GiB`, `lock_timeout` violation, unrelated-stream stall, or host/VM free-space guard trip.
15. **Required evidence & reproducibility artifacts:** Fresh directory under `benchmarks/full-refresh-availability/results/n1-<date>/` containing pinned source/image/harness SHA-256 manifests, preflight assertions, raw logs, time-series JSON, `EXPLAIN (ANALYZE, BUFFERS, WAL)` plans, oracle diffs, cleanup/file inventory, and offline reproduction script.
16. **Owner decisions required before execution:** Approval of Tickets 1, 2, and 3 on Wayfinder map `#1842` (architectural pivot to A2, snapshot boundary contract S1-periodic vs S2-xid8, and funding for harness remediation + N1).

---

## 15. Explicit GO / NO-GO Criteria

| Decision Gate | GO Criteria (All Required) | NO-GO Criteria (Any One Stops) |
|---|---|---|
| **Gate 1: Approve Experiment N1 (Now)** | Owner approves A2 pivot (revising frozen-live `#1844`/`#1845` & narrowing to partition-decomposable queries), selects S1-periodic vs S2-xid8, and approves the 45-min / 5-arm budget after §14.1 harness remediation. | Owner declines moving Phase 6 earlier, rejects both S1-periodic and S2-xid8, or judges `DIFFERENTIAL` + `locked` FULL sufficient → **Suspend programme**. |
| **Gate 2: Advance from N1 to Stage P2 (Physical Recovery & 3.5M Dual-Load Proof)** | N1 passes all §14.2 acceptance criteria cleanly with zero harness defects, exact adversarial reconciliation, bounded physical CDC pin, viable inline `sc0` overhead, and positive $\mu_{\text{cand}} > \lambda$ under active live refresh. | Any correctness/key-movement failure, non-reclaimable physical CDC growth, inline `sc0` explosion (if so, evaluate opt-in Family D only if owner approves `relkind = 'p'`), or dual-maintenance throughput collapse. |
| **Gate 3: Resume Contained Production Implementation** | Stage P2 proves (a) **zero unexplained physical bytes** across all interrupted allocation windows (resolving the 49,152-byte leaks), (b) mixed-workload replay free of quadratic staged-CDC scans, (c) positive dual-maintenance margin at 3.5M scale projecting comfortably inside 1,800 s / 2 GiB / 5M / 10 rounds at 25M, and (d) explicit plan for `#1643–#1649`. | Any unowned physical allocation leak, unattributed mixed stall, or 3.5M projection failing 1,800 s / 2 GiB / 10 rounds under stress. |
| **Gate 4: Production Activation / Changing Default** | Full original 25M insert + mixed qualification (`#1561` revised), all `#1643–#1649` closed, fresh + upgrade parity, full CI & independent review, and a **separate explicit owner rollout decision**. | Any scale regression, availability wait breach, unverified oracle, or unresolved safety issue. `full_refresh_strategy` remains `'locked'` by default. |

---

## 16. Conditions Under Which the Entire Programme Should Be Suspended

The `#1519` availability-preserving FULL refresh programme should be **formally suspended** (retaining `DIFFERENTIAL`, the `#1503`/`#1504`/`#1516`/`#1540`/`#1556` fixes, `locked` FULL as default, and Shadow FULL contained/archived) if **any** of the following occur:

1. **Owner strategic judgment:** Given that ordinary `DIFFERENTIAL` already handles 1M-row bursts in 57.3 s and full real-world ERP months with zero outages (`#1486`, `#1519` c3), the owner decides that the engineering and operational complexity of non-monolithic moving-live construction (A2) or native partitioned storage (D) is disproportionate to the remaining mandatory-FULL product value.
2. **Experiment N1 falsifies A2** (correctness/reconciliation failure, non-reclaimable physical CDC growth, inline `sc0` collapse, or dual-maintenance throughput collapse $\mu_{\text{cand}} \le \lambda$) AND the owner declines both opt-in Family D (`relkind = 'p'`) and narrowed low-rate Family F-mono (`≤1–1.5K/s`).
3. **Physical recovery remains unsolvable within supported PostgreSQL 18 boundaries:** Pre-committed empty storage and crash-injection testing fail to eliminate unexplained orphan bytes (`49,152`-byte class) with positive ownership and safe readmission.
4. **Dual-maintenance contention at 3.5M scale fails the global envelope:** Even with 2× unit loading and interleaved reporting indexes, combined live + candidate WAL/I/O saturates the 10-CPU / 8-GiB envelope so that either live freshness regresses unacceptably or projected 25M duration/drain cannot fit inside unchanged limits.
5. **Programme interference:** Any work under `#1519` threatens to delay or destabilize independent TimescaleDB compatibility (`#1847`/`#1849`), ordinary production stabilization, or `v1.0` readiness.

---

## Final Decision

**GO for a non-monolithic same-heap architecture.**

**Why:** Monolithic frozen-live construction fails three coupled mathematical walls at 25M rows × 5,000 inserts/s (5M frozen output cap, 2 GiB pinned CDC cap, and 10-round/46.7 GB diff wall), and advancing live alone without breaking monolithic construction still breaches the 2 GiB pin cap before catch-up begins. **Family A2 (Rolling Key-Range Unit Construction with Independently Advancing Live on a Single Logged Heap, explicitly scoped to partition-decomposable queries)** is the simplest PostgreSQL-native architecture that breaks all three walls simultaneously while preserving `relkind = 'r'`, exact multiset semantics, and the Phase 0–8 lifecycle contract.

**Remaining uncertainties:** Inline ordered `sc0` B-tree maintenance overhead, physical `pg_total_relation_size` CDC buffer reclamation, dual-maintenance throughput ($\mu_{\text{cand}}$ under live refresh contention), global 1,800 s margin under uniform mixed writes, physical crash recovery (49,152-byte uncommitted leaks), and mixed replay attribution (`#1601`).

**Exact next owner decisions (tracked on [Wayfinder map `#1842`](https://github.com/trickle-labs/pg-trickle/issues/1842)):**
1. Decide whether to pivot availability-preserving FULL to the **non-monolithic same-heap architecture with moving live (Family A2, partition-decomposable scope)** — superseding the frozen-live `#1844`/`#1845` gate — versus narrowing to low-rate workloads (F-mono), pursuing opt-in partitioned storage (D), or suspending `#1519`.
2. If A2 is selected, decide the **per-unit snapshot boundary contract** (bounded periodic `<100 ms` `SHARE` fences under revised `#1561` vs. lock-free `xid8` `source_xid` Protocol S2) and partitioned CDC buffer requirement.
3. Authorize only **harness remediation (§14.1) + Experiment N1 (§14.2)** (5 arms, 45 min max, 20K/200K scale, zero 25M execution, retaining independent physical recovery as a mandatory follow-on gate).
