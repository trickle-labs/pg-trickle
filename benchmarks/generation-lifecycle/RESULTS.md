# Readers stayed available while the writer waited for FULL

**No-go for production or scale qualification.** The installed refresh can publish a separate serving generation atomically with its signed changes. It still rebuilds a private physical stream table under source locks, then pays for an extra indexed copy. A crash left substantial unaccounted physical storage despite successful logical rollback. Refusing the next build limits further exposure but leaves refresh unavailable.

[Protocol and reproduction](README.md) · [Small run](evidence/small.jsonl) · [Wide run](evidence/wide.jsonl)

One successful publication per fixture, with a separate fault cluster. The small fixture has 100 rows and 10 business columns. Wide has 20,000 rows, 61 business columns and five serving indexes. Two updates, one delete and one insert yield six signed images. The fenced insert is additional. These observations describe a local Docker run, with no throughput or tail guarantee.

| Measurement | Small | Wide |
|---|---:|---:|
| Reservation / empty indexes, ms | 9.142 / 7.090 | 8.002 / 4.484 |
| Locked FULL including signed CDC, ms | 95.810 | 23,668.951 |
| Indexed serving copy, ms | 1.431 | 5,623.379 |
| Attach, ms | 2.132 | 4.001 |
| Pointer and bookkeeping, ms | 1.880 | 2.236 |
| Commit, ms | 2.787 | 47.682 |
| Complete refresh, ms | 126.760 | 29,369.370 |
| Source insert elapsed, ms | 76.037 | 29,280.722 |
| Prepared overlap count / p99 / max, ms | 32 / 6.439 / 6.439 | 8,057 / 3.631 / 8.231 |
| Scan overlap count / p99 / max, ms | 32 / 6.485 / 6.485 | 2,242 / 13.542 / 29.009 |
| Refresh interval WAL, bytes | 332,520 | 617,357,760 |
| Database after commit, bytes | 12,228,287 | 900,743,695 |
| New serving relation, bytes | 147,456 | 217,587,712 |
| Database sampled before switch, bytes | 12,342,975 | 1,330,512,399 |
| Unmapped bytes after publication crash | 0 | 215,531,520 |
| Concurrent detach / retirement retry, ms | 3.791 / 49.316 | 5.732 / 69.778 |
| A immediately after FULL, ms / WAL bytes | 51.481 / 75,488 | 49.609 / 174,912 |
| B catch-up after cycle one, ms / WAL bytes | 38.075 / 85,864 | 32.720 / 194,336 |
| Differential median engine / apply with commit / signed oracle, ms | 45.332 / 3.269 / 2.648 | 74.602 / 6.881 / 7,834.079 |
| Final database, bytes | 12,547,775 | 685,842,959 |

Both final runs completed five consecutive differential cycles with exact parent, serving and downstream multisets. A consumed FULL immediately. B caught up on cycle one after the retirement restart. The signed oracle dominated the measured wide differential transaction. It runs inside the test transaction to compare the unmodified serving image before applying the new signed batch. Its cost is test overhead.

No measured overlapping query reached 50 ms. Retained snapshots prevented premature reclamation, and the late first read still saw the old key. The standalone experiment at local revision ccf1bb47 recorded wide point/scan p99 of 3.556/10.508 ms across 20 publications with simulated mirrors. Different server, reader windows and workloads preclude a paired regression claim. Here the two real children read engine. Only the view's clients have the measured availability.

Logical rollback passed in both final runs. Both wide attempts left the same nonzero unmapped size and refused further admission. Small varied from 57,344 bytes in the initial evidence to zero in the final run. The fault containers were discarded separately from the clean runs. The file scan does not establish which PostgreSQL operation created every byte or whether the files persist indefinitely. The clean runs separately showed that an interrupted retirement rolls back, leaves both slots charged against the count and permits retry after verification. The paused child's data and frontier survived that restart. The old generation was removed before B caught up from logged changes.

## Decision

Keep locked physical storage and #1721 containment. Do not add this duplicate serving copy to production. For another isolated experiment, the extension would need to build directly into a registered generation, preserve existing signed comparison, couple the pointer to success finalization and prove a shorter safe writer fence with real pending source transactions. That work would also need a crash-safe allocation and reconciliation protocol, bounded backlog accounting for paused consumers and scheduler retry tests. The current manual adapter cannot establish those properties.

## Independent review

A separate agent reviewed source and logs without running the database. After the initial review changes described in the protocol, it flagged the interrupted wide attempt as incomplete. It rechecked executable 35ebae8, both final logs, cycle counts, child coverage, medians and the wide admission refusal. It found no blocker to publishing this draft negative result. This review does not qualify the design for deployment.
