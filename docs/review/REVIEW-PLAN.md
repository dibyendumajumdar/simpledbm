# SimpleDBM RSS review plan

Review [simpledbm-rss](../../projects/simpledbm-rss/) from the lowest-level
dependencies upwards. Identify and fix correctness defects, add regression
tests, and record the evidence and changes for each package.

Build and test with Maven and JDK 25. Use Java 25 language features and
standard library APIs where they improve a fix or test. Avoid unrelated
rewrites and preserve public APIs and on-disk formats during bug fixes.

## Review order

The order follows the [component model](../component-model.dot) and the Java
dependencies. Each row covers the corresponding API, implementation and tests.
Create a dedicated Markdown file in this directory when starting each package,
then link it in the table and update its status as work progresses.

| Order | Package | Component and review focus | Review | Status |
| --- | --- | --- | --- | --- |
| 1 | `st` | Storage containers, factory and manager. File I/O, durability, locking and resource ownership | [st.md](st.md) | First pass complete, follow-ups recorded |
| 2 | `latch` | Latch compatibility, ownership, upgrades, downgrades and wakeups | [latch.md](latch.md) | First pass complete, follow-ups recorded |
| 3 | `wal` | Trace callers and test the public contract for append, flush, reads and scans | [wal.md](wal.md) | First pass complete, risks recorded |
| 4 | `pm` | Page identity, serialization, checksums and page I/O | [pm.md](pm.md) | First pass complete, follow-ups recorded |
| 5 | `sp` | Slotted pages. Slot reuse, compaction and free space accounting | [sp.md](sp.md) | First pass complete, follow-ups recorded |
| 6 | `locking` | Lock compatibility, conversions, timeouts and deadlock detection | [locking.md](locking.md) | First pass complete, follow-ups recorded |
| 7 | `bm` | Buffer pinning, eviction, dirty pages and write-ahead ordering | [bm.md](bm.md) | First pass complete, follow-ups recorded |
| 8 | `tx` | Transaction and module registries, logging, rollback, checkpoints and recovery | [tx.md](tx.md) | [TX-006](tx.md#tx-006-incomplete-local-prepare) fixed. Local prepare without a decision rolls back. |
| 9 | `fsm` | Free space maps, allocation, deallocation and recovery | [fsm.md](fsm.md) | First pass complete, follow-ups recorded |
| 10 | `loc` | Shared location API and factory contracts | [loc.md](loc.md) | First pass complete, index follow-up recorded |
| 11 | `im` | Index API and B-tree implementation. Search, splits, merges, scans and recovery | [im.md](im.md) | Four passes complete, follow-ups recorded |
| 12 | `tuple` | Tuple storage, updates, deletion, scans and recovery | [tuple.md](tuple.md) | Three passes complete, follow-ups recorded |
| 13 | `wal` | Verify the current WAL against the contract and benchmark any proposed replacement | [Remaining work](WAL-REQUIREMENTS.md#remaining-work) and [review](wal.md) | [WAL-004](wal.md#wal-004-reused-slot-recovery) first-record validation improved. Later damage remains ambiguous. Next are [control copies and mirrored groups](WAL-REQUIREMENTS.md#recovery-limits-and-storage-decisions). |

[Server shutdown](main.md) was checked as part of WAL-012.

### Dependency notes

- `ObjectRegistry` belongs to `simpledbm-common`. Storage and latches are
  independent starting points within RSS. Storage also supports both log and
  page I/O.
- Review the WAL contract before `pm` because the page API uses `wal.Lsn`.
  During each subsequent review, add any new WAL requirements and recovery
  scenarios to [wal.md](wal.md) and link the package finding. Address blocking
  defects as they arise. Revisit the design after reviewing all consumers.
- The `bm` and `tx` APIs reference each other. Review buffer behaviour first,
  then revisit their shared assumptions during transaction recovery tests.
- Review the shared `loc` API before its index and tuple consumers. The
  B-tree implementation is in `impl.im.btree`.

## Procedure for each package

1. Read the API contracts, callers, [project documentation](../) and relevant
   [references](../references/). Record the invariants the code must preserve.
2. Run the existing package tests to establish a baseline. Record any existing
   failures or limits on what can be tested.
3. Trace normal operations, boundary cases and failure paths. Where applicable,
   examine concurrent operations, resource ownership and crash recovery.
4. Record suspected issues separately from confirmed defects. For each defect,
   describe the impact, affected code, expected behaviour, observed behaviour
   and evidence.
5. Add a regression test that fails before the fix wherever practical. Prefer
   controlled thread interleavings for concurrency tests. Document any case
   that cannot be reproduced reliably.
6. Make the smallest change that restores the intended behaviour. Record the
   change and any compatibility implications.
7. Update affected project documentation under `docs/` and Javadoc alongside
   each change. Check behaviour, configuration, examples and compatibility
   notes against the implementation. Link the updates from the package review
   under the issue ID. If the existing documentation is already accurate,
   record what was checked.
8. Rerun the regression test, package tests and relevant dependent tests.
   Record commands, results and remaining gaps. Update the table above.

## Package review records

Use the sections in [st.md](st.md) as a starting point. Assign each finding a
stable identifier such as `ST-001` and use it to connect the evidence, fix and
test results. Keep unresolved questions visible and explain why any finding
was deferred or ruled out. Link related findings across packages.
