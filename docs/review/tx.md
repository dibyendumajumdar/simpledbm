# Transaction manager review (`tx`)

[RSS review plan](REVIEW-PLAN.md) | First pass, 12 December 2026

## Recovery contract

Mohan et al., [ARIES](../references/Aries.pdf), printed pages 122–127,
describe a fuzzy checkpoint followed by restart analysis, redo and undo.
Analysis reconstructs possible dirty pages and transaction state. Redo
repeats history, including changes of transactions that will be undone.
Undo follows outstanding undo chains and logs compensation so another
restart can recover the result.

In [TransactionManagerImpl](../../projects/simpledbm-rss/src/main/java/org/simpledbm/rss/impl/tx/TransactionManagerImpl.java)
the checkpoint latch excludes log insertion during the checkpoint.
It does not cover the caller's subsequent update. SimpleDBM also logs
container operations and embeds deferred actions in prepare records.
The module registry resolves the module ID for replay. Each module must
register its record factories and handlers before restart.

## TX-001 Checkpoint before setDirty

**High, fixed.** The page file contained an uncommitted change to byte 1.
A different transaction logged a change to byte 0, then a checkpoint
ran before it applied the change and called `setDirty`. The transaction
committed and the cache was discarded. Restart returned 0 for byte 0
instead of 17. The record preceded the checkpoint and the page was
missing from the dirty page table.

The [buffer manager](../../projects/simpledbm-rss/src/main/java/org/simpledbm/rss/impl/bm/BufferManagerImpl.java)
now includes valid pinned pages with a sampled recovery LSN in checkpoint
snapshots. This uses the log position sampled on update or exclusive fix.
A clean page can increase checkpoint size and redo work but remains clean
for eviction and writeback. Fix every affected page before logging.
See the [developer guide](../developerguide.rst), `Transaction.logInsert`
and `BufferManager.getDirtyPages`.

`testRestartBeforeSetDirty` and `testRestartPinnedPage` place the checkpoint
on either side of `setDirty`, before unfix. Both require bytes (17, 0) on
two consecutive restarts without intervening page writeback. The second
case already passed with [BM-004](bm.md).

## TX-002 Non-page redo

**High, fixed.** In `testRestartOpenBeforePageUpdate` the second container
was missing after restart. The first dirty page LSN was later than its
open record. With no dirty pages, redo could skip even a durable transaction
end with outstanding actions. Analysis now takes the earlier start needed
by page and non-page work. Page LSN checks still apply. Both recovery
scans close their readers on success and failure. See the
[developer guide](../developerguide.rst) and `ContainerOpenOperation`.

## TX-003 Multiple drops and action completion

**High, fixed.** `testRestartPostCommitActions` interrupts the third
action after two logged completions. The second deletion encountered a
null slot left by the first. Retesting the original transaction manager
with just the null check yielded no actions instead of action 3 (TX-002).
Analysis now skips cleared slots and removes completed actions by
transaction and action ID. Redo visits the end record and runs only
pending actions. A completion record is never dispatched as a fresh
operation. The next restart runs none. This follows the existing
[`PostCommitAction` contract](../../projects/simpledbm-rss/src/main/java/org/simpledbm/rss/api/tx/PostCommitAction.java).
Also removed an early exit that discarded only the first action on
abort. That branch was checked by inspection.

## TX-004 Lock counts

**Medium, fixed.** Releasing and reacquiring one manual lock produced
a count of two. The diagnostic `countLocks` now queries current grants
instead of counting savepoint history entries. This scans the lock table
and allocates a snapshot only when requested. Acquisition and release
are unchanged. `testTrxLocking` checks the count and rollback, and now
waits for an incompatible UPDATE request before downgrading. A bounded
future propagates worker failures. No sleeps determine ordering.

## TX-005 Overlapping update requests

The [tuple concurrency review](tuple.md) reproduced a premature
downgrade in both tuple and index scans. A lock's total reference
count cannot distinguish two updaters from one updater and one reader.
`TransactionImpl` now counts extra UPDATE grants on the same row.
The first such overlap allocates a transaction-local map. Failed and
instant requests add no references. A scan consumes its update request
when it leaves a row. A full release, forced release or downgrade out
of UPDATE clears the entry. The common case of one updater needs no
additional allocation.

The count has the lifetime of the grant and is never serialized.
For a native port, retain the row identity while referenced and clear
the counts on transaction cleanup. Public lock operations keep their
existing semantics. An explicit downgrade still changes the whole
grant. The general release API has no requested-mode argument, so
callers should leave scan-owned references to their scans. Alternative
transaction implementations lack this internal count and retain the
single-updater assumption.

## Verification

The original five tests passed. All nine [transaction tests](../../projects/simpledbm-rss/src/test/java/org/simpledbm/rss/impl/tx/TestTransactionManager2.java)
passed five consecutive JUnit runs with `-ea -XX:ActiveProcessorCount=2`
on JDK 25. The restart fixture uses a real file-backed WAL and fresh
managers. It disables scheduled checkpoints and omits the background
page writer. WAL shutdown flushes the log. These tests simulate loss of
the buffer pool and do not exercise torn writes or power loss.

The isolated Maven run passed 182 RSS and nine common tests. Windows
denied symbolic link creation, so the storage test skipped that check
internally.

```powershell
mvn -B -o -f build/pom.xml -pl :simpledbm-rss -am test
```

## Checkpoint record ordering

Restart reads the record immediately following checkpoint begin as
checkpoint end. Container-open logging previously bypassed the transaction
manager latch and could split that pair. Non-transaction logging now holds
the shared latch through insertion. Post-commit actions already run under
the shared latch or during single-threaded restart, so they use the internal
insert directly. This avoids requiring a recursive latch in a native port.

`testContainerOpenExcludesCheckpoint` pauses the open record during
serialization and verifies that another thread cannot acquire the
exclusive checkpoint latch. [WAL-006](wal.md#wal-006-publish-only-complete-checkpoints) covers publication after insertion.

## TX-006 Incomplete local prepare

**High, fixed.** A crash after forcing prepare but before inserting end
left the transaction in the prepared state. Restart excluded it from undo
and never performed the deferred actions. The regression test recovered
17 in a byte whose original value was zero.

SimpleDBM supports local transactions. The post-commit action contract
and the commit path identify the end following prepare as the commit
point. Both existing forces remain in place.

| Durable history at restart | Recovery |
| --- | --- |
| Prepare without a decision | Append abort, discard pending actions and undo outstanding changes. |
| Prepare then abort | Resume rollback using the undo chain. An end after abort completes rollback. |
| Prepare then commit end | Retain the updates and complete outstanding actions. |

Analysis waits until it has scanned the durable prefix before resolving
outstanding prepares. It links the abort to the last transaction record
and preserves the next undo LSN. A subsequent compensation or end force
covers the abort. This ordering also matters for an action-only transaction.
Writing end alone could turn a rollback into a commit on a second restart.
Distributed prepare would require a separate decision protocol.

Five tests in `TestTransactionManager2` exercise these boundaries.

- Interrupt the real prepare force immediately after it returns. Recover
  an update already on disk and another present only in the WAL.
- Interrupt recovery after forcing the first compensation record, before
  changing the page. Check both compensation records, their predecessor
  links and the undo-next chain after two further restarts.
- Interrupt an action-only rollback after its end force. Check that the
  scheduled container removal never runs.
- Put prepare and commit end in adjacent files. Interrupt after forcing
  end. Check that the update survives and the pending action runs once
  across two restarts. A crash between an effect and its completion record
  still requires an idempotent action.
- Interleave a long transaction and a committed dirty update on the same
  page. Run the archive cleaner after a checkpoint with a one-slot WAL.
  Verify that obsolete history disappears, the undo predecessor survives,
  and recovery preserves the committed byte.

These are controlled interruptions with a real file-backed WAL and
discarded page caches. They do not simulate torn writes or power loss.
For a native port, preserve the ordering of abort before compensation
and end. Release abandoned actions only for the affected transaction.

## Redo bounds in the port

[ARIES](../references/Aries.pdf), figure 11 on page 125, advances the
per-page redo bound to `Page.LSN + 1`. The Java implementation keeps a
separate real recovery LSN because the incremented offset can be inside
a record. The [replacement WAL contract](WAL-INTERFACE.md#lsns-and-aries-redo)
preserves the optimisation with an exclusive comparison against the
actual page LSN. Keep the initial recovery bound inclusive.

Two tests in `TestTransactionManager2` check these rules with a real WAL.

- `testRedoIncludesInitialRecoveryLsn` discards a page with one committed
  update. Redo must apply the record exactly at the initial bound.
- `testRedoSkipsThroughStoredPageLsn` puts the first three updates on disk
  and leaves the fourth in a later log file. Recovery should fix the page
  twice, once to discover its LSN and once for the fourth update. Counting
  buffer fixes includes cache hits, so the test detects redundant page
  access even when the final data is correct. It checks the checkpoint's
  retention LSN against the stored page LSN, reads that record and restarts
  again without writing the recovered page.

In isolated runs, dropping the increment raised the fix count from two
to three. Changing the initial comparison to strict skipped the only
update. Saving the incremented offset as the real recovery position
failed the checkpoint assertion. The tests depend on these outcomes
and allow a port to implement the bound with a comparison.

## Follow-ups and portability

- [WAL-005](wal.md#wal-005-honour-explicit-flush-requests) keeps both
  commit forces active. Any proposal to combine them needs its own
  failure tests and measurements.
- [FSM-005 and FSM-006](fsm.md#container-recovery) cover interrupted
  physical deletion, completed drops, ID reuse and bootstrap page redo.
- The [index restart tests](im.md#restart-coverage) now take a checkpoint
  between the two split dirty marks and restart with either sibling on disk.
- Keep public signatures and persistent formats unchanged. For C or
  Laser-D, retain action data independently of the reader's record buffer
  until completion or cancellation. Keep lock keys alive while referenced
  by savepoint history. Release each scan on all exits. Checkpoint entries
  copy page IDs and LSNs and must outlive buffer reuse.
