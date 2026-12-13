# Tuple manager review (`tuple`)

[RSS review plan](REVIEW-PLAN.md) | Three passes, 13 December 2026

## Scope

- [Tuple API](../../projects/simpledbm-rss/src/main/java/org/simpledbm/rss/api/tuple/)
- [TupleManagerImpl](../../projects/simpledbm-rss/src/main/java/org/simpledbm/rss/impl/tuple/TupleManagerImpl.java)
- [TestTupleManager](../../projects/simpledbm-rss/src/test/java/org/simpledbm/rss/impl/tuple/TestTupleManager.java)
- [Location representation](loc.md) and [free space management](fsm.md)

The original seven manager tests run in sequence against one database.
They cover growth, undo, deletion and reuse. Two previously depended on
sleeps and could finish without checking that the reader actually waited.
The 12 additional manager tests and nine restart tests each create
an independent database.

## Findings and changes

### TUP-001 High. Updates accepted deleted and continuation slots

A growing update of a deleted row succeeded and could overwrite its
deletion flag. A continuation has no independent row lock. Treating it
as a starting location bypasses the lock on the owning tuple. Read,
delete and update now check the same starting slot conditions under
the page latch. An invalid slot fails before any segment is rewritten.

`testUpdateDeletedTuple` reproduced the accepted update before the fix.
`testSegmentedUpdateRollback` obtains a real continuation from the first
segment, rejects updates there and at invalid slot numbers, then checks
the original bytes. It shrinks and grows the row, aborts and verifies
the full original payload and location through a fresh scan.

The [developer guide](../developerguide.rst) and `TupleContainer` describe
the contract. Shorter updates retain existing segments. The caller must
know the logical length because reads can include padding.

### TUP-002 High. A waiting scan returned a committed deletion

A writer marks a row deleted before commit. A scanner arriving then
records a page LSN that already includes the delete. Commit releases
the row lock without modifying the page. The old LSN comparison skipped
validation and the scanner returned the deleted location.

After a wait the scanner now always checks the slot under the page
latch. It releases the acquired row lock on a rejected candidate after
unfixing the page. `testScanWaitsForDelete` reproduced the wrong location
and checks both commit and abort. It and the two original concurrent
insert tests use the lock manager's wait notification to release the
writer. The timeouts bound failures and the reader checks the writer's
result. See [locking](locking.md) and the [developer guide](../developerguide.rst).

### TUP-003 High. Scan locks did not cover the current row correctly

At read committed, `fetchNext()` released the row before the caller
read the segment chain. At cursor stability the release lagged by one
row. Update scans at repeatable read and serializable also downgraded
one row late. The last row could keep its lock at EOF. Closing before
the first fetch dereferenced an unopened space scan.

Advancing, reaching EOF or closing now leaves the current row once.
The scan holds a shared or update lock while positioned. Read committed
and cursor stability release the scan lock on departure. Repeatable
read and serializable retain shared locks and downgrade unused update
locks. Exclusive locks survive scan movement. Row locks do not prevent
phantoms. A read-committed reader may now delay a writer while positioned.

`testScanLocks` reproduced the missing update lock and checks all four
isolation modes, repeated EOF, early close and close before fetching.
`testSegmentedUpdateRollback` checks the exclusive lock after EOF.
Updated `TupleScan`, the [user manual](../usermanual.rst) examples and
the [developer guide](../developerguide.rst).

### TUP-004 Medium. Failed reclamation could leak a fixed page

The candidate search used the page number to decide whether to unfix.
An exception during reclamation left a valid number and skipped cleanup.
Ownership now transfers only when returning the selected page. The
search unfixes it on rejection or exception.

`testUncommittedDeleteForcesExtension` fills the initial 18 data pages.
A pending delete advertises the only candidate, but its row lock
prevents reclamation. A second transaction extends the container.
Aborting both transactions leaves all 18 rows readable. This exercises
the [FSM retry](fsm.md) and normal rejection path. The recovery pass added
`testFailedReclamationReleasesPage` to exercise the exceptional exit.
The test failed against the implementation before the first pass
(`f02a21f5`) and passed with the first-pass fix (`37166915`).

### TUP-005 High. Logical undo changed data before logging compensation

Both insert and delete undo applied the compensation record to the
buffer before attempting to append it. Failure at that append left the
page at its old LSN with a slot removed or its delete flag cleared.
The failure was observable in memory before restart. A later write
of that buffer could persist the unlogged change.

Calculate the projected space using the stored slot data length. The
slot directory entry remains allocated. While holding the data page
exclusively, log any required redo-only map update, append the
compensation record, apply it and mark the data page dirty with that
LSN. The two interrupted undo tests check the unchanged slot and page
LSN, the changed map entry and the result of restarting with the map
already on disk. This preserves the order described in the
[developer guide](../developerguide.rst) and [FSM review](fsm.md).

### TUP-006 Medium. Undoing growth could hide reclaimable space

A logical delete and a link from an old tail to a new segment use the
same undoable record. Undo treated both as deletions. In
`testGrowthBesideCommittedDelete` a committed deletion made room for a
second 2000-byte value. Restart undid growth of the first row and
changed the map entry from 2 to 3. The allocator then overlooked the
page. Only a record that sets the deletion flag needs this map
adjustment. The test checks that the allocator reuses the deleted
slot at its original location. See the [developer guide](../developerguide.rst).

### TUP-007 High. Overlapping scans changed each other's row locks

The lock manager grants one combined mode per transaction and row.
Closing one serializable update scan downgraded the row to shared even
when a second scan or the caller still required update protection.
Both tuple and B-tree tests reproduced this. At read committed the
opposite occurred. Closing an updater left the remaining reader with
an update lock, blocking other updaters unnecessarily.

[ScanLock](../../projects/simpledbm-rss/src/main/java/org/simpledbm/rss/impl/tx/ScanLock.java)
now applies one rule to both scan types. Short-lived scans release
their own request. A retained grant returns to shared mode only after
the last update request finishes. An exclusive write grant stays
exclusive. [TX-005](tx.md#tx-005-overlapping-update-requests) describes
the extra count. The [index review](im.md#cursor-lifetime) covers end
markers. See the [developer guide](../developerguide.rst) and the
`TupleScan` and `IndexScan` contracts.

- `testOverlappingUpdateScans` checks three tuple scans across four
  isolation modes, different close orders, repeated close and EOF.
  The same named B-tree test checks two index scans.
- `testPriorUpdateLock` checks a caller's commit-duration update lock.
  `testUpdateOverSharedScan` checks conversion back to shared.
- `testTupleAndIndexUpdateScans` uses an index containing a real tuple
  location. The tuple scan keeps its update lock when the index scan closes.

### TUP-008 Medium. Retrying an insert retained an unrelated exclusive lock

A waiting inserter acquired a commit-duration lock before checking
whether its tentative slot was still usable. If another writer filled
the page, retrying elsewhere left that writer's row locked exclusively.

The inserter now drops the page latch and waits with instant duration.
It fixes the page again, verifies the required space and chooses a slot
again. Only a successful conditional request under the latch reserves
a location for the transaction. A wakeup does not reserve the slot.
This avoids rolling back a savepoint under the page latch.

`testInsertWaitOnFullPage` reproduced the leaked lock.
`testInsertWaitOnOccupiedSlot` checks reuse of the same page with a
different slot. Both use the lock manager's queue notification to
coordinate the intervening insert and check the locks on both locations.
See Tuple Inserts in the [developer guide](../developerguide.rst).

### TUP-009 High. A disappearing candidate could prevent allocation forever

The free-space search used a second visit to its first candidate to
detect a full pass. In `testFirstSpaceCandidateDisappears` a rollback
withdraws page 2 from the map while the inserter checks page 3. Pages
3 and 4 still have uncommitted deletes. The old code kept alternating
between those two pages. A bounded visit count makes this a test
failure without a timeout.

The search now tracks rejected page numbers until extension or return.
A repeat triggers extension after releasing the map latch. The set is
allocated only on rejection and takes space proportional to distinct
rejected candidates. This avoids assuming a search order that
`FreeSpaceCursor` does not guarantee. See the [FSM review](fsm.md)
and Tuple Inserts in the [developer guide](../developerguide.rst).

## Restart coverage

[TestTupleRecovery](../../projects/simpledbm-rss/src/test/java/org/simpledbm/rss/impl/tuple/TestTupleRecovery.java)
uses real transactions, WAL and storage in a fresh temporary directory
per test. A test transaction wrapper can stop just before a selected
log append. The fixture writes a baseline and checkpoint, disables
background page writes, and flushes WAL before storing selected pages.
It discards the remaining buffers without a shutdown checkpoint and
reopens the database with a fresh platform. Scans compare serialized
payloads and locations. Physical slot checks catch orphan continuations
that a scan would skip.

| Test | Recovery or failure condition checked |
| --- | --- |
| `testInsertBeforeFirstLink` | A continuation reaches disk before its link. Undo removes both segments. |
| `testGrowthBeforeLastLink` | Growth stops after replacing the original link. Undo restores the old row and removes the new segments. A second restart replays compensation. |
| `testPartialDelete` | Two segments of three are marked deleted. Only the second has reached disk. Undo restores the chain. |
| `testCommittedGrowth` | Only an interior page has been written. Redo reconstructs the four-segment value. |
| `testReclaimAndReuse` | An uncommitted replacement disappears while the committed deletion remains effective. |
| `testFailedReclamationReleasesPage` | A failed slot removal leaves no outstanding exclusive fix. A subsequent committed replacement survives restart. |
| `testInterruptedInsertUndo` | A failed compensation append leaves the inserted slot intact until restart removes it. |
| `testInterruptedDeleteUndo` | A failed compensation append leaves the delete flag set until restart restores the row. |
| `testGrowthBesideCommittedDelete` | Undo leaves the neighbouring slot available for reuse. |

The two interrupted undo cases and the neighbouring delete case failed
against `37166915`. These tests assume durable complete log records.
Torn writes, loss of unflushed log records and failures in the physical
flush path remain in the [WAL review](wal.md).

## Compatibility and portability

Public signatures, tuple identifiers, page layouts and WAL records are
unchanged. For C or Laser-D, the scan owns its current position and the
transaction owns write locks. Keep the row lock across all segment reads.
Copy the next link before releasing each page. Never block for a row
lock while holding the data page latch. A candidate page must have a
single owner on every return and error path. For undo, capture the slot
length under the latch and keep the compensation record independent of
the page contents until the log append succeeds.

## Verification

Run from the repository root with JDK 25 in an isolated checkout so
that test databases stay outside the working tree.

```text
mvn -B -o -f build/pom.xml -pl :simpledbm-rss -am "-Dtest=TestTuple*,TestIndexItems" "-Dsurefire.failIfNoSpecifiedTests=false" test
mvn -B -o -f build/pom.xml -pl :simpledbm-rss -am test
```

The first focused run passed all 12 manager tests. Three additional JUnit
runs with assertions enabled passed in separate empty directories.
The first full Maven run passed 9 common and 232 RSS tests. Windows denied
symbolic link creation, so the storage test skipped that check internally.

All nine recovery tests passed three consecutive JUnit runs with
assertions enabled. The second full Maven run passed 9 common and
241 RSS tests, including all nine restart tests. The same Windows
symbolic link limitation applied.

The third pass ran all 19 manager tests and 13 index item tests three
times with assertions enabled and two active processors. All 32 passed
on each run. The full Maven build passed 9 common and 249 RSS tests.
The concurrent B-tree delete test retried four deadlock victims and
passed. The same Windows symbolic link limitation applied.

## Remaining limits

- A page can change again while an inserter waits. The retry tests
  exercise controlled contention and make no starvation guarantee.
- Tuple scans do not save their positions across savepoint rollback.
  Close and reopen affected scans after rollback. Overlapping requests
  are tracked by the RSS transaction implementation. See [tx](tx.md)
  for the boundary with explicit lock operations.
- Physical log durability and failures during log switching remain
  part of the [WAL review](wal.md).
