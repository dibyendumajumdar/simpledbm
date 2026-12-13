# Tuple manager review (`tuple`)

[RSS review plan](REVIEW-PLAN.md) | First pass, 13 December 2026

## Scope

- [Tuple API](../../projects/simpledbm-rss/src/main/java/org/simpledbm/rss/api/tuple/)
- [TupleManagerImpl](../../projects/simpledbm-rss/src/main/java/org/simpledbm/rss/impl/tuple/TupleManagerImpl.java)
- [TestTupleManager](../../projects/simpledbm-rss/src/test/java/org/simpledbm/rss/impl/tuple/TestTupleManager.java)
- [Location representation](loc.md) and [free space management](fsm.md)

The original seven manager tests run in sequence against one database.
They cover growth, undo, deletion and reuse. Two depend on sleeps and
could finish without checking that the reader actually waited. The five
new tests each create an independent database.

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
the [FSM retry](fsm.md) and normal rejection path. The exceptional exit
was reviewed by inspection and still needs fault injection.

## Compatibility and portability

Public signatures, tuple identifiers, page layouts and WAL records are
unchanged. For C or Laser-D, the scan owns its current position and the
transaction owns write locks. Keep the row lock across all segment reads.
Copy the next link before releasing each page. Never block for a row
lock while holding the data page latch. A candidate page must have a
single owner on every return and error path.

## Verification

Run from the repository root with JDK 25 in an isolated checkout so
that test databases stay outside the working tree.

```text
mvn -B -o -f build/pom.xml -pl :simpledbm-rss -am "-Dtest=TestTuple*" "-Dsurefire.failIfNoSpecifiedTests=false" test
mvn -B -o -f build/pom.xml -pl :simpledbm-rss -am test
```

The focused run passed all 12 manager tests. Three additional JUnit
runs with assertions enabled passed in separate empty directories.
The full Maven run passed 9 common and 232 RSS tests. Windows denied
symbolic link creation, so the storage test skipped that check internally.

## Next pass

- Exercise restart between inserting a continuation and linking it,
  including growth of a committed row, partial delete, rollback and
  reclamation. Check both payload and map state after recovery. The
  current rollback tests run in a live process.
- Test overlapping scans and locks already held by the same transaction.
  Check how update lock conversions interact with other scan owners.
- Inject reclamation failures and force insert retries after a lock wait.
  Check pins, retained locks and progress with several stale candidates.
