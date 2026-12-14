# Free space manager review (`fsm`)

[RSS review plan](REVIEW-PLAN.md) | First pass, 13 December 2026

## What comes from the paper

[Mohan, RJ9732](../references/RJ9732-mohan-spacemanagement.pdf),
section 4, printed pages 5–6, explains why an undo operation may update
the free space inventory even if the original operation did not. Other
transactions can change the same data page between the operation and
its undo. Restoring an old estimate can then misrepresent the page.

Hold the data page latch across the inventory update. In forward
processing log the data change first. During undo log the recomputed
inventory entry before the data page compensation record. Otherwise
recovery could skip the inventory change when following the compensation
record's undo pointer. Section 5 also explains why a page reported as
empty may still contain space reserved for rollback.

## SimpleDBM decisions

The [implementation](../../projects/simpledbm-rss/src/main/java/org/simpledbm/rss/impl/fsm/FreeSpaceManagerImpl.java)
provides two distinct operations. Tuple code uses redo-only estimates.
The B-tree reserves a whole page with an undoable update during a split.
Restoring a previous value requires that the caller protect that
reservation against competing changes. `testMapRollback` verifies that
abort reverses the undoable update and retains redo-only changes to the
same entry and its neighbour. Caller-specific logging order still needs
testing during the index and tuple reviews.

Page 0 holds the container header. Page 1 describes the first range,
including both metadata pages. Each subsequent map occupies the first
page of its own range. Within a byte, earlier entries occupy the low
bits. One-bit and two-bit maps hold 65,328 and 32,664 entries respectively
at the default page size. The tests reduce this to ten entries to force
map boundaries without allocating thousands of pages.

## Allocation, cursors and rollback

| Finding | Evidence and correction |
|---|---|
| FSM-001 High | Extension formatted a new map as data first. With 24 frames the data page remained cached and the map cast failed. With three frames it had been evicted. Reserve the map position and format it once. See `testMapCreationWithResidentExtent` and `testWrappedSearch`. |
| FSM-002 High | The serialized undo image recorded 10 old extents when the actual count was 2 and the last map was page 10. Save the header's extent count. `testExtensionUndoImage` reads the header update through the nested top action's final log record. It checks the before image, not a simulated crash inside the action. |
| FSM-003 Medium | A wrapped cursor returned -1 when page 11 was the only match on the second map. Stop at the original page position on the second pass. After growth the cursor also returned page 2 instead of 8. Refresh the header at the old limit and search the old map's remaining entries before following a new link. See `testWrappedSearch` and `testCursorAfterExtension`. |
| FSM-004 High | Value 4 was accepted for a two-bit entry and could overwrite the next entry. Shared updates reached the buffer manager's dirty check after logging and changing the page. Check latch, map coverage and value before logging. Reject a second fix or pool return while pinned. Release the pin on a wrong page type. See `testRejectedMapWrites`, `testSharedMapOwnership` and `testOneBitSpaceMapPage`. |

The tuple retry path now releases a repeated candidate's shared map
latch before requesting extension. Extension takes the header first
and may need that same map exclusively. The public scan remains
conservative and visits even zero-valued entries. The caller checks
the actual page. The [developer guide](../developerguide.rst) and
[FSM API](../../projects/simpledbm-rss/src/main/java/org/simpledbm/rss/api/fsm/)
describe cursor ownership, allocation and scan behaviour.

## Container recovery

**FSM-005 High.** In `testRestartAfterPhysicalDrop` a callback deletes
the actual file and then fails before logging completion. The checkpoint
still listed the missing file. Restart failed while reopening it.
At transaction end, analysis now removes the committed drop's pages
and open information before reopening files. Redo can finish the
pending deletion. The test then recreates the same ID and name.

**FSM-006 High.** Creation is logged against page (0, 0). Removing a
dropped container from the dirty page table leaves that bootstrap page
eligible for redo. `testRestartAfterLoggedDrop` recovered a file that
had already been deleted. `testRestartWithCheckpointedCreate` tried
to replace a file reopened from the checkpoint. The
[transaction manager](../../projects/simpledbm-rss/src/main/java/org/simpledbm/rss/impl/tx/TransactionManagerImpl.java)
now checks the latest deletion LSN for the ID and skips earlier creates.
It also skips pre-checkpoint creation of an already open container.
`testRestartWithReusedId` checks that a newer creation with the same ID
and a different filename survives. See [TX-002 and TX-003](tx.md).

## Immediate page formatting

[WAL-008](wal.md#wal-008-force-the-log-before-format-writes) preserves
immediate writes during creation and extension so that allocation and
write failures reach the caller while it can still abort. Header, map
and data page formats bypass normal buffer writeback. Each now flushes
the WAL through the format LSN before stamping and storing the page.
Recovery uses the same handlers and the same ordering.

The caller owns the exclusive fix through the force and store, releases
it on either failure and retains the existing dirty-page protocol on
success. A native port must preserve this lifetime and propagate both
errors. Physical writes already issued can survive an abort. During
extension the header publishes the new logical extent only after all
new pages have been formatted.

The test fixture checks the durable LSN at each direct store and can
fail the flush or store at the manager boundary. The underlying WAL
and page manager use real files.

- `testFormatFlushFailureDuringCreate` fails the first format flush and
  verifies that the container remains empty.
- `testFormatWriteFailureDuringCreate` fails page 3 after three successful
  writes. Both creation tests abort and verify removal of the file and
  registration.
- `testFormatWriteFailureDuringExtension` fails the new map after the
  data pages. Abort leaves the previous extent count, map count and last
  map intact. A new transaction retries the extension and reads the
  replacement map directly from disk before commit.
- `testRestartWithMissingExtension` truncates a closed test file to its
  original extent after commit and checkpoint. Restart restores the
  physical extent. A second restart checks the header, map linkage,
  reservation and data page types after buffer writeback.

## Verification

All ten original tests passed before changes. The expanded
[suite](../../projects/simpledbm-rss/src/test/java/org/simpledbm/rss/impl/fsm/TestFreeSpaceManager.java)
has 25 tests. Restart tests discard the cache without a shutdown
checkpoint and use a real file-backed WAL with normal log shutdown. They simulate
loss of memory, with no torn writes or physical power loss.

The isolated JDK 25 build after WAL-008 passed 288 RSS and nine common tests.
Windows denied symbolic link creation, so the storage suite skipped
that check internally.

```powershell
mvn -B -o -f build/pom.xml -pl :simpledbm-rss -am test
```

## Remaining checks and portability

- Test interruption inside the nested top action and recovery of existing logs produced
  by the earlier double-format path. The fixes preserve record layouts
  and cannot repair incorrect before images in existing WAL records.
- The [tuple review](tuple.md) covers a repeated candidate with an
  uncommitted delete in `testUncommittedDeleteForcesExtension`.
  [TUP-009](tuple.md) also covers rollback removing the first of three
  candidates. Tuple allocation now detects any repeated rejection.
  The [index restart tests](im.md#restart-coverage) cover
  interrupted reservations, releases and subsequent reuse. Merge and
  root contraction now include map release in the structural operation.
- The container lock must exclude concurrent use during drop. ID reuse
  here is sequential. Still test an outstanding buffer load against
  invalidation as described in [the buffer review](bm.md).
- For C or Laser-D, one fixed cursor owns one pin and latch. A pooled
  cursor must have neither. Discard cached positions before ID reuse.
  Keep the deletion LSN table for the lifetime of recovery. Preserve
  bit order and use unsigned byte operations and checked arithmetic for
  page counts and offsets. No public signatures or file formats changed.
