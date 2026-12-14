# Buffer manager review (`bm`)

[RSS review plan](REVIEW-PLAN.md) | First pass, 12 December 2026

## Ownership and ordering

The [buffer API](../../projects/simpledbm-rss/src/main/java/org/simpledbm/rss/api/bm/)
returns one access block per successful fix. The caller owns the page latch
and pin until `unfix()`. The [implementation](../../projects/simpledbm-rss/src/main/java/org/simpledbm/rss/impl/bm/BufferManagerImpl.java)
uses a hash entry to reserve a page during load. The loader owns the initial
pin. Cache hits add a pin before waiting for the page latch. Eviction takes
the LRU latch, bucket latch and control block lock in that order when
unlinking a frame. Page I/O runs outside those locks.

## Findings and changes

| ID | Severity | Evidence and fix | Tests |
| --- | --- | --- | --- |
| BM-001 | High | A WAL or page store exception left the write flag set. A second pass skipped the page. Both eviction and cleaning now release the reservation and signal waiters on failure. Keep valid pages dirty with the same recovery LSN. | `testFailedFlushRetainsDirtyPage`, `testFailedStoreCanRetry`, `testFailedEvictionCanRetry` |
| BM-002 | High | Failed eviction left a pending lookup. Failed page construction or initial WAL lookup could also consume the only frame. Remove the placeholder, invalidate it, return any allocated frame and notify waiters on all failed loads. | `testFailedCreationReturnsFrame`, `testFailedRecoveryLsnOnNewPage`, `testFailedEvictionCanRetry`, `testFailedReadCanRetry` |
| BM-003 | High | A failed WAL lookup on a cache hit or a failed page latch left a pin behind. The next miss exhausted the one-frame pool. Capture the log position before incrementing and release the pin if latching fails. | `testFailedRecoveryLsnReleasesPin`, `testFailedPageLatchReleasesPin` |
| BM-004 | High | A checkpoint saw zero dirty pages after `setDirty` and before `unfix`. Publish dirty state under the control block lock at modification time. Use the update LSN if the earlier sample was empty. The writer still skips pinned pages. | `testPinnedDirtyPageVisibleToCheckpoint` |
| BM-005 | Medium | A shared reader pinned a victim during successful writeback. It remained dirty even though the count had been decremented. Clear dirty state exactly once on completion or invalidation. Skip busy and pinned victims even when invalid. Wait for writes on the existing condition outside the LRU latch. | `testReaderPinsVictimDuringEviction`, `testInvalidationDiscardsDirtyPage` |
| BM-006 | High | Shutdown returned while a scheduled store was blocked. Cancelling a future does not drain an active invocation. Use the writer task monitor to order its completion before the final pass. | `testShutdownDrainsScheduledWrite` |
| BM-007 | Medium | After a clean fix was released, a later update reported LSN (1,10) even though the log had advanced to (1,15). Drop the sample when the last pin leaves a clean page. Protect restart LSN updates from the scheduled writer. | `testCleanFixDoesNotRetainOldRecoveryLsn` |

Updated the [developer guide](../developerguide.rst#writeback-eviction-and-shutdown),
API Javadoc and [WAL review](wal.md). Public method signatures and persistent
formats are unchanged. Frame exhaustion and scheduled writer failures still
stop the manager. Explicit cleaning or eviction errors propagate to the caller.

## Verification

All seven original tests passed. Twelve of the thirteen new
[I/O tests](../../projects/simpledbm-rss/src/test/java/org/simpledbm/rss/impl/bm/TestBufferIO.java)
failed against the original implementation. Retrying a failed read already
worked for a single caller. The tests inject failures at the WAL and page
manager interfaces and check call ordering, frame reuse and dirty state.
They do not simulate loss of power.

[TestBufferManager](../../projects/simpledbm-rss/src/test/java/org/simpledbm/rss/impl/bm/TestBufferManager.java)
now uses latches, conditional acquisition and futures in place of sleeps.
The exclusive access test checks all three updates. The update/shared
tests verify both acquisition orders. A stale test for incompatible
shared and update modes was disabled and has been removed.
All 20 buffer tests passed ten consecutive runs with assertions enabled
and `-XX:ActiveProcessorCount=2`.

The JDK 25 Maven build passed 178 RSS tests and nine common tests in
an isolated build directory. The storage suite skipped its symbolic-link
check internally because Windows denied link creation. Reproduce with

```powershell
mvn -B -o -f build/pom.xml -pl :simpledbm-rss -am test
```

## Follow-ups and portability

- [TX-001](tx.md#tx-001-checkpoint-before-setdirty) reproduced and fixed
  a missed update between log insertion and `setDirty`. Checkpoints now
  include pinned pages with a sampled LSN. Restart tests cover both sides
  of `setDirty`. The [index restart tests](im.md#restart-coverage) cover
  partial split and merge writes. [WAL-006](wal.md#wal-006-publish-only-complete-checkpoints) covers checkpoint publication.
  [WAL-005](wal.md#wal-005-honour-explicit-flush-requests) verifies that eviction and
  cleaning honour the page barrier even with the legacy setting enabled.
- During `fsm`, verify that drop excludes new loads and waits for previous
  users. Invalidation scans the LRU. A pending load exists only in the hash
  table until its page is available. Test container ID reuse under this rule.
- For C or Laser-D, keep the control block alive while referenced by an I/O
  waiter or a snapshot of dirty buffers, even after unlinking. A frame can
  be reused only after its last pin and I/O reservation are gone. Keep the
  writer task alive until shutdown drains it. Do not close WAL or page
  storage before that point.
