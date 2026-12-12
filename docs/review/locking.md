# Lock manager review (`locking`)

[RSS review plan](REVIEW-PLAN.md) | First pass, 12 December 2026

## Scope and invariants

The [lock manager API](../../projects/simpledbm-rss/src/main/java/org/simpledbm/rss/api/locking/LockManager.java)
uses the compatibility and conversion matrices in `simpledbm-common`.
The [implementation](../../projects/simpledbm-rss/src/main/java/org/simpledbm/rss/impl/locking/LockManagerImpl.java)
protects each request queue with its bucket monitor. Ordinary operations
share the table latch. Resizing and deadlock scans take it exclusively.
Waiters release the table latch while parked and look up the bucket again
on waking. A positive reference count identifies a held mode, including
the original grant while an upgrade is pending.

## Findings and fixes

| ID | Severity | Evidence and change | Regression test |
| --- | --- | --- | --- |
| LOCK-001 | Critical | Only 11 of 50 exclusive locks survived lookup after growth. Linking a header into its new bucket cleared the link to the next old header, potentially allowing conflicting grants. Save the successor before relinking. | `testResizeWithCollisions` |
| LOCK-002 | High | A timed-out writer stranded a queued reader compatible with the remaining holder. A failed upgrade also left the queue marked busy. Reconsider grants after either timeout or victim cleanup. Drain wakeups outside the monitor in a finally block even when the caller receives an exception. | `testTimeoutUnblocksReaders`, `testTimedOutConversionPreservesGrant` |
| LOCK-003 | High | A queued instant upgrade omitted the retained shared mode when recomputing the group. The next writer actually received an exclusive grant. Include the original mode, leave its count unchanged and return without a compensating release. A denied conversion also retains its old grant until cleanup. | `testInstantConversionKeepsOriginalGrant` |
| LOCK-004 | Medium | `findLock` reported ungranted requests and `getLocks` omitted existing grants during conversion. Both now use the held reference count. | `testOwnershipDuringWait` |
| LOCK-005 | High | The detector stopped at an unrelated holder without a wait, missing a cycle through later holders. Continue across branches, track the active search path separately from visited owners, and ignore completed requests awaiting cleanup. | `testCycleBehindNonWaitingHolder` |
| LOCK-006 | Medium | A listener clearing registrations during notification caused ConcurrentModificationException after enqueueing a request. Iterate a stable snapshot so registration changes affect later notifications. | `testListenerChangesDuringNotification` |
| LOCK-007 | Medium | Inspection found that updates to the volatile table count under different bucket monitors could lose increments or decrements. Use an atomic counter for the growth trigger. | Existing concurrent stress tests exercise updates. No deterministic reproduction of the lost count. |

The [developer guide](../developerguide.rst#lock-manager) and API Javadoc
now describe acquisition, ownership, conversion, timeout and victim cleanup.
Public signatures, lock matrices and persistent formats are unchanged.

## Verification

All 17 existing lock tests passed on JDK 25 before changes. All seven
[new queue tests](../../projects/simpledbm-rss/src/test/java/org/simpledbm/rss/impl/locking/TestLockQueues.java)
failed against the original implementation. With the fixes they passed
five consecutive runs with assertions enabled. Tests use the wait callback
and bucket synchronization to order requests. The cycle test allows
repeated scans because the detector can skip a busy table latch. The
test worker releases the victim's locks, as a caller must do in production.

The focused Maven run passed all 113 tests with no skips in an isolated
build directory. Run from the repository root with

```powershell
mvn -B -o -f build/pom.xml -pl :simpledbm-rss -am "-Dtest=TestLockQueues,TestLockManager,TestPage,TestSlottedPage,TestBufferManager,TestTransactionManager2,TestBTreeManager,TestTupleManager,TestServer,TestFreeSpaceManager,TestWalContract" "-Dsurefire.failIfNoSpecifiedTests=false" test
```

## LOCK-008 — Ordering concurrent tests

[TestLockManager](../../projects/simpledbm-rss/src/test/java/org/simpledbm/rss/impl/locking/TestLockManager.java)
used fixed sleeps to guess when another thread had requested a lock. A slow
worker could miss the intended ordering. The downgrade test could also pass
without either reader waiting because shared requests are compatible with
an update holder.

Both lock test classes now use [LockTestCase](../../projects/simpledbm-rss/src/test/java/org/simpledbm/rss/impl/locking/LockTestCase.java).
The test waits for the expected owner, target and mode in `beforeLockWait`,
then calls `findLock` to pass through the same bucket monitor after waiter
registration. Worker failures propagate through futures. The stress tests
coordinate their start with latches and bound completion waits.

- The downgrade test starts with an exclusive grant. A separate immediate
  probe checks shared/update compatibility. The previously disabled instant
  wait test now exercises a blocking request followed by a downgrade.
- The three-owner test checks conversion priority, reference counts and
  writer precedence over a later reader. Deadlock tests require exactly
  one victim and a successful survivor. One exercises the scheduled detector.
- No lock test uses `Thread.sleep`. Deadlines bound failures. The timeout
  cases and scheduled detector still exercise real elapsed time.

All 25 tests passed on JDK 25. Five further consecutive runs with assertions
enabled and `-XX:ActiveProcessorCount=2` passed all 125 executions. This
follow-up changed only tests and review notes. To reproduce the focused run, use

```powershell
mvn -B -o -f build/pom.xml -pl :simpledbm-rss -am "-Dtest=TestLockManager,TestLockQueues" "-Dsurefire.failIfNoSpecifiedTests=false" test
```

## Follow-ups and portability

- During `tx`, check rollback after deadlock, especially preservation of
  pre-savepoint locks on a failed conversion. The detector denies a request.
  The caller controls transaction cleanup.
- The waiter map assumes one outstanding wait per owner. Transaction lock
  acquisition is synchronized. Review direct clients before supporting
  concurrent waits by one owner.
- The detector still uses recursive traversal and a best-effort exclusive
  latch. Stress long dependency chains and detector progress under sustained
  contention. Shutdown cancels the detector task. Clients must finish their
  waits before shutdown. Interruption and cancellation need a separate policy.
- For C or Laser-D, preserve queue node addresses during growth and keep
  request and owner storage alive through wakeup and cleanup. Use a native
  atomic table count and a wakeup mechanism that preserves notifications
  arriving before a thread sleeps. A granted or denied request may remain
  in the waiter map until its thread resumes. Clear the thread reference
  when removing the waiter. Reclaim listener snapshots only after callbacks
  finish. No throughput comparison was performed.
