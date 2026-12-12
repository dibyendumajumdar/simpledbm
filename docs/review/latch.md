# Latch review

[Review plan](REVIEW-PLAN.md) | 12 December 2026

## Scope and invariants

The [latch API](../../projects/simpledbm-rss/src/main/java/org/simpledbm/rss/api/latch/)
has two [implementations](../../projects/simpledbm-rss/src/main/java/org/simpledbm/rss/impl/latch/).

| Implementation | Callers and behaviour |
| --- | --- |
| `NewReadWriteUpdateLatch` | Both `newLatch()` and `newReadWriteUpdateLatch()` return this class. Pages use it. Multiple readers and one updater can coexist. New requests wait behind a blocked writer or conversion. The timeout is ten seconds. |
| `ReadWriteLatch` | The lock manager and transaction manager use `newReadWriteLatch()`. Update and Exclusive share the JDK write lock. |

The owner is the requesting thread. Recursive acquisitions require matching
releases. Explicit upgrade and downgrade preserve the number of holds.
Cancellation must leave any previous hold intact. The queue must be checked
again whenever a blocker leaves, including on cancellation.

## Findings and fixes

| ID | Severity | Evidence and change | Regression tests in `TestLatchQueue` |
| --- | --- | --- | --- |
| LA-001 | High | All four interruptible methods on the default latch used ordinary waits. A set interrupt flag also caused repeated immediate returns from parking. Check on entry and under the monitor after waking. Ordinary waits clear interrupts temporarily and restore them on exit. A completed grant wins a concurrent interrupt. | `testInterruptedOnEntry`, `testInterruptUpgradePreservesUpdate`, `testGrantWinsInterruptRace`, `testUninterruptibleWaitRestoresStatus` |
| LA-002 | High | A timed-out writer left the waiting flag set, blocking even a compatible reader. Cancellation now removes the waiter or restores the conversion, recomputes the grant group and wakes eligible requests under the same monitor. | `testTimeoutDoesNotStrandQueue`, `testInterruptHeadWakesCompatibleReader` |
| LA-003 | High | A signed short overflowed at 32,768 holds. A single unlock then surrendered the entire latch. Widened the counter to int. | `testDeepRecursion` |
| LA-004 | Medium | Explicit upgrade accepted a Shared hold. Require Update and compare owner threads by identity. Ordinary recursive acquisition remains separate from explicit upgrade. | `testSharedIsNotUpdate`, `testDowngradesWakeOnlyCompatibleWaiters` |
| LA-005 | High | The two-mode implementation checked global write state and relied on assertions. A non-owner could appear to own the latch. An invalid downgrade took a read lock before failing to release the write lock. Validate the current thread before touching either lock. | `testTwoModeOwnership`, `testInvalidDowngradeDoesNotLeakReadHold` |
| LA-006 | High | Removed the older implementation, which counted readers globally and could block recursive readers behind a writer. Retained coverage of ownership, recursion and conversions on the factory latch. | `testReaderOwnership`, `testReaderRecursionAndInterrupt`, `testUpgradeAndDowngrade` |
| LA-007 | High | Removed the older queue where cancellation could race with a grant and strand a hold. The factory implementation decides both under the same monitor. | `testGrantWinsInterruptRace`, `testInterruptUpgradePreservesUpdate` |

## Compatibility and documentation

Updated [Latch.java](../../projects/simpledbm-rss/src/main/java/org/simpledbm/rss/api/latch/Latch.java)
and the [developer guide](../developerguide.rst) for LA-001 through LA-007.
The default implementation's shared/update compatibility in either order is
intentional. The existing test named `testTryReadLockFailsWhenUpdateLocked`
actually requires success, in agreement with the common lock mode matrix.

Removed the public implementation class `ReadWriteUpdateLatch`. No in-tree
production code referenced it. Direct external users must migrate to
`LatchFactory.newReadWriteUpdateLatch()` and recompile. The old class blocked
new readers during Update and had no timeout. Factory selection, interface
signatures and persistent formats are unchanged. The two-mode implementation
throws `IllegalMonitorStateException` for non-owner conversions.

## Verification

Used JDK 25 and Maven 3.9.9 offline in a separate working directory.
Run from the repository root with the dependencies cached.

```sh
mvn -o -f build/pom.xml -pl :simpledbm-rss -am "-Dtest=TestLatch*" "-Dsurefire.failIfNoSpecifiedTests=false" test
mvn -o -f build/pom.xml -fae verify
```

After removal, a fresh build of all eight modules with the test filter
`-Dtest=TestLatch*` and `verify` passed all 31 latch tests. Inspection of
the generated JARs confirmed that the removed class and its nested classes
were absent. The RSS and shaded server JARs contain `NewReadWriteUpdateLatch`.

The original 17 tests passed before changes. Eight of the first nine new
tests failed against the original factory implementations. The
[new tests](../../projects/simpledbm-rss/src/test/java/org/simpledbm/rss/impl/latch/TestLatchQueue.java)
observe queue state, use bounded waits and propagate worker failures to JUnit.
The timeout case deliberately exercises the production ten-second deadline.

Before removing the older class, all 32 latch tests passed in Maven and again with
assertions disabled using JUnitCore. Full Maven verification succeeded across
all eight modules with 165 tests reported, including 143 in RSS. No failures
or errors were reported. The unrelated storage symbolic-link test returned
early because Windows denied link creation.

Before removal, a temporary JDK 25 harness ran with assertions disabled. It
tested direct Exclusive acquisition and Update-to-Exclusive conversion on
both three-mode implementations. For each combination, 2,000 trials raced
interrupt against release, then 2,000 trials alternated forced cancellation
and grant. After every trial a fresh exclusive acquisition succeeded.
Interrupted upgrades retained Update until explicitly released.

## Follow-up

- FIFO applies to new requests. Reentry and conversion take precedence, so
  these tests do not establish a bound on starvation under sustained load.
- Review analogous timeout and cancellation paths separately in `locking`.
