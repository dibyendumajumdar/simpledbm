/**
 * DO NOT REMOVE COPYRIGHT NOTICES OR THIS HEADER.
 *
 * Contributor(s):
 *
 * The Original Software is SimpleDBM (www.simpledbm.org).
 * The Initial Developer of the Original Software is Dibyendu Majumdar.
 *
 * Portions Copyright 2005-2014 Dibyendu Majumdar. All Rights Reserved.
 *
 * The contents of this file are subject to the terms of the
 * Apache License Version 2 (the "APL"). You may not use this
 * file except in compliance with the License. A copy of the
 * APL may be obtained from:
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Alternatively, the contents of this file may be used under the terms of
 * either the GNU General Public License Version 2 or later (the "GPL"), or
 * the GNU Lesser General Public License Version 2.1 or later (the "LGPL"),
 * in which case the provisions of the GPL or the LGPL are applicable instead
 * of those above. If you wish to allow use of your version of this file only
 * under the terms of either the GPL or the LGPL, and not to allow others to
 * use your version of this file under the terms of the APL, indicate your
 * decision by deleting the provisions above and replace them with the notice
 * and other provisions required by the GPL or the LGPL. If you do not delete
 * the provisions above, a recipient may use your version of this file under
 * the terms of any one of the APL, the GPL or the LGPL.
 *
 * Copies of GPL and LGPL may be obtained from:
 * http://www.gnu.org/licenses/license-list.html
 */
package org.simpledbm.rss.impl.locking;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import org.simpledbm.common.api.locking.LockMode;
import org.simpledbm.rss.api.locking.LockDuration;
import org.simpledbm.rss.api.locking.LockException;
import org.simpledbm.rss.api.locking.LockManager;

import static org.simpledbm.common.api.locking.LockMode.EXCLUSIVE;
import static org.simpledbm.common.api.locking.LockMode.NONE;
import static org.simpledbm.common.api.locking.LockMode.SHARED;
import static org.simpledbm.common.api.locking.LockMode.UPDATE;
import static org.simpledbm.rss.api.locking.LockDuration.COMMIT_DURATION;
import static org.simpledbm.rss.api.locking.LockDuration.INSTANT_DURATION;
import static org.simpledbm.rss.api.locking.LockDuration.MANUAL_DURATION;

public class TestLockManager extends LockTestCase {

    public void testReadAfterWriteLock() throws Exception {
        locks.acquire(1, 10, EXCLUSIVE, MANUAL_DURATION, 0);
        Future<Boolean> first = waitForLock(2, 10, SHARED, MANUAL_DURATION, 10);
        Future<Boolean> second = waitForLock(3, 10, SHARED, MANUAL_DURATION, 10);
        assertEquals(EXCLUSIVE, locks.findLock(1, 10));
        assertFalse(first.isDone());
        assertFalse(second.isDone());
        assertTrue(locks.release(1, 10, false));
        assertEquals(NONE, locks.findLock(1, 10));
        checkReaders(first, second);
    }

    private void checkReaders(Future<Boolean> first, Future<Boolean> second) throws Exception {
        assertTrue(first.get(5, TimeUnit.SECONDS));
        assertTrue(second.get(5, TimeUnit.SECONDS));
        assertEquals(SHARED, locks.findLock(2, 10));
        assertEquals(SHARED, locks.findLock(3, 10));
        assertTrue(locks.release(2, 10, false));
        assertTrue(locks.release(3, 10, false));
    }

    /**
     * A type of lockable object that has a constant hash code value.
     * 
     * @author Dibyendu Majumdar
     */
    static final class ConstantHashingObject {
        final int i;

        public ConstantHashingObject(int i) {
            this.i = i;
        }

        @Override
        public int hashCode() {
            // Always return the same hash value
            return 10;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            return i == ((ConstantHashingObject) o).i;
        }
    }

    /**
     * Stresses concurrent access to same hash bucket. Two threads are started,
     * both of which attempt a large number of locks, all using the same hash
     * bucket.
     */
    public void testConcurrentHashBucket() throws Exception {
        runWorkers(2, owner -> {
            Object target = new ConstantHashingObject(owner);
            for (int i = 0; i < 5000; i++) {
                locks.acquire(owner, target, EXCLUSIVE, MANUAL_DURATION, 10);
                assertEquals(EXCLUSIVE, locks.findLock(owner, target));
                assertTrue(locks.release(owner, target, false));
                assertEquals(NONE, locks.findLock(owner, target));
            }
        });
    }

    private long runWorkers(int count, java.util.function.IntConsumer task) throws Exception {
        CountDownLatch ready = new CountDownLatch(count);
        CountDownLatch go = new CountDownLatch(1);
        List<Future<?>> results = new ArrayList<>();
        for (int i = 1; i <= count; i++) {
            int owner = i;
            results.add(workers.submit(() -> {
                ready.countDown();
                assertTrue(go.await(10, TimeUnit.SECONDS));
                task.accept(owner);
                return null;
            }));
        }
        assertTrue(ready.await(5, TimeUnit.SECONDS));
        long start = System.nanoTime();
        go.countDown();
        for (Future<?> result : results) {
            result.get(60, TimeUnit.SECONDS);
        }
        return System.nanoTime() - start;
    }

    public void testStress3T() throws Exception {
        stress(3);
    }

    public void testStress2T() throws Exception {
        stress(2);
    }

    private void stress(int threads) throws Exception {
        Object target = new ConstantHashingObject(10);
        int iterations = 100000;
        repeatExclusive(1, target, iterations);
        long elapsed = runWorkers(threads, owner -> repeatExclusive(owner, target, iterations));
        System.err.println(iterations + "   testStress" + threads + "T = "
                + elapsed / iterations + " ns/op");
    }

    private void repeatExclusive(int owner, Object target, int iterations) {
        for (int i = 0; i < iterations; i++) {
            locks.acquire(owner, target, EXCLUSIVE, MANUAL_DURATION, 10);
            locks.release(owner, target, false);
        }
    }

    public void testStressNoContention() throws Exception {
        final LockManager lockmgr = locks;
        final Object tran1 = new Integer(1);
        final Object lockname1 = new ConstantHashingObject(10);
        //final AtomicInteger counter = new AtomicInteger(0);
        final int N = 1000000;

        // first warmup
        for (int i = 0; i < N; i++) {
            lockmgr.acquire(tran1, lockname1,
                    LockMode.EXCLUSIVE, LockDuration.MANUAL_DURATION, -1);
            // assertEquals(LockMode.EXCLUSIVE, lockmgr.findLock(tran1, lockname1));
            lockmgr.release(tran1, lockname1, false);
        }

        long s1 = System.nanoTime();
        for (int i = 0; i < N; i++) {
            lockmgr.acquire(tran1, lockname1,
                    LockMode.EXCLUSIVE, LockDuration.MANUAL_DURATION, -1);
            // assertEquals(LockMode.EXCLUSIVE, lockmgr.findLock(tran1, lockname1));
            lockmgr.release(tran1, lockname1, false);
        }
        long s2 = System.nanoTime();
        System.err.println(N + "   testStress1T = " + ((s2 - s1)/N) + " ns/op");
    }


    /**
     * Simple lock acquire and release tests
     */
    public void testLocks() throws Exception {
        final LockManager lockmgr = locks;
        final Object tran1 = new Integer(1);
        final Object lockname = new Integer(10);

        lockmgr.acquire(tran1, lockname,
                LockMode.EXCLUSIVE, LockDuration.MANUAL_DURATION, -1);
        assertEquals(LockMode.EXCLUSIVE, lockmgr.findLock(tran1, lockname));
        assertEquals(1, lockmgr.getLocks(tran1, null).length);
        lockmgr.release(tran1, lockname, false);
        assertEquals(LockMode.NONE, lockmgr.findLock(tran1, lockname));
        lockmgr.acquire(tran1, lockname, LockMode.SHARED,
                LockDuration.MANUAL_DURATION, -1);
        assertEquals(LockMode.SHARED, lockmgr.findLock(tran1, lockname));
        lockmgr.release(tran1, lockname, false);
        assertEquals(LockMode.NONE, lockmgr.findLock(tran1, lockname));
        lockmgr.acquire(tran1, lockname, LockMode.INTENTION_EXCLUSIVE,
                LockDuration.MANUAL_DURATION, -1);
        assertEquals(LockMode.INTENTION_EXCLUSIVE, lockmgr.findLock(tran1,
                lockname));
        lockmgr.release(tran1, lockname, false);
        assertEquals(LockMode.NONE, lockmgr.findLock(tran1, lockname));
        lockmgr.acquire(tran1, lockname, LockMode.INTENTION_SHARED,
                LockDuration.MANUAL_DURATION, -1);
        assertEquals(LockMode.INTENTION_SHARED, lockmgr.findLock(tran1,
                lockname));
        lockmgr.release(tran1, lockname, false);
        assertEquals(LockMode.NONE, lockmgr.findLock(tran1, lockname));
        lockmgr.acquire(tran1, lockname,
                LockMode.SHARED_INTENTION_EXCLUSIVE,
                LockDuration.MANUAL_DURATION, -1);
        assertEquals(LockMode.SHARED_INTENTION_EXCLUSIVE, lockmgr.findLock(
                tran1, lockname));
        lockmgr.release(tran1, lockname, false);
        assertEquals(LockMode.NONE, lockmgr.findLock(tran1, lockname));
        lockmgr.acquire(tran1, lockname, LockMode.UPDATE,
                LockDuration.MANUAL_DURATION, -1);
        assertEquals(LockMode.UPDATE, lockmgr.findLock(tran1, lockname));
        lockmgr.release(tran1, lockname, false);
        assertEquals(LockMode.NONE, lockmgr.findLock(tran1, lockname));
        lockmgr.acquire(tran1, lockname, LockMode.UPDATE,
                LockDuration.MANUAL_DURATION, -1);
        assertEquals(LockMode.UPDATE, lockmgr.findLock(tran1, lockname));
        lockmgr.acquire(tran1, lockname, LockMode.UPDATE,
                LockDuration.COMMIT_DURATION, -1);
        assertEquals(LockMode.UPDATE, lockmgr.findLock(tran1, lockname));
        assertFalse(lockmgr.release(tran1, lockname, false));
        assertEquals(LockMode.UPDATE, lockmgr.findLock(tran1, lockname));
        lockmgr.acquire(tran1, lockname, LockMode.EXCLUSIVE,
                LockDuration.MANUAL_DURATION, -1);
        assertEquals(LockMode.EXCLUSIVE, lockmgr.findLock(tran1, lockname));
        assertFalse(lockmgr.release(tran1, lockname, false));
        assertFalse(lockmgr.release(tran1, lockname, false));
        assertFalse(lockmgr.release(tran1, lockname, false));
        assertEquals(LockMode.EXCLUSIVE, lockmgr.findLock(tran1, lockname));
        assertTrue(lockmgr.release(tran1, lockname, true));
    }

    public void testLocking() throws Exception {
        locks.acquire(1, 10, SHARED, MANUAL_DURATION, 0);
        locks.acquire(2, 10, SHARED, MANUAL_DURATION, 0);
        Future<Boolean> writer = waitForLock(3, 10, EXCLUSIVE, MANUAL_DURATION, 10);
        Future<Boolean> conversion = waitForLock(1, 10, EXCLUSIVE, MANUAL_DURATION, 10);

        // A conversion takes priority over an earlier queued writer.
        assertTrue(locks.release(2, 10, false));
        assertTrue(conversion.get(5, TimeUnit.SECONDS));
        assertEquals(EXCLUSIVE, locks.findLock(1, 10));
        Future<Boolean> reader = waitForLock(2, 10, SHARED, MANUAL_DURATION, 10);
        assertTrue(locks.downgrade(1, 10, SHARED));
        assertFalse(locks.release(1, 10, false));
        assertEquals(SHARED, locks.findLock(1, 10));
        assertFalse(writer.isDone());
        assertFalse(reader.isDone());

        // The later reader cannot pass the writer, even after downgrade.
        assertTrue(locks.release(1, 10, false));
        assertTrue(writer.get(5, TimeUnit.SECONDS));
        assertEquals(EXCLUSIVE, locks.findLock(3, 10));
        assertFalse(reader.isDone());
        assertTrue(locks.release(3, 10, false));
        assertTrue(reader.get(5, TimeUnit.SECONDS));
        assertEquals(SHARED, locks.findLock(2, 10));
        assertTrue(locks.release(2, 10, false));
    }

    public void testLockDowngrade() throws Exception {
        locks.acquire(1, 10, EXCLUSIVE, MANUAL_DURATION, 0);
        Future<Boolean> first = waitForLock(2, 10, SHARED, MANUAL_DURATION, 10);
        Future<Boolean> second = waitForLock(3, 10, SHARED, MANUAL_DURATION, 10);
        assertTrue(locks.downgrade(1, 10, SHARED));
        checkReaders(first, second);
        assertTrue(locks.release(1, 10, false));
    }

    /**
     * This test verifies that invalid downgrade attempts are rejected.
     */
    public void testInvalidDowngrade() throws Exception {
        final LockManager lockmgr = locks;
        final Object tran1 = new Integer(1);
        final Object lockname = new Integer(10);

        lockmgr.acquire(tran1, lockname, LockMode.UPDATE,
                LockDuration.MANUAL_DURATION, -1);
        try {
            lockmgr.downgrade(tran1, lockname, LockMode.EXCLUSIVE);
            fail();
        } catch (LockException e) {
            assertTrue(true);
        }
        assertTrue(lockmgr.release(tran1, lockname, false));
    }

    public void testInstantLockWait() throws Exception {
        locks.acquire(1, 10, EXCLUSIVE, MANUAL_DURATION, 0);
        Future<Boolean> probe = waitForLock(2, 10, SHARED, INSTANT_DURATION, 10);
        assertTrue(locks.downgrade(1, 10, SHARED));
        assertTrue(probe.get(5, TimeUnit.SECONDS));
        assertEquals(NONE, locks.findLock(2, 10));
        assertTrue(locks.release(1, 10, false));
    }

    public void testInstantLockWait2() {
        // A shared probe is immediately compatible with an update holder.
        locks.acquire(1, 10, UPDATE, MANUAL_DURATION, 0);
        assertTrue(locks.acquire(2, 10, SHARED, INSTANT_DURATION, 0));
        assertEquals(NONE, locks.findLock(2, 10));
        assertTrue(locks.release(1, 10, false));
    }

    /**
     * This test verifies that an incompatible lock request of INSTANT_DURATION
     * fails if nowait is true.
     */
    public void testInstantLockNowait() throws Exception {
        final LockManager lockmgr = locks;
        final Object tran1 = new Integer(1);
        final Object tran2 = new Integer(2);
        final Object lockname = new Integer(10);

        lockmgr.acquire(tran1, lockname,
                LockMode.EXCLUSIVE, LockDuration.MANUAL_DURATION, -1);
        try {
            lockmgr.acquire(tran2, lockname, LockMode.SHARED,
                    LockDuration.INSTANT_DURATION, 0);
            fail();
        } catch (LockException e) {
            assertEquals(LockMode.EXCLUSIVE, lockmgr.findLock(tran1, lockname));
            assertEquals(LockMode.NONE, lockmgr.findLock(tran2, lockname));
        }
        assertTrue(lockmgr.release(tran1, lockname, false));
    }

    /**
     * This test verifies that if a client already holds a lock, a request for
     * compatible INSTANT_DURATION lock succeeds even when the lock is requested
     * conditionally.
     */
    public void testInstantLockSelf() throws Exception {
        final LockManager lockmgr = locks;
        final Object tran1 = new Integer(1);
        final Object lockname = new Integer(10);

        lockmgr.acquire(tran1, lockname,
                LockMode.EXCLUSIVE, LockDuration.MANUAL_DURATION, -1);
        try {
            lockmgr.acquire(tran1, lockname, LockMode.SHARED,
                    LockDuration.INSTANT_DURATION, 0);
        } catch (LockException e) {
            fail(e.getMessage());
        }
        assertTrue(lockmgr.release(tran1, lockname, false));
    }

    private void convertAfterUpdateRelease(LockDuration duration) throws Exception {
        locks.acquire(2, 10, SHARED, MANUAL_DURATION, 0);
        locks.acquire(1, 10, UPDATE, MANUAL_DURATION, 0);
        Future<Boolean> upgrade = waitForLock(2, 10, EXCLUSIVE, duration, 10);
        assertEquals(UPDATE, locks.findLock(1, 10));
        assertEquals(SHARED, locks.findLock(2, 10));
        assertTrue(locks.release(1, 10, false));
        assertTrue(upgrade.get(5, TimeUnit.SECONDS));
    }

    public void testInstantLockConversionWait() throws Exception {
        convertAfterUpdateRelease(INSTANT_DURATION);
        assertEquals(SHARED, locks.findLock(2, 10));
        assertTrue(locks.release(2, 10, false));
    }

    public void testCommitLockConversionWait() throws Exception {
        convertAfterUpdateRelease(COMMIT_DURATION);
        assertEquals(EXCLUSIVE, locks.findLock(2, 10));
        assertFalse(locks.release(2, 10, false));
        assertTrue(locks.release(2, 10, true));
    }

    public void testDeadlockDetection() throws Exception {
        locks.acquire(1, 10, EXCLUSIVE, MANUAL_DURATION, 0);
        locks.acquire(2, 11, EXCLUSIVE, MANUAL_DURATION, 0);
        Future<Boolean> first = waitForLock(1, 11, EXCLUSIVE, MANUAL_DURATION, 10);
        Future<Boolean> second = waitForLock(2, 10, EXCLUSIVE, MANUAL_DURATION, 10);
        // Keep one integration test for the scheduled detector.
        locks.setDeadlockDetectorInterval(1);
        locks.start();
        try {
            assertSingleVictim(first, second);
        } finally {
            locks.shutdown();
        }
    }

    public void testConversionDeadlockDetection() throws Exception {
        locks.acquire(1, 10, SHARED, MANUAL_DURATION, 0);
        locks.acquire(2, 10, SHARED, MANUAL_DURATION, 0);
        Future<Boolean> first = waitForLock(1, 10, EXCLUSIVE, MANUAL_DURATION, 10);
        Future<Boolean> second = waitForLock(2, 10, EXCLUSIVE, MANUAL_DURATION, 10);
        detectCycle();
        assertSingleVictim(first, second);
    }

    public void testMultipleDeadlockDetection() throws Exception {
        locks.acquire(1, 10, EXCLUSIVE, MANUAL_DURATION, 0);
        locks.acquire(1, 11, SHARED, MANUAL_DURATION, 0);
        locks.acquire(2, 12, EXCLUSIVE, MANUAL_DURATION, 0);
        locks.acquire(2, 11, SHARED, MANUAL_DURATION, 0);
        Future<Boolean> upgrade = waitForLock(2, 11, EXCLUSIVE, MANUAL_DURATION, 10);
        Future<Boolean> reader = waitForLock(1, 12, SHARED, MANUAL_DURATION, 10);
        detectCycle();
        assertSingleVictim(upgrade, reader);
    }
}
