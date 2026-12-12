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

import java.util.Properties;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

import org.simpledbm.common.api.locking.LockMode;
import org.simpledbm.junit.BaseTestCase;
import org.simpledbm.rss.api.locking.LockDeadlockException;
import org.simpledbm.rss.api.locking.LockDuration;
import org.simpledbm.rss.api.locking.LockManager;
import org.simpledbm.rss.api.locking.LockTimeoutException;
import org.simpledbm.rss.impl.latch.LatchFactoryImpl;

import static org.simpledbm.common.api.locking.LockMode.EXCLUSIVE;
import static org.simpledbm.common.api.locking.LockMode.SHARED;
import static org.simpledbm.rss.api.locking.LockDuration.MANUAL_DURATION;

public class TestLockQueues extends BaseTestCase {
    private final LinkedBlockingQueue<Object> queued = new LinkedBlockingQueue<>();
    private final CountDownLatch deadlock = new CountDownLatch(1);
    private LockManagerImpl locks;
    private ExecutorService workers;

    @Override
    protected void setUp() throws Exception {
        super.setUp();
        locks = new LockManagerImpl(platform.getPlatformObjects(LockManager.LOGGER_NAME),
                new LatchFactoryImpl(platform, new Properties()), new Properties());
        locks.addLockEventListener((owner, target, mode) -> queued.add(owner));
        workers = Executors.newCachedThreadPool();
    }

    @Override
    protected void tearDown() throws Exception {
        try {
            workers.close();
        } finally {
            super.tearDown();
        }
    }

    private Future<Boolean> waitForLock(int owner, int target, LockMode mode,
            LockDuration duration, int seconds) throws Exception {
        Future<Boolean> result = workers.submit(() -> {
            try {
                return locks.acquire(owner, target, mode, duration, seconds);
            } catch (LockDeadlockException victim) {
                deadlock.countDown();
                for (Object held : locks.getLocks(owner, null)) {
                    locks.release(owner, held, true);
                }
                throw victim;
            }
        });
        assertEquals(owner, queued.poll(3, TimeUnit.SECONDS));
        // Synchronize with the end of the registration under the bucket monitor.
        locks.findLock(owner, target);
        return result;
    }

    public void testResizeWithCollisions() {
        for (int n = 0; n < 50; n++) {
            locks.acquire(1, n * 53, EXCLUSIVE, MANUAL_DURATION, 0);
        }
        assertEquals(50, locks.getLocks(1, EXCLUSIVE).length);
        for (int n = 0; n < 50; n++) {
            assertEquals(EXCLUSIVE, locks.findLock(1, n * 53));
            assertTrue(locks.release(1, n * 53, false));
        }
    }

    public void testListenerChangesDuringNotification() throws Exception {
        locks.addLockEventListener((owner, target, mode) -> locks.clearLockEventListeners());
        locks.acquire(1, 10, EXCLUSIVE, MANUAL_DURATION, 0);
        Future<Boolean> reader = waitForLock(2, 10, SHARED, MANUAL_DURATION, 5);
        locks.release(1, 10, true);
        assertTrue(reader.get(2, TimeUnit.SECONDS));
    }

    public void testTimedOutConversionPreservesGrant() {
        locks.acquire(1, 10, SHARED, MANUAL_DURATION, 0);
        locks.acquire(2, 10, SHARED, MANUAL_DURATION, 0);
        try {
            locks.acquire(1, 10, EXCLUSIVE, LockDuration.COMMIT_DURATION, 1);
            fail("Expected conversion timeout");
        } catch (LockTimeoutException expected) {
            assertEquals(SHARED, locks.findLock(1, 10));
        }
        assertTrue(locks.acquire(3, 10, SHARED, MANUAL_DURATION, 0));
        assertTrue(locks.release(1, 10, false));
    }

    public void testTimeoutUnblocksReaders() throws Exception {
        locks.acquire(1, 10, SHARED, MANUAL_DURATION, 0);
        Future<Boolean> writer = waitForLock(2, 10, EXCLUSIVE, MANUAL_DURATION, 1);
        Future<Boolean> reader = waitForLock(3, 10, SHARED, MANUAL_DURATION, 6);
        try {
            try {
                writer.get(3, TimeUnit.SECONDS);
                fail("Expected timeout");
            } catch (ExecutionException e) {
                assertTrue(e.getCause() instanceof LockTimeoutException);
            }
            assertTrue(reader.get(2, TimeUnit.SECONDS));
            assertTrue(locks.acquire(4, 10, SHARED, MANUAL_DURATION, 0));
        } finally {
            locks.release(1, 10, true);
        }
    }

    public void testOwnershipDuringWait() throws Exception {
        locks.acquire(1, 10, SHARED, MANUAL_DURATION, 0);
        locks.acquire(2, 10, SHARED, MANUAL_DURATION, 0);
        Future<Boolean> upgrade = waitForLock(2, 10, EXCLUSIVE, MANUAL_DURATION, 5);
        Future<Boolean> reader = waitForLock(3, 10, SHARED, MANUAL_DURATION, 5);
        try {
            assertEquals(LockMode.NONE, locks.findLock(3, 10));
            assertEquals(0, locks.getLocks(3, null).length);
            assertEquals(SHARED, locks.findLock(2, 10));
            assertEquals(1, locks.getLocks(2, SHARED).length);
        } finally {
            locks.release(1, 10, true);
            assertTrue(upgrade.get(2, TimeUnit.SECONDS));
            locks.release(2, 10, true);
            assertTrue(reader.get(2, TimeUnit.SECONDS));
        }
    }

    public void testInstantConversionKeepsOriginalGrant() throws Exception {
        locks.acquire(1, 10, SHARED, MANUAL_DURATION, 0);
        locks.acquire(2, 10, SHARED, MANUAL_DURATION, 0);
        Future<Boolean> probe = waitForLock(1, 10, EXCLUSIVE, LockDuration.INSTANT_DURATION, 5);
        Future<Boolean> writer = waitForLock(3, 10, EXCLUSIVE, MANUAL_DURATION, 5);
        locks.release(2, 10, true);
        assertTrue(probe.get(2, TimeUnit.SECONDS));
        try {
            assertEquals(SHARED, locks.findLock(1, 10));
            assertEquals(0, locks.getLocks(3, EXCLUSIVE).length);
            assertEquals(LockMode.NONE, locks.findLock(3, 10));
            assertFalse(writer.isDone());
        } finally {
            assertTrue(locks.release(1, 10, false));
        }
        assertTrue(writer.get(2, TimeUnit.SECONDS));
    }

    public void testCycleBehindNonWaitingHolder() throws Exception {
        // Both resources have an unrelated shared holder first in the queue.
        locks.acquire(3, 10, SHARED, MANUAL_DURATION, 0);
        locks.acquire(4, 20, SHARED, MANUAL_DURATION, 0);
        locks.acquire(1, 10, SHARED, MANUAL_DURATION, 0);
        locks.acquire(2, 20, SHARED, MANUAL_DURATION, 0);
        Future<Boolean> first = waitForLock(1, 20, EXCLUSIVE, MANUAL_DURATION, 4);
        Future<Boolean> second = waitForLock(2, 10, EXCLUSIVE, MANUAL_DURATION, 4);
        // A scan can skip a busy global latch while a waiter is parking.
        // Keep both unrelated holders until the detector has actually run.
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
        do {
            locks.detectDeadlocks();
        } while (!deadlock.await(10, TimeUnit.MILLISECONDS) && System.nanoTime() < deadline);
        locks.release(3, 10, true);
        locks.release(4, 20, true);
        int victims = 0;
        for (int owner = 1; owner <= 2; owner++) {
            try {
                assertTrue((owner == 1 ? first : second).get(6, TimeUnit.SECONDS));
            } catch (ExecutionException e) {
                assertTrue(e.toString(), e.getCause() instanceof LockDeadlockException);
                victims++;
            } finally {
                locks.release(owner, owner * 10, true);
            }
        }
        assertEquals(1, victims);
    }
}
