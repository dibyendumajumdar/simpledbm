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
import org.simpledbm.rss.impl.latch.LatchFactoryImpl;

/** Coordinates lock tests at queue entry, before the worker can finish acquiring. */
abstract class LockTestCase extends BaseTestCase {
    private record Request(Object owner, Object target, LockMode mode) {}

    private final LinkedBlockingQueue<Request> queued = new LinkedBlockingQueue<>();
    private final CountDownLatch deadlock = new CountDownLatch(1);
    private boolean observing;
    LockManagerImpl locks;
    ExecutorService workers;

    @Override
    protected void setUp() throws Exception {
        super.setUp();
        locks = new LockManagerImpl(platform.getPlatformObjects(LockManager.LOGGER_NAME),
                new LatchFactoryImpl(platform, new Properties()), new Properties());
        workers = Executors.newCachedThreadPool();
    }

    @Override
    protected void tearDown() throws Exception {
        try {
            workers.shutdown();
            assertTrue("Lock workers did not finish", workers.awaitTermination(15, TimeUnit.SECONDS));
        } finally {
            super.tearDown();
        }
    }

    final Future<Boolean> waitForLock(int owner, int target, LockMode mode,
            LockDuration duration, int seconds) throws Exception {
        // Avoid collecting events in the contention stress tests.
        if (!observing) {
            locks.addLockEventListener((o, t, m) -> queued.add(new Request(o, t, m)));
            observing = true;
        }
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
        Request event = queued.poll(3, TimeUnit.SECONDS);
        if (event == null && result.isDone()) {
            result.get(); // Report the worker's exception if it failed before enqueueing.
        }
        assertEquals(new Request(owner, target, mode), event);
        // The callback precedes waiter registration under the bucket monitor.
        // Reacquire that monitor before the test changes the blocking grants.
        locks.findLock(owner, target);
        return result;
    }

    final void detectCycle() throws InterruptedException {
        // A scan can skip a busy global latch while a waiter is parking.
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
        do {
            locks.detectDeadlocks();
            if (deadlock.await(10, TimeUnit.MILLISECONDS)) {
                return;
            }
        } while (System.nanoTime() < deadline);
        fail("No deadlock victim selected");
    }

    final void assertSingleVictim(Future<Boolean> first, Future<Boolean> second)
            throws Exception {
        int victims = 0;
        for (Future<Boolean> request : java.util.List.of(first, second)) {
            try {
                assertTrue(request.get(8, TimeUnit.SECONDS));
            } catch (ExecutionException e) {
                assertTrue(e.toString(), e.getCause() instanceof LockDeadlockException);
                victims++;
            }
        }
        assertEquals(1, victims);
    }
}
