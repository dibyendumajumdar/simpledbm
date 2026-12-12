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
package org.simpledbm.rss.impl.latch;

import java.util.Properties;
import java.util.concurrent.Callable;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;

import org.simpledbm.common.api.locking.LockMode;
import org.simpledbm.junit.BaseTestCase;
import org.simpledbm.rss.api.latch.Latch;
import org.simpledbm.rss.api.latch.LatchException;

import static org.junit.Assert.assertThrows;

public class TestLatchQueue extends BaseTestCase {
    private LatchFactoryImpl factory;

    public TestLatchQueue(String name) {
        super(name);
    }

    @Override
    protected void setUp() throws Exception {
        super.setUp();
        factory = new LatchFactoryImpl(platform, new Properties());
    }

    // Bound every wait and propagate worker exceptions and assertions to JUnit.
    private static class Worker extends FutureTask<Void> {
        final Thread thread = Thread.ofPlatform().daemon().unstarted(this);

        Worker(Callable<Void> task) {
            super(task);
            thread.start();
        }

        void awaitQueued(NewReadWriteUpdateLatch latch) throws Exception {
            long start = System.nanoTime();
            while (!isDone() && System.nanoTime() - start < TimeUnit.SECONDS.toNanos(3)) {
                synchronized (latch) {
                    for (var request : latch.getQueue()) {
                        if (request.owner == thread && request.status !=
                                NewReadWriteUpdateLatch.LockRequestStatus.GRANTED) {
                            return;
                        }
                    }
                }
                LockSupport.parkNanos(100_000);
            }
            if (isDone()) finish();
            fail("Worker did not queue");
        }

        void finish() throws Exception {
            get(3, TimeUnit.SECONDS);
        }
    }

    public void testInterruptedOnEntry() throws Exception {
        Latch latch = factory.newLatch();
        for (var method : new org.junit.function.ThrowingRunnable[] {
                latch::sharedLockInterruptibly, latch::updateLockInterruptibly,
                latch::exclusiveLockInterruptibly }) {
            Thread.currentThread().interrupt();
            try {
                assertThrows(InterruptedException.class, method);
                assertFalse(Thread.currentThread().isInterrupted());
            } finally {
                Thread.interrupted();
            }
        }
    }

    public void testInterruptHeadWakesCompatibleReader() throws Exception {
        var latch = (NewReadWriteUpdateLatch) factory.newLatch();
        latch.sharedLock();
        try {
            Worker writer = new Worker(() -> {
                assertThrows(InterruptedException.class, latch::exclusiveLockInterruptibly);
                assertFalse(Thread.currentThread().isInterrupted());
                return null;
            });
            writer.awaitQueued(latch);
            Worker reader = new Worker(() -> {
                latch.sharedLock();
                latch.unlockShared();
                return null;
            });
            reader.awaitQueued(latch);
            writer.thread.interrupt();
            writer.finish();
            reader.finish();
        } finally {
            latch.unlockShared();
        }
        assertTrue(latch.tryExclusiveLock());
        latch.unlockExclusive();
    }

    public void testInterruptUpgradePreservesUpdate() throws Exception {
        var latch = (NewReadWriteUpdateLatch) factory.newLatch();
        latch.sharedLock();
        try {
            Worker updater = new Worker(() -> {
                latch.updateLock();
                try {
                    assertThrows(InterruptedException.class, latch::upgradeUpdateLockInterruptibly);
                    assertTrue(latch.isLatchedForUpdate());
                    assertFalse(Thread.currentThread().isInterrupted());
                } finally {
                    latch.unlockUpdate();
                }
                return null;
            });
            updater.awaitQueued(latch);
            updater.thread.interrupt();
            updater.finish();
        } finally {
            latch.unlockShared();
        }
        assertTrue(latch.tryExclusiveLock());
        latch.unlockExclusive();
    }

    public void testUninterruptibleWaitRestoresStatus() throws Exception {
        var latch = (NewReadWriteUpdateLatch) factory.newLatch();
        latch.exclusiveLock();
        Worker reader = new Worker(() -> {
            Thread.currentThread().interrupt();
            latch.sharedLock();
            try {
                assertTrue(Thread.interrupted());
            } finally {
                latch.unlockShared();
            }
            return null;
        });
        try {
            reader.awaitQueued(latch);
        } finally {
            latch.unlockExclusive();
        }
        reader.finish();
    }

    public void testTimeoutDoesNotStrandQueue() throws Exception {
        var latch = (NewReadWriteUpdateLatch) factory.newLatch();
        latch.sharedLock();
        try {
            Worker writer = new Worker(() -> {
                LatchException failure = assertThrows(LatchException.class, latch::exclusiveLock);
                assertEquals(6, failure.getErrorCode());
                assertTrue(latch.trySharedLock());
                latch.unlockShared();
                return null;
            });
            writer.get(15, TimeUnit.SECONDS);
        } finally {
            latch.unlockShared();
        }
        assertTrue(latch.tryExclusiveLock());
        latch.unlockExclusive();
    }

    public void testSharedIsNotUpdate() {
        Latch latch = factory.newLatch();
        latch.sharedLock();
        assertFalse(latch.tryUpgradeUpdateLock());
        assertThrows(LatchException.class, latch::upgradeUpdateLock);
        latch.unlockShared();
    }

    public void testDeepRecursion() {
        Latch latch = factory.newLatch();
        for (int i = 0; i <= Short.MAX_VALUE; i++) latch.exclusiveLock();
        latch.unlockExclusive();
        assertTrue(latch.isLatchedExclusively());
        for (int i = 0; i < Short.MAX_VALUE; i++) latch.unlockExclusive();
        assertFalse(latch.isLatchedExclusively());
    }

    public void testTwoModeOwnership() throws Exception {
        Latch latch = factory.newReadWriteLatch();
        latch.exclusiveLock();
        try {
            new Worker(() -> {
                assertFalse(latch.isLatchedExclusively());
                assertFalse(latch.isLatchedForUpdate());
                assertFalse(latch.tryUpgradeUpdateLock());
                assertThrows(IllegalMonitorStateException.class, latch::upgradeUpdateLock);
                assertThrows(IllegalMonitorStateException.class, latch::downgradeExclusiveLock);
                assertThrows(IllegalMonitorStateException.class, latch::downgradeUpdateLock);
                return null;
            }).finish();
        } finally {
            latch.unlockExclusive();
        }
    }

    public void testInvalidDowngradeDoesNotLeakReadHold() throws Exception {
        Latch latch = factory.newReadWriteLatch();
        assertThrows(IllegalMonitorStateException.class, latch::downgradeUpdateLock);
        assertTrue(latch.tryExclusiveLock());
        latch.unlockExclusive();
    }

    public void testGrantWinsInterruptRace() throws Exception {
        var latch = (NewReadWriteUpdateLatch) factory.newLatch();
        latch.exclusiveLock();
        Worker reader = new Worker(() -> {
            latch.sharedLockInterruptibly();
            try {
                assertTrue(Thread.interrupted());
            } finally {
                latch.unlockShared();
            }
            return null;
        });
        reader.awaitQueued(latch);
        synchronized (latch) {
            latch.unlockExclusive();
            reader.thread.interrupt();
        }
        reader.finish();
        assertTrue(latch.tryExclusiveLock());
        latch.unlockExclusive();
    }

    public void testDowngradesWakeOnlyCompatibleWaiters() throws Exception {
        var latch = (NewReadWriteUpdateLatch) factory.newLatch();
        latch.exclusiveLock();
        Worker reader = new Worker(() -> {
            latch.sharedLock();
            latch.unlockShared();
            return null;
        });
        reader.awaitQueued(latch);
        Worker updater = new Worker(() -> {
            latch.updateLock();
            latch.unlockUpdate();
            return null;
        });
        updater.awaitQueued(latch);
        latch.downgradeExclusiveLock();
        reader.finish();
        assertTrue(latch.isLatchedForUpdate());
        assertFalse(updater.isDone());
        latch.downgradeUpdateLock();
        updater.finish();
        latch.unlockShared();
    }

    public void testReaderOwnership() throws Exception {
        var latch = (NewReadWriteUpdateLatch) factory.newReadWriteUpdateLatch();
        latch.sharedLock();
        new Worker(() -> {
            assertThrows(LatchException.class, latch::unlockShared);
            assertFalse(latch.tryUpgradeUpdateLock());
            return null;
        }).finish();
        assertEquals(LockMode.SHARED, latch.getMode());
        latch.unlockShared();
    }

    public void testReaderRecursionAndInterrupt() throws Exception {
        var latch = (NewReadWriteUpdateLatch) factory.newReadWriteUpdateLatch();
        latch.sharedLock();
        Worker writer = new Worker(() -> {
            assertThrows(InterruptedException.class, latch::exclusiveLockInterruptibly);
            assertFalse(Thread.currentThread().isInterrupted());
            return null;
        });
        try {
            writer.awaitQueued(latch);
            assertTrue(latch.trySharedLock());
            latch.unlockShared();
            writer.thread.interrupt();
            writer.finish();
        } finally {
            latch.unlockShared();
        }
        assertTrue(latch.tryExclusiveLock());
        latch.unlockExclusive();
    }

    public void testUpgradeAndDowngrade() {
        var latch = (NewReadWriteUpdateLatch) factory.newReadWriteUpdateLatch();
        latch.sharedLock();
        latch.updateLock();
        assertTrue(latch.tryUpgradeUpdateLock());
        latch.unlockExclusive();
        assertTrue(latch.isLatchedExclusively());
        latch.downgradeExclusiveLock();
        latch.downgradeUpdateLock();
        assertEquals(LockMode.SHARED, latch.getMode());
        latch.unlockShared();
        assertTrue(latch.tryExclusiveLock());
        latch.unlockExclusive();
    }
}
