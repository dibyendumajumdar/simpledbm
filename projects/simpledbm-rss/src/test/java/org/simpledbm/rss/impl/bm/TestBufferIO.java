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
package org.simpledbm.rss.impl.bm;

import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;

import org.simpledbm.common.api.info.LongStatistic;
import org.simpledbm.junit.BaseTestCase;
import org.simpledbm.rss.api.bm.BufferAccessBlock;
import org.simpledbm.rss.api.latch.Latch;
import org.simpledbm.rss.api.latch.LatchFactory;
import org.simpledbm.rss.api.pm.Page;
import org.simpledbm.rss.api.pm.PageId;
import org.simpledbm.rss.api.pm.PageManager;
import org.simpledbm.rss.api.wal.LogManager;
import org.simpledbm.rss.api.wal.Lsn;
import org.simpledbm.rss.impl.latch.LatchFactoryImpl;

import static org.junit.Assert.assertThrows;

/** Exercise the WAL barrier and page I/O independently of the storage implementation. */
public class TestBufferIO extends BaseTestCase implements PageManager {
    private static final PageId FIRST = new PageId(1, 0);
    private static final PageId SECOND = new PageId(2, 0);
    private static final Lsn BEFORE = new Lsn(1, 10);
    private static final Lsn UPDATE = new Lsn(1, 20);
    private final List<String> operations = new ArrayList<>();
    private final RuntimeException failure = new IllegalStateException("Injected failure");
    private String failAt;
    private Lsn maxLsn = BEFORE;
    private BufferManagerImpl pool;
    private LatchFactory latches;
    private BufferAccessBlock reader;
    private boolean pinDuringWrite;
    private Runnable onStore;

    @Override
    protected void setUp() throws Exception {
        super.setUp();
        latches = new LatchFactoryImpl(platform, new Properties());
        createPool(1);
    }

    private void createPool(int size) {
        LogManager wal = (LogManager) Proxy.newProxyInstance(LogManager.class.getClassLoader(),
                new Class<?>[] {LogManager.class}, (proxy, method, args) -> {
                    switch (method.getName()) {
                    case "getMaxLsn":
                        checkFailure("max");
                        return maxLsn;
                    case "flush":
                        assertEquals(UPDATE, args[0]);
                        operations.add("flush");
                        checkFailure("flush");
                        return null;
                    default:
                        throw new AssertionError(method);
                    }
                });
        pool = new BufferManagerImpl(platform, wal, this, size, 0);
    }

    private void checkFailure(String operation) {
        if (operation.equals(failAt)) {
            failAt = null;
            throw failure;
        }
    }

    public Page getInstance(int type, PageId id) {
        checkFailure("create");
        return new TestBufferManager.MyPage(this, type, id);
    }

    public Page retrieve(PageId id) {
        checkFailure("read");
        return getInstance(getRawPageType(), id);
    }

    public void store(Page page) {
        assertEquals(FIRST, page.getPageId());
        assertEquals(UPDATE, page.getPageLsn());
        operations.add("store");
        if (onStore != null) {
            onStore.run();
        }
        checkFailure("store");
        if (pinDuringWrite) {
            reader = pool.fixShared(FIRST, 0);
        }
    }

    public int getPageSize() { return 8192; }
    public int getUsablePageSize() { return getPageSize() - Long.BYTES; }
    public int getRawPageType() { return TestBufferManager.TYPE_MYPAGE; }
    public LatchFactory getLatchFactory() { return latches; }

    private BufferAccessBlock create(PageId id) {
        return pool.fixExclusive(id, true, getRawPageType(), 0);
    }

    private long dirtyCount() {
        return ((LongStatistic) platform.getInfoManager().getStatistic("bufmgr.dirtyBuffers")).get();
    }

    private BufferManagerImpl.BufferControlBlock dirtyPage() {
        BufferAccessBlock handle = create(FIRST);
        handle.setDirty(UPDATE);
        handle.unfix();
        return ((BufferManagerImpl.BufferAccessBlockImpl) handle).bcb;
    }

    public void testFailedFlushRetainsDirtyPage() {
        dirtyPage();
        failAt = "flush";
        assertSame(failure, assertThrows(IllegalStateException.class, pool::writeBuffers));
        assertEquals(List.of("flush"), operations);
        assertEquals(BEFORE, pool.getDirtyPages()[0].getRecoveryLsn());
        assertEquals(1, dirtyCount());
        pool.writeBuffers();
        assertEquals(List.of("flush", "flush", "store"), operations);
        assertEquals(0, pool.getDirtyPages().length);
        assertEquals(0, dirtyCount());
    }

    public void testFailedStoreCanRetry() {
        dirtyPage();
        failAt = "store";
        assertSame(failure, assertThrows(IllegalStateException.class, pool::writeBuffers));
        assertEquals(1, dirtyCount());
        pool.writeBuffers();
        assertEquals(List.of("flush", "store", "flush", "store"), operations);
        assertEquals(0, dirtyCount());
    }

    public void testFailedEvictionCanRetry() {
        var victim = dirtyPage();
        failAt = "store";
        assertSame(failure, assertThrows(IllegalStateException.class, () -> create(SECOND)));
        assertFalse(victim.isBeingWritten());
        assertEquals(BEFORE, pool.getDirtyPages()[0].getRecoveryLsn());
        create(SECOND).unfix();
        assertEquals(List.of("flush", "store", "flush", "store"), operations);
    }

    public void testFailedCreationReturnsFrame() {
        failAt = "create";
        assertSame(failure, assertThrows(IllegalStateException.class, () -> create(FIRST)));
        create(SECOND).unfix();
        create(FIRST).unfix();
    }

    public void testFailedReadCanRetry() {
        failAt = "read";
        assertSame(failure, assertThrows(IllegalStateException.class, () -> pool.fixShared(FIRST, 0)));
        pool.fixShared(FIRST, 0).unfix();
    }

    public void testFailedRecoveryLsnReleasesPin() {
        pool.fixShared(FIRST, 0).unfix();
        failAt = "max";
        assertSame(failure, assertThrows(IllegalStateException.class, () -> pool.fixForUpdate(FIRST, 0)));
        create(SECOND).unfix();
    }

    public void testFailedRecoveryLsnOnNewPage() {
        failAt = "max";
        assertSame(failure, assertThrows(IllegalStateException.class, () -> create(FIRST)));
        create(SECOND).unfix();
    }

    public void testFailedPageLatchReleasesPin() {
        LatchFactory normal = latches;
        latches = new LatchFactory() {
            public Latch newReadWriteLatch() { return normal.newReadWriteLatch(); }
            public Latch newReadWriteUpdateLatch() {
                return (Latch) Proxy.newProxyInstance(Latch.class.getClassLoader(),
                        new Class<?>[] {Latch.class}, (proxy, method, args) -> {
                            assertEquals("exclusiveLock", method.getName());
                            throw failure;
                        });
            }
        };
        assertSame(failure, assertThrows(IllegalStateException.class, () -> create(FIRST)));
        latches = normal;
        create(SECOND).unfix();
    }

    public void testCleanFixDoesNotRetainOldRecoveryLsn() {
        create(FIRST).unfix();
        assertEquals(0, pool.getDirtyPages().length);
        maxLsn = new Lsn(1, 15);
        BufferAccessBlock handle = pool.fixForUpdate(FIRST, 0);
        handle.upgradeUpdateLatch();
        handle.setDirty(UPDATE);
        handle.unfix();
        assertEquals(maxLsn, pool.getDirtyPages()[0].getRecoveryLsn());
    }

    public void testShutdownDrainsScheduledWrite() throws Exception {
        CountDownLatch writing = new CountDownLatch(1);
        CountDownLatch finish = new CountDownLatch(1);
        onStore = () -> {
            writing.countDown();
            try {
                assertTrue(finish.await(10, TimeUnit.SECONDS));
            } catch (InterruptedException e) {
                throw new AssertionError(e);
            }
        };
        dirtyPage();
        pool.setBufferWriterSleepInterval(10);
        pool.start();
        FutureTask<Void> shutdown = new FutureTask<>(pool::shutdown, null);
        Thread closer = new Thread(shutdown);
        try {
            assertTrue(writing.await(5, TimeUnit.SECONDS));
            closer.start();
            // The closer must wait for the active writer before returning.
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (!shutdown.isDone() && (!pool.stop || closer.getState() != Thread.State.BLOCKED)
                    && System.nanoTime() < deadline) {
                Thread.yield();
            }
            assertTrue(pool.stop);
            assertFalse(shutdown.isDone());
            assertEquals(Thread.State.BLOCKED, closer.getState());
        } finally {
            finish.countDown();
        }
        shutdown.get(5, TimeUnit.SECONDS);
        assertEquals(0, dirtyCount());
        assertEquals(List.of("flush", "store"), operations);
    }

    public void testPinnedDirtyPageVisibleToCheckpoint() {
        BufferAccessBlock handle = create(FIRST);
        try {
            handle.setDirty(UPDATE);
            assertEquals(1, pool.getDirtyPages().length);
            assertEquals(BEFORE, pool.getDirtyPages()[0].getRecoveryLsn());
            pool.writeBuffers();
            assertTrue(operations.isEmpty());
        } finally {
            handle.unfix();
        }
        pool.writeBuffers();
        assertEquals(List.of("flush", "store"), operations);
    }

    public void testReaderPinsVictimDuringEviction() {
        createPool(2);
        dirtyPage();
        create(SECOND).unfix();
        pinDuringWrite = true;
        create(new PageId(2, 1)).unfix();
        try {
            assertEquals(UPDATE, reader.getPage().getPageLsn());
            assertEquals(0, pool.getDirtyPages().length);
        } finally {
            reader.unfix();
        }
        pool.writeBuffers();
        assertEquals(List.of("flush", "store"), operations);
        assertEquals(0, dirtyCount());
    }

    public void testInvalidationDiscardsDirtyPage() {
        dirtyPage();
        pool.invalidateContainer(1);
        assertEquals(0, dirtyCount());
        create(SECOND).unfix();
        assertTrue(operations.isEmpty());
    }
}
