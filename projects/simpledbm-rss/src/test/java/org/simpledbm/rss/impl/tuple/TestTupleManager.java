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
/*
 * Created on: 12-Dec-2005
 * Author: Dibyendu Majumdar
 */
package org.simpledbm.rss.impl.tuple;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertThrows;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;

import junit.framework.Test;
import junit.framework.TestSuite;
import org.simpledbm.common.api.locking.LockMode;
import org.simpledbm.common.api.platform.Platform;
import org.simpledbm.common.api.registry.ObjectRegistry;
import org.simpledbm.common.api.registry.Storable;
import org.simpledbm.common.api.tx.IsolationMode;
import org.simpledbm.common.impl.registry.ObjectRegistryImpl;
import org.simpledbm.common.util.ByteString;
import org.simpledbm.junit.BaseTestCase;
import org.simpledbm.rss.api.bm.BufferAccessBlock;
import org.simpledbm.rss.api.bm.BufferManager;
import org.simpledbm.rss.api.fsm.FreeSpaceManager;
import org.simpledbm.rss.api.latch.LatchFactory;
import org.simpledbm.rss.api.loc.Location;
import org.simpledbm.rss.api.locking.LockDuration;
import org.simpledbm.rss.api.locking.LockManager;
import org.simpledbm.rss.api.locking.LockMgrFactory;
import org.simpledbm.rss.api.locking.util.LockAdaptor;
import org.simpledbm.rss.api.pm.Page;
import org.simpledbm.rss.api.pm.PageId;
import org.simpledbm.rss.api.pm.PageManager;
import org.simpledbm.rss.api.sp.SlottedPage;
import org.simpledbm.rss.api.sp.SlottedPageManager;
import org.simpledbm.rss.api.st.StorageContainer;
import org.simpledbm.rss.api.st.StorageContainerFactory;
import org.simpledbm.rss.api.st.StorageManager;
import org.simpledbm.rss.api.tuple.TupleContainer;
import org.simpledbm.rss.api.tuple.TupleException;
import org.simpledbm.rss.api.tuple.TupleInserter;
import org.simpledbm.rss.api.tuple.TupleManager;
import org.simpledbm.rss.api.tuple.TupleScan;
import org.simpledbm.rss.api.tx.LoggableFactory;
import org.simpledbm.rss.api.tx.Transaction;
import org.simpledbm.rss.api.tx.TransactionalModuleRegistry;
import org.simpledbm.rss.api.wal.LogManager;
import org.simpledbm.rss.impl.bm.BufferManagerImpl;
import org.simpledbm.rss.impl.fsm.FreeSpaceManagerImpl;
import org.simpledbm.rss.impl.im.btree.BTreeIndexManagerImpl;
import org.simpledbm.rss.impl.im.btree.TestBTreeManager.StringKey;
import org.simpledbm.rss.impl.im.btree.TestBTreeManager.StringKeyFactory;
import org.simpledbm.rss.impl.latch.LatchFactoryImpl;
import org.simpledbm.rss.impl.locking.LockManagerFactoryImpl;
import org.simpledbm.rss.impl.locking.LockManagerImpl;
import org.simpledbm.rss.impl.locking.util.DefaultLockAdaptor;
import org.simpledbm.rss.impl.pm.PageManagerImpl;
import org.simpledbm.rss.impl.sp.SlottedPageManagerImpl;
import org.simpledbm.rss.impl.st.FileStorageContainerFactory;
import org.simpledbm.rss.impl.st.StorageManagerImpl;
import org.simpledbm.rss.impl.tuple.TupleManagerImpl.TupleSegment;
import org.simpledbm.rss.impl.tx.LoggableFactoryImpl;
import org.simpledbm.rss.impl.tx.TransactionManagerImpl;
import org.simpledbm.rss.impl.tx.TransactionalModuleRegistryImpl;
import org.simpledbm.rss.impl.wal.LogFactoryImpl;

public class TestTupleManager extends BaseTestCase {

    public TestTupleManager() {
        super();
    }

    public TestTupleManager(String arg0) {
        super(arg0);
    }

    static Properties getLogProperties() {
        Properties properties = new Properties();
        properties.setProperty("log.ctl.1", "log/control1/ctl.a");
        properties.setProperty("log.ctl.2", "log/control2/ctl.b");
        properties.setProperty("log.groups.1.path", "log/current");
        properties.setProperty("log.archive.path", "log/archive");
        properties.setProperty("log.group.files", "3");
        properties.setProperty("log.file.size", "65536");
        properties.setProperty("log.buffer.size", "65536");
        properties.setProperty("log.buffer.limit", "4");
        properties.setProperty("log.flush.interval", "30");
        properties.setProperty("storage.basePath", "testdata/TestTupleManager");
        properties.setProperty("logging.properties.file",
                "classpath:simpledbm.logging.properties");
        properties.setProperty("logging.properties.type", "log4j");
        return properties;
    }

    /**
     * Initialize the test harness. New log is created, and the test container
     * initialized for the ordered test cases.
     */
    public void testCase1() throws Exception {

        final TupleDB db = new TupleDB(platform, getLogProperties(), true);

        try {
            initialize(db);
        } finally {
            db.shutdown();
        }
    }

    static void initialize(TupleDB db) throws Exception {
        StorageContainer sc = db.storageFactory.create("dual");
        db.storageManager.register(0, sc);
        Page page = db.pageFactory.getInstance(db.pageFactory
                .getRawPageType(), new PageId(0, 0));
        db.pageFactory.store(page);
        db.trxmgr.start();
        Transaction trx = db.trxmgr.begin(IsolationMode.SERIALIZABLE);
        boolean success = false;
        try {
            db.tuplemgr.createTupleContainer(trx, "testctr.dat", 1, 20);
            success = true;
        } finally {
            if (success)
                trx.commit();
            else
                trx.abort();
        }
        db.trxmgr.checkpoint();
    }

    private TupleDB newDatabase() throws Exception {
        Properties props = getLogProperties();
        props.setProperty("storage.basePath", "testdata/TestTupleManager-" + getName());
        TupleDB db = new TupleDB(platform, props, true);
        try {
            initialize(db);
            return db;
        } catch (Exception | Error failure) {
            db.shutdown();
            throw failure;
        }
    }

    private Location insert(Transaction trx, TupleContainer container, int length) {
        TupleInserter insert = container.insert(trx, new StringTuple("sample", length));
        insert.completeInsert();
        return insert.getLocation();
    }

    public void testUpdateDeletedTuple() throws Exception {
        try (TupleDB db = newDatabase()) {
            Transaction trx = db.trxmgr.begin(IsolationMode.SERIALIZABLE);
            try {
                TupleContainer container = db.tuplemgr.getTupleContainer(trx, 1);
                Location id = insert(trx, container, 32);
                container.delete(trx, id);
                assertThrows(TupleException.class,
                        () -> container.update(trx, id, new StringTuple("larger", 16524)));
                assertThrows(TupleException.class, () -> container.read(id));
            } finally {
                trx.abort();
            }
        }
    }

    public void testSegmentedUpdateRollback() throws Exception {
        try (TupleDB db = newDatabase()) {
            Transaction trx = db.trxmgr.begin(IsolationMode.SERIALIZABLE);
            TupleContainer rows = db.tuplemgr.getTupleContainer(trx, 1);
            byte[] original = new byte[16524];
            for (int n = 0; n < original.length; n++) {
                original[n] = (byte) (n * 31);
            }
            TupleInserter insert = rows.insert(trx, new StringTuple(original));
            insert.completeInsert();
            TupleId id = (TupleId) insert.getLocation();
            byte[] before = rows.read(id);
            assertArrayEquals(original, Arrays.copyOfRange(before, 2, before.length));
            trx.commit();

            Transaction writer = db.trxmgr.begin(IsolationMode.READ_COMMITTED);
            try {
                TupleContainer container = db.tuplemgr.getTupleContainer(writer, 1);
                TupleScan scan = container.openScan(writer, true);
                assertTrue(scan.fetchNext());
                assertEquals(id, scan.getCurrentLocation());
                TupleId continuation;
                BufferAccessBlock block = db.bufmgr.fixShared(id.getPageId(), 0);
                try {
                    SlottedPage page = (SlottedPage) block.getPage();
                    TupleSegment head = (TupleSegment) page.get(id.getSlotNumber(),
                            new TupleSegment.TupleSegmentFactory());
                    continuation = new TupleId(new PageId(1, head.nextPageNumber),
                            head.nextSlotNumber);
                } finally {
                    block.unfix();
                }
                StringTuple small = new StringTuple("short", 32);
                for (TupleId invalid : new TupleId[] { continuation,
                        new TupleId(id.getPageId(), -1), new TupleId(id.getPageId(), 999) }) {
                    assertThrows(TupleException.class, () -> container.update(writer, invalid, small));
                }
                assertArrayEquals(before, scan.getCurrentTuple());
                container.update(writer, id, small);
                // The API permits padding after the serialized value.
                assertEquals("short", new StringTuple(ByteBuffer.wrap(scan.getCurrentTuple())).toString());
                container.update(writer, id, new StringTuple("grown", 26000));
                assertEquals(26002, scan.getCurrentTuple().length);
                assertFalse(scan.fetchNext());
                scan.close();
                assertEquals(LockMode.EXCLUSIVE, writer.hasLock(id));
            } finally {
                writer.abort();
            }

            Transaction reader = db.trxmgr.begin(IsolationMode.SERIALIZABLE);
            try {
                TupleScan scan = db.tuplemgr.getTupleContainer(reader, 1).openScan(reader, false);
                assertTrue(scan.fetchNext());
                assertEquals(id, scan.getCurrentLocation());
                assertArrayEquals(before, scan.getCurrentTuple());
                assertFalse(scan.fetchNext());
                scan.close();
            } finally {
                reader.abort();
            }
        }
    }

    public void testFirstSpaceCandidateDisappears() throws Exception {
        try (TupleDB db = newDatabase()) {
            Transaction setup = db.trxmgr.begin(IsolationMode.SERIALIZABLE);
            TupleContainer rows = db.tuplemgr.getTupleContainer(setup, 1);
            Location[] ids = new Location[18];
            for (int n = 0; n < ids.length; n++) {
                ids[n] = insert(setup, rows, 7000);
            }
            setup.commit();

            Transaction deleting = db.trxmgr.begin(IsolationMode.SERIALIZABLE);
            Transaction inserting = db.trxmgr.begin(IsolationMode.SERIALIZABLE);
            try {
                TupleContainer container = db.tuplemgr.getTupleContainer(deleting, 1);
                container.delete(deleting, ids[1]);
                container.delete(deleting, ids[2]);
                var beforeFirst = deleting.createSavepoint(false);
                container.delete(deleting, ids[0]);

                // Interleave rollback after the search leaves page 2. The
                // cursor can now revisit pages 3 and 4 but never page 2.
                int[] visits = { 0 };
                Transaction observed = (Transaction) Proxy.newProxyInstance(
                        Transaction.class.getClassLoader(), new Class<?>[] { Transaction.class },
                        (proxy, method, args) -> {
                            if (method.getName().equals("hasLock")) {
                                if (++visits[0] == 2) {
                                    assertEquals(ids[1], args[0]);
                                    deleting.rollback(beforeFirst);
                                }
                                assertTrue("Repeated space search", visits[0] <= 6);
                            }
                            try {
                                return method.invoke(inserting, args);
                            } catch (InvocationTargetException e) {
                                throw e.getCause();
                            }
                        });
                Location added = insert(observed,
                        db.tuplemgr.getTupleContainer(observed, 1), 4000);
                assertTrue(added.getX() >= 20);
                assertTrue(visits[0] >= 3);
                deleting.acquireLock(ids[0], LockMode.SHARED, LockDuration.MANUAL_DURATION);
                assertEquals(7002, container.read(ids[0]).length);
            } finally {
                inserting.abort();
                deleting.abort();
            }
        }
    }

    public void testUncommittedDeleteForcesExtension() throws Exception {
        try (TupleDB db = newDatabase()) {
            Transaction setup = db.trxmgr.begin(IsolationMode.SERIALIZABLE);
            TupleContainer rows = db.tuplemgr.getTupleContainer(setup, 1);
            // Pages 0 and 1 hold the header and map. Fill all 18 data pages.
            Location first = insert(setup, rows, 7000);
            for (int page = 3; page < 20; page++) {
                assertEquals(page, insert(setup, rows, 7000).getX());
            }
            setup.commit();

            Transaction deleting = db.trxmgr.begin(IsolationMode.SERIALIZABLE);
            try {
                db.tuplemgr.getTupleContainer(deleting, 1).delete(deleting, first);
                // The only candidate is still locked. On seeing it again
                // the allocator must drop the map latch before extending.
                Transaction inserting = db.trxmgr.begin(IsolationMode.SERIALIZABLE);
                try {
                    TupleContainer container = db.tuplemgr.getTupleContainer(inserting, 1);
                    Location added = insert(inserting, container, 4000);
                    assertTrue(added.getX() >= 20);
                    assertEquals(4002, container.read(added).length);
                } finally {
                    inserting.abort();
                }
            } finally {
                deleting.abort();
            }
            Transaction reader = db.trxmgr.begin(IsolationMode.SERIALIZABLE);
            try {
                TupleScan scan = db.tuplemgr.getTupleContainer(reader, 1).openScan(reader, false);
                int count = 0;
                while (scan.fetchNext()) {
                    assertEquals(7002, scan.getCurrentTuple().length);
                    count++;
                }
                scan.close();
                assertEquals(18, count);
            } finally {
                reader.abort();
            }
        }
    }

    public void testScanLocks() throws Exception {
        try (TupleDB db = newDatabase()) {
            Transaction writer = db.trxmgr.begin(IsolationMode.SERIALIZABLE);
            TupleContainer container = db.tuplemgr.getTupleContainer(writer, 1);
            Location first = insert(writer, container, 32);
            Location second = insert(writer, container, 16524);
            writer.commit();
            for (IsolationMode mode : new IsolationMode[] { IsolationMode.READ_COMMITTED,
                    IsolationMode.CURSOR_STABILITY, IsolationMode.REPEATABLE_READ,
                    IsolationMode.SERIALIZABLE }) {
                Transaction trx = db.trxmgr.begin(mode);
                try {
                    TupleContainer rows = db.tuplemgr.getTupleContainer(trx, 1);
                    TupleScan scan = rows.openScan(trx, true);
                    LockMode after = mode == IsolationMode.READ_COMMITTED
                            || mode == IsolationMode.CURSOR_STABILITY ? LockMode.NONE : LockMode.SHARED;
                    assertTrue(scan.fetchNext());
                    assertEquals(first, scan.getCurrentLocation());
                    assertEquals(mode.toString(), LockMode.UPDATE, trx.hasLock(first));
                    assertTrue(scan.fetchNext());
                    assertEquals(after, trx.hasLock(first));
                    assertEquals(LockMode.UPDATE, trx.hasLock(second));
                    assertFalse(scan.fetchNext());
                    assertEquals(after, trx.hasLock(second));
                    assertNull(scan.getCurrentLocation());
                    assertFalse(scan.fetchNext());
                    scan.close();
                    scan = rows.openScan(trx, false);
                    assertTrue(scan.fetchNext());
                    scan.close();
                    assertEquals(after, trx.hasLock(first));
                    rows.openScan(trx, false).close();
                } finally {
                    trx.abort();
                }
            }
        }
    }

    public void testOverlappingUpdateScans() throws Exception {
        try (TupleDB db = newDatabase()) {
            Transaction setup = db.trxmgr.begin(IsolationMode.SERIALIZABLE);
            Location id = insert(setup, db.tuplemgr.getTupleContainer(setup, 1), 32);
            setup.commit();
            for (IsolationMode mode : new IsolationMode[] { IsolationMode.SERIALIZABLE,
                    IsolationMode.REPEATABLE_READ, IsolationMode.CURSOR_STABILITY,
                    IsolationMode.READ_COMMITTED }) {
                for (boolean oldestFirst : new boolean[] { true, false }) {
                    Transaction trx = db.trxmgr.begin(mode);
                    try {
                        TupleScan first = db.tuplemgr.getTupleContainer(trx, 1).openScan(trx, true);
                        TupleScan second = db.tuplemgr.getTupleContainer(trx, 1).openScan(trx, true);
                        assertTrue(first.fetchNext());
                        assertTrue(second.fetchNext());
                        TupleScan third = db.tuplemgr.getTupleContainer(trx, 1).openScan(trx, true);
                        assertTrue(third.fetchNext());
                        third.close();
                        assertEquals(LockMode.UPDATE, trx.hasLock(id));
                        TupleScan leaving = oldestFirst ? first : second;
                        TupleScan remaining = oldestFirst ? second : first;
                        leaving.close();
                        leaving.close();
                        assertEquals(mode.toString(), LockMode.UPDATE, trx.hasLock(id));
                        assertEquals(34, remaining.getCurrentTuple().length);
                        assertFalse(remaining.fetchNext());
                        remaining.close();
                        boolean retain = mode == IsolationMode.SERIALIZABLE
                                || mode == IsolationMode.REPEATABLE_READ;
                        assertEquals(retain ? LockMode.SHARED : LockMode.NONE, trx.hasLock(id));
                    } finally {
                        trx.abort();
                    }
                }
            }
        }
    }

    public void testTupleAndIndexUpdateScans() throws Exception {
        try (TupleDB db = newDatabase()) {
            final short keyType = 25000;
            db.objectFactory.registerSingleton(keyType, new StringKeyFactory());
            Transaction setup = db.trxmgr.begin(IsolationMode.SERIALIZABLE);
            db.btreeMgr.createIndex(setup, "index.dat", 2, 8, keyType,
                    db.tuplemgr.getLocationFactoryType(), true);
            Location id = insert(setup, db.tuplemgr.getTupleContainer(setup, 1), 32);
            StringKey key = new StringKey("sample");
            db.btreeMgr.getIndex(setup, 2).insert(setup, key, id);
            setup.commit();

            Transaction trx = db.trxmgr.begin(IsolationMode.REPEATABLE_READ);
            try {
                TupleScan scan = db.tuplemgr.getTupleContainer(trx, 1).openScan(trx, true);
                var index = db.btreeMgr.getIndex(trx, 2).openScan(trx, key, id, true);
                try {
                    assertTrue(scan.fetchNext());
                    assertTrue(index.fetchNext());
                    assertEquals(id, index.getCurrentLocation());
                    index.close();
                    assertEquals(LockMode.UPDATE, trx.hasLock(id));
                    assertFalse(scan.fetchNext());
                    assertEquals(LockMode.SHARED, trx.hasLock(id));
                } finally {
                    index.close();
                    scan.close();
                }
            } finally {
                trx.abort();
            }
        }
    }

    public void testPriorUpdateLock() throws Exception {
        try (TupleDB db = newDatabase()) {
            Transaction setup = db.trxmgr.begin(IsolationMode.SERIALIZABLE);
            Location id = insert(setup, db.tuplemgr.getTupleContainer(setup, 1), 32);
            setup.commit();
            Transaction trx = db.trxmgr.begin(IsolationMode.SERIALIZABLE);
            try {
                trx.acquireLock(id, LockMode.UPDATE, LockDuration.COMMIT_DURATION);
                TupleScan scan = db.tuplemgr.getTupleContainer(trx, 1).openScan(trx, true);
                assertTrue(scan.fetchNext());
                scan.close();
                assertEquals(LockMode.UPDATE, trx.hasLock(id));
            } finally {
                trx.abort();
            }
        }
    }

    public void testUpdateOverSharedScan() throws Exception {
        try (TupleDB db = newDatabase()) {
            Transaction setup = db.trxmgr.begin(IsolationMode.SERIALIZABLE);
            Location id = insert(setup, db.tuplemgr.getTupleContainer(setup, 1), 32);
            setup.commit();
            Transaction trx = db.trxmgr.begin(IsolationMode.READ_COMMITTED);
            try {
                TupleContainer rows = db.tuplemgr.getTupleContainer(trx, 1);
                TupleScan reader = rows.openScan(trx, false);
                TupleScan updater = rows.openScan(trx, true);
                assertTrue(reader.fetchNext());
                assertTrue(updater.fetchNext());
                assertEquals(LockMode.UPDATE, trx.hasLock(id));
                updater.close();
                assertEquals(LockMode.SHARED, trx.hasLock(id));
                reader.close();
                assertEquals(LockMode.NONE, trx.hasLock(id));
            } finally {
                trx.abort();
            }
        }
    }

    public void testInsertWaitOnFullPage() throws Exception {
        insertAfterWait(true);
    }

    public void testInsertWaitOnOccupiedSlot() throws Exception {
        insertAfterWait(false);
    }

    private void insertAfterWait(boolean fillPage) throws Exception {
        try (TupleDB db = newDatabase()) {
            TupleId candidate = new TupleId(new PageId(1, 2), 0);
            Transaction owner = db.trxmgr.begin(IsolationMode.SERIALIZABLE);
            TupleContainer rows = db.tuplemgr.getTupleContainer(owner, 1);
            owner.acquireLock(candidate, LockMode.EXCLUSIVE, LockDuration.COMMIT_DURATION);
            CountDownLatch waiting = new CountDownLatch(1);
            ((LockManagerImpl) db.lockmgr).addLockEventListener((who, resource, mode) -> {
                if (candidate.equals(resource) && mode == LockMode.EXCLUSIVE) {
                    waiting.countDown();
                }
            });
            FutureTask<Location> worker = new FutureTask<>(() -> {
                Transaction trx = db.trxmgr.begin(IsolationMode.SERIALIZABLE);
                try {
                    TupleContainer container = db.tuplemgr.getTupleContainer(trx, 1);
                    Location added = insert(trx, container, 32);
                    assertEquals(LockMode.NONE, trx.hasLock(candidate));
                    assertEquals(LockMode.EXCLUSIVE, trx.hasLock(added));
                    assertEquals(34, container.read(added).length);
                    return added;
                } finally {
                    trx.abort();
                }
            });
            new Thread(worker, "waiting-inserter").start();
            boolean committed = false;
            Location added;
            try {
                assertTrue(waiting.await(10, TimeUnit.SECONDS));
                // Hold the advanced cursor out of the pool so the owner
                // searches from the beginning and takes the disputed slot.
                var advanced = db.spacemgr.getPooledSpaceCursor(1);
                try {
                    TupleManagerImpl manager = (TupleManagerImpl) db.tuplemgr;
                    int length = fillPage ? manager.getPageSpace() - manager.getPageSlotOverhead()
                            - new TupleSegment().overhead() - 2 : 32;
                    assertEquals(candidate, insert(owner, rows, length));
                } finally {
                    db.spacemgr.releaseSpaceCursor(advanced);
                }
                owner.commit();
                committed = true;
            } finally {
                if (!committed) owner.abort();
                ((LockManagerImpl) db.lockmgr).clearLockEventListeners();
                added = worker.get(15, TimeUnit.SECONDS);
            }
            assertEquals(!fillPage, candidate.getX() == added.getX());
            assertFalse(candidate.equals(added));
        }
    }

    // Release the writer only once the scanner queues for this row.
    private FutureTask<Void> finishOnScanWait(TupleDB db, Transaction writer,
            Location id, boolean commit) {
        CountDownLatch waiting = new CountDownLatch(1);
        ((LockManagerImpl) db.lockmgr).addLockEventListener((owner, resource, mode) -> {
            if (id.equals(resource) && mode == LockMode.SHARED) {
                waiting.countDown();
            }
        });
        FutureTask<Void> task = new FutureTask<>(() -> {
            if (!waiting.await(10, TimeUnit.SECONDS)) {
                writer.abort();
                fail("Scanner did not wait for " + id);
            }
            if (commit) {
                writer.commit();
            } else {
                writer.abort();
            }
            return null;
        });
        new Thread(task, "tuple-writer").start();
        return task;
    }

    public void testScanWaitsForDelete() throws Exception {
        try (TupleDB db = newDatabase()) {
            Transaction setup = db.trxmgr.begin(IsolationMode.SERIALIZABLE);
            TupleContainer container = db.tuplemgr.getTupleContainer(setup, 1);
            Location first = insert(setup, container, 32);
            Location second = insert(setup, container, 32);
            setup.commit();
            for (boolean commit : new boolean[] { false, true }) {
                Transaction writer = db.trxmgr.begin(IsolationMode.SERIALIZABLE);
                db.tuplemgr.getTupleContainer(writer, 1).delete(writer, first);
                Transaction reader = db.trxmgr.begin(IsolationMode.READ_COMMITTED);
                TupleScan scan = db.tuplemgr.getTupleContainer(reader, 1).openScan(reader, false);
                FutureTask<Void> task = finishOnScanWait(db, writer, first, commit);
                try {
                    assertTrue(scan.fetchNext());
                    task.get(15, TimeUnit.SECONDS);
                    if (!commit) {
                        assertEquals(first, scan.getCurrentLocation());
                        assertTrue(scan.fetchNext());
                    }
                    assertEquals(second, scan.getCurrentLocation());
                    assertEquals(LockMode.NONE, reader.hasLock(first));
                    assertFalse(scan.fetchNext());
                } finally {
                    scan.close();
                    reader.abort();
                    ((LockManagerImpl) db.lockmgr).clearLockEventListeners();
                }
            }
        }
    }

    public void testCase2() throws Exception {

        final TupleDB db = new TupleDB(platform, getLogProperties(), false);

        try {
            db.trxmgr.start();
            Transaction trx = db.trxmgr.begin(IsolationMode.SERIALIZABLE);
            TupleContainer tcont = db.tuplemgr.getTupleContainer(trx, 1);
            StringTuple t = new StringTuple();
            t.parseString("hello", 16524);
            TupleInserter inserter = tcont.insert(trx, t);
            Location location = inserter.getLocation();
            inserter.completeInsert();
            trx.commit();
            trx = db.trxmgr.begin(IsolationMode.SERIALIZABLE);
            tcont = db.tuplemgr.getTupleContainer(trx, 1);
            byte[] data = tcont.read(location);
            assertEquals(data.length, 16526);
            ByteBuffer bb = ByteBuffer.wrap(data);
            t = new StringTuple(bb);
            assertTrue(t.toString().equals("hello"));
            tcont.delete(trx, location);
            trx.abort();
            t = new StringTuple();
            t.parseString("updated hello", 18000);
            trx = db.trxmgr.begin(IsolationMode.SERIALIZABLE);
            tcont = db.tuplemgr.getTupleContainer(trx, 1);
            data = tcont.read(location);
            assertEquals(data.length, 16526);
            tcont.update(trx, location, t);
            data = tcont.read(location);
            bb = ByteBuffer.wrap(data);
            t = new StringTuple(bb);
            trx.commit();
            assertEquals(t.getStoredLength(), 18002);
            assertTrue(t.toString().equals("updated hello"));
        } finally {
            db.shutdown();
        }

    }

    public void testCase3() throws Exception {

        final TupleDB db = new TupleDB(platform, getLogProperties(), false);

        try {
            db.trxmgr.start();

            TupleContainer tcont = null;
            /*
             * First insert a few rows.
             */
            int[] tlens = new int[] { 18000, 15, 95, 138, 516, 1700, 4500,
                    13000 };
            for (int i = 1; i < tlens.length; i++) {
                Transaction trx = db.trxmgr.begin(IsolationMode.SERIALIZABLE);
                tcont = db.tuplemgr.getTupleContainer(trx, 1);
                StringTuple t = new StringTuple();
                t.parseString("rec" + i, tlens[i]);
                TupleInserter inserter = tcont.insert(trx, t);
                inserter.getLocation();
                inserter.completeInsert();
                trx.commit();
            }

            Transaction trx = db.trxmgr.begin(IsolationMode.SERIALIZABLE);
            tcont = db.tuplemgr.getTupleContainer(trx, 1);
            TupleScan scan = tcont.openScan(trx, false);
            int i = 0;
            while (scan.fetchNext()) {
                byte[] data = scan.getCurrentTuple();
                System.err.println("len=" + data.length);
                assertEquals(tlens[i] + 2, data.length);
                ByteBuffer bb = ByteBuffer.wrap(data);
                StringTuple t = new StringTuple(bb);
                System.err.println("Location=" + scan.getCurrentLocation()
                        + ", tupleData=[" + t.toString() + "]");
                i++;
            }
            assertEquals(i + 1, ((TransactionManagerImpl.TransactionImpl) trx)
                    .countLocks());
            trx.commit();
        } finally {
            db.shutdown();
        }
    }

    void doTestCase4(final boolean commit) throws Exception {
        try (TupleDB db = new TupleDB(platform, getLogProperties(), false)) {
            db.trxmgr.start();
            Transaction writer = db.trxmgr.begin(IsolationMode.SERIALIZABLE);
            Location id = insert(writer, db.tuplemgr.getTupleContainer(writer, 1), 10000);
            int[] tlens;
            if (commit) {
                tlens = new int[] { 18000, 15, 95, 138, 516, 1700, 4500, 13000,
                        10000 };
            } else {
                tlens = new int[] { 18000, 15, 95, 138, 516, 1700, 4500, 13000 };
            }
            Transaction trx = db.trxmgr.begin(IsolationMode.READ_COMMITTED);
            TupleContainer tcont = db.tuplemgr.getTupleContainer(trx, 1);
            TupleScan scan = tcont.openScan(trx, false);

            FutureTask<Void> task = finishOnScanWait(db, writer, id, commit);

            int i = 0;
            while (scan.fetchNext()) {
                byte[] data = scan.getCurrentTuple();
                System.err.println("len=" + data.length);
                assertEquals(tlens[i] + 2, data.length);
                ByteBuffer bb = ByteBuffer.wrap(data);
                StringTuple t = new StringTuple(bb);
                System.err.println("Location=" + scan.getCurrentLocation()
                        + ", tupleData=[" + t.toString() + "]");
                i++;
            }
            task.get(15, TimeUnit.SECONDS);
            assertEquals(tlens.length, i);
            scan.close();
            assertEquals(1, ((TransactionManagerImpl.TransactionImpl) trx)
                    .countLocks());
            trx.commit();
        }
    }

    public void testCase4() throws Exception {
        doTestCase4(false);
    }

    public void testCase5() throws Exception {
        doTestCase4(true);
    }

    public void doTestUndoUpdate() throws Exception {
        final TupleDB db = new TupleDB(platform, getLogProperties(), false);

        try {
            db.trxmgr.start();
            Transaction trx = db.trxmgr.begin(IsolationMode.SERIALIZABLE);
            TupleContainer tcont = db.tuplemgr.getTupleContainer(trx, 1);
            TupleScan scan = tcont.openScan(trx, true);
            int i = 0;
            ArrayList<Integer> lens = new ArrayList<Integer>();
            ArrayList<Integer> newLens = new ArrayList<Integer>();
            while (scan.fetchNext()) {
                byte[] data = scan.getCurrentTuple();
                System.err.println("len=" + data.length);
                lens.add(data.length);
                if (data.length < 100) {
                    Location location = scan.getCurrentLocation();
                    StringTuple t = new StringTuple();
                    t.parseString("updating tuple " + location.toString(),
                            16524);
                    tcont.update(trx, location, t);
                    newLens.add(16524 + 2);
                } else {
                    newLens.add(data.length);
                }
            }
            scan.close();

            scan = tcont.openScan(trx, true);
            i = 0;
            while (scan.fetchNext()) {
                byte[] data = scan.getCurrentTuple();
                System.err.println("len=" + data.length);
                assertEquals(new Integer(data.length), newLens.get(i));
                i++;
            }
            scan.close();
            trx.abort();

            trx = db.trxmgr.begin(IsolationMode.SERIALIZABLE);
            tcont = db.tuplemgr.getTupleContainer(trx, 1);
            scan = tcont.openScan(trx, false);
            i = 0;
            while (scan.fetchNext()) {
                byte[] data = scan.getCurrentTuple();
                System.err.println("len=" + data.length);
                assertEquals(new Integer(data.length), lens.get(i));
                i++;
            }
            scan.close();
            trx.commit();
        } finally {
            db.shutdown();
        }
    }

    public void testCase6() throws Exception {
        doTestUndoUpdate();
    }

    /**
     * This test opens an UPDATE scan and deletes tuples that exceed 100 bytes.
     * It then does another scan to verify that the transaction does not see the
     * deleted tuples. The transaction is committed and another scan is
     * performed to verify. 20 new tuples are added, increasing in size. This is
     * meant to exercise the reclaiming of deleted tuples, as well as trigger a
     * container extension. Transaction is committed and a scan performed to
     * verify the data.
     */
    public void doTestDeleteInsertScan() throws Exception {
        final TupleDB db = new TupleDB(platform, getLogProperties(), false);

        try {
            db.trxmgr.start();
            Transaction trx = db.trxmgr.begin(IsolationMode.SERIALIZABLE);
            TupleContainer tcont = db.tuplemgr.getTupleContainer(trx, 1);
            TupleScan scan = tcont.openScan(trx, true);
            int n_total = 0;
            int n_deleted = 0;
            ArrayList<Integer> lens = new ArrayList<Integer>();
            HashMap<Location, Integer> map = new HashMap<Location, Integer>();
            while (scan.fetchNext()) {
                byte[] data = scan.getCurrentTuple();
                Location location = scan.getCurrentLocation();
                System.err.println("len=" + data.length);
                if (data.length > 100) {
                    tcont.delete(trx, location);
                    System.err.println("Deleted tuple at location " + location);
                    n_deleted++;
                } else {
                    lens.add(data.length);
                    map.put(location, data.length);
                }
                n_total++;
            }
            scan.close();

            System.err.println("Map = " + map);

            scan = tcont.openScan(trx, false);
            int j = 0;
            while (scan.fetchNext()) {
                Location location = scan.getCurrentLocation();
                System.err.println("After delete: Location " + location);
                assertTrue(map.get(location) != null);
                j++;
            }
            scan.close();
            trx.commit();
            assertEquals(j, n_total - n_deleted);

            trx = db.trxmgr.begin(IsolationMode.SERIALIZABLE);
            tcont = db.tuplemgr.getTupleContainer(trx, 1);
            scan = tcont.openScan(trx, false);
            int i = 0;
            while (scan.fetchNext()) {
                byte[] data = scan.getCurrentTuple();
                Location location = scan.getCurrentLocation();
                System.err.println("len=" + data.length);
                assertTrue(map.get(location) != null);
                assertEquals(new Integer(data.length), lens.get(i));
                i++;
            }
            scan.close();
            trx.commit();
            assertEquals(i, n_total - n_deleted);

            n_total -= n_deleted;

            trx = db.trxmgr.begin(IsolationMode.SERIALIZABLE);
            tcont = db.tuplemgr.getTupleContainer(trx, 1);
            int len = 100;
            for (i = 0; i < 20; i++) {
                StringTuple t = new StringTuple();
                t.parseString("hello " + i, len);
                TupleInserter inserter = tcont.insert(trx, t);
                Location location = inserter.getLocation();
                map.put(location, len + 2);
                System.err.println("Tuple [" + t.toString() + "] of length "
                        + len + " inserted at location " + location);
                inserter.completeInsert();
                n_total++;
                len += 1000;
            }
            trx.commit();

            trx = db.trxmgr.begin(IsolationMode.SERIALIZABLE);
            tcont = db.tuplemgr.getTupleContainer(trx, 1);
            scan = tcont.openScan(trx, false);
            i = 0;
            while (scan.fetchNext()) {
                byte[] data = scan.getCurrentTuple();
                Location location = scan.getCurrentLocation();
                System.err.println("Tuple " + location + ", length="
                        + data.length);
                assertTrue(map.get(location) != null);
                i++;
            }
            scan.close();
            trx.commit();
            assertEquals(i, n_total);
        } finally {
            db.shutdown();
        }
    }

    public void testCase7() throws Exception {
        doTestDeleteInsertScan();
    }

    public static final class StringTuple implements Storable {

        private ByteString string;

        public StringTuple(String string) {
            byte data[] = new byte[16524];
            Arrays.fill(data, (byte) ' ');
            byte[] srcdata = string.getBytes();
            System.arraycopy(srcdata, 0, data, 0, srcdata.length);
            this.string = new ByteString(data);
        }

        public StringTuple(String string, int padLength) {
            byte data[] = new byte[padLength];
            Arrays.fill(data, (byte) ' ');
            byte[] srcdata = string.getBytes();
            System.arraycopy(srcdata, 0, data, 0, srcdata.length);
            this.string = new ByteString(data);
        }

        public StringTuple(byte[] bytes) {
            string = new ByteString(bytes);
        }

        public StringTuple(ByteBuffer bb) {
            string = new ByteString(bb);
        }

        public StringTuple() {
            string = new ByteString("");
        }

        public void setString(String s) {
            parseString(s);
        }

        public void setBytes(byte[] bytes) {
            string = new ByteString(bytes);
        }

        @Override
        public String toString() {
            return string.toString().trim();
        }

        public void parseString(String string) {
            byte data[] = new byte[16524];
            Arrays.fill(data, (byte) ' ');
            byte[] srcdata = string.getBytes();
            System.arraycopy(srcdata, 0, data, 0, srcdata.length);
            this.string = new ByteString(data);
        }

        public void parseString(String string, int padLength) {
            byte data[] = new byte[padLength];
            Arrays.fill(data, (byte) ' ');
            byte[] srcdata = string.getBytes();
            System.arraycopy(srcdata, 0, data, 0, srcdata.length);
            this.string = new ByteString(data);
        }

        public int getStoredLength() {
            return string.getStoredLength();
        }

        public void store(ByteBuffer bb) {
            string.store(bb);
        }
    }

    public static class TupleDB implements AutoCloseable {
        final Platform platform;
        final LogFactoryImpl logFactory;
        final ObjectRegistry objectFactory;
        final StorageContainerFactory storageFactory;
        final StorageManager storageManager;
        final LatchFactory latchFactory;
        final PageManager pageFactory;
        final SlottedPageManager spmgr;
        final LockMgrFactory lockmgrFactory;
        final LockManager lockmgr;
        final LogManager logmgr;
        final BufferManager bufmgr;
        final LoggableFactory loggableFactory;
        final TransactionalModuleRegistry moduleRegistry;
        final TransactionManagerImpl trxmgr;
        final FreeSpaceManager spacemgr;
        final BTreeIndexManagerImpl btreeMgr;
        final TupleManager tuplemgr;

        public TupleDB(Platform platform, Properties props, boolean create) throws Exception {
            this(platform, props, create, false);
        }

        TupleDB(Platform platform, Properties props, boolean create, boolean manualWrites) throws Exception {
            this.platform = platform;
            storageFactory = new FileStorageContainerFactory(platform, props);
            logFactory = new LogFactoryImpl(platform, storageFactory, props);
            if (create) {
                logFactory.createLog();
            }
            LockAdaptor lockAdaptor = new DefaultLockAdaptor(platform, props);
            objectFactory = new ObjectRegistryImpl(platform, props);
            storageManager = new StorageManagerImpl(platform, props);
            latchFactory = new LatchFactoryImpl(platform, props);
            pageFactory = new PageManagerImpl(platform, objectFactory,
                    storageManager, latchFactory, props);
            spmgr = new SlottedPageManagerImpl(platform, objectFactory,
                    pageFactory, props);
            lockmgrFactory = new LockManagerFactoryImpl(platform, props);
            lockmgr = lockmgrFactory.create(latchFactory, props);
            logmgr = logFactory.getLog();
            logmgr.start();
            bufmgr = new BufferManagerImpl(platform, logmgr, pageFactory, manualWrites ? 32 : 5, 11);
            if (!manualWrites) {
                bufmgr.start();
            }
            loggableFactory = new LoggableFactoryImpl(platform, objectFactory,
                    props);
            moduleRegistry = new TransactionalModuleRegistryImpl(platform,
                    props);
            trxmgr = new TransactionManagerImpl(platform, logmgr,
                    storageFactory, storageManager, bufmgr, lockmgr,
                    loggableFactory, latchFactory, objectFactory,
                    moduleRegistry, props);
            if (manualWrites) {
                trxmgr.setCheckpointInterval(Integer.MAX_VALUE);
            }
            spacemgr = new FreeSpaceManagerImpl(platform, objectFactory,
                    pageFactory, logmgr, bufmgr, storageManager,
                    storageFactory, loggableFactory, trxmgr, moduleRegistry,
                    props);
            btreeMgr = new BTreeIndexManagerImpl(platform, objectFactory,
                    loggableFactory, spacemgr, bufmgr, spmgr, moduleRegistry,
                    lockAdaptor, props);
            tuplemgr = new TupleManagerImpl(platform, objectFactory,
                    loggableFactory, spacemgr, bufmgr, spmgr, moduleRegistry,
                    pageFactory, lockAdaptor, props);
        }

        public void close() {
            shutdown();
        }

        public void shutdown() {
            trxmgr.shutdown();
            bufmgr.shutdown();
            logmgr.shutdown();
            storageManager.shutdown();
        }
    }

    public static Test suite() {
        TestSuite suite = new TestSuite();
        suite.addTest(new TestTupleManager("testCase1"));
        suite.addTest(new TestTupleManager("testCase2"));
        suite.addTest(new TestTupleManager("testCase3"));
        suite.addTest(new TestTupleManager("testCase4"));
        suite.addTest(new TestTupleManager("testCase5"));
        suite.addTest(new TestTupleManager("testCase6"));
        suite.addTest(new TestTupleManager("testCase7"));
        suite.addTest(new TestTupleManager("testUpdateDeletedTuple"));
        suite.addTest(new TestTupleManager("testScanLocks"));
        suite.addTest(new TestTupleManager("testScanWaitsForDelete"));
        suite.addTest(new TestTupleManager("testSegmentedUpdateRollback"));
        suite.addTest(new TestTupleManager("testUncommittedDeleteForcesExtension"));
        suite.addTest(new TestTupleManager("testOverlappingUpdateScans"));
        suite.addTest(new TestTupleManager("testPriorUpdateLock"));
        suite.addTest(new TestTupleManager("testUpdateOverSharedScan"));
        suite.addTest(new TestTupleManager("testInsertWaitOnFullPage"));
        suite.addTest(new TestTupleManager("testInsertWaitOnOccupiedSlot"));
        suite.addTest(new TestTupleManager("testFirstSpaceCandidateDisappears"));
        suite.addTest(new TestTupleManager("testTupleAndIndexUpdateScans"));
        return suite;
    }

}
