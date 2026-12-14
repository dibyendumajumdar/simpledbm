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
package org.simpledbm.rss.impl.fsm;

import static org.junit.Assert.assertThrows;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.Properties;

import junit.framework.Test;
import junit.framework.TestSuite;
import org.simpledbm.common.api.exception.SimpleDBMException;
import org.simpledbm.common.api.platform.Platform;
import org.simpledbm.common.impl.platform.PlatformImpl;
import org.simpledbm.rss.api.fsm.FreeSpaceCursor;
import org.simpledbm.rss.api.tx.BaseTransactionalModule;
import org.simpledbm.rss.api.tx.Loggable;
import org.simpledbm.rss.api.tx.Redoable;
import org.simpledbm.rss.api.wal.Lsn;
import org.simpledbm.common.api.registry.ObjectRegistry;
import org.simpledbm.common.api.tx.IsolationMode;
import org.simpledbm.common.impl.registry.ObjectRegistryImpl;
import org.simpledbm.junit.BaseTestCase;
import org.simpledbm.rss.api.fsm.FreeSpaceChecker;
import org.simpledbm.rss.api.fsm.FreeSpaceManagerException;
import org.simpledbm.rss.api.fsm.FreeSpaceScan;
import org.simpledbm.rss.api.latch.LatchFactory;
import org.simpledbm.rss.api.locking.LockManager;
import org.simpledbm.rss.api.locking.LockMgrFactory;
import org.simpledbm.rss.api.pm.Page;
import org.simpledbm.rss.api.pm.PageId;
import org.simpledbm.rss.api.pm.PageManager;
import org.simpledbm.rss.api.st.StorageContainer;
import org.simpledbm.rss.api.st.StorageContainerFactory;
import org.simpledbm.rss.api.st.StorageManager;
import org.simpledbm.rss.api.tx.LoggableFactory;
import org.simpledbm.rss.api.tx.Savepoint;
import org.simpledbm.rss.api.tx.Transaction;
import org.simpledbm.rss.api.tx.TransactionManager;
import org.simpledbm.rss.api.tx.TransactionalModuleRegistry;
import org.simpledbm.rss.api.wal.LogManager;
import org.simpledbm.rss.impl.bm.BufferManagerImpl;
import org.simpledbm.rss.impl.fsm.FreeSpaceManagerImpl.SpaceCursorImpl;
import org.simpledbm.rss.impl.latch.LatchFactoryImpl;
import org.simpledbm.rss.impl.locking.LockManagerFactoryImpl;
import org.simpledbm.rss.impl.pm.PageManagerImpl;
import org.simpledbm.rss.impl.st.FileStorageContainerFactory;
import org.simpledbm.rss.impl.st.StorageManagerImpl;
import org.simpledbm.rss.impl.tx.LoggableFactoryImpl;
import org.simpledbm.rss.impl.tx.TransactionManagerImpl;
import org.simpledbm.rss.impl.tx.TransactionalModuleRegistryImpl;
import org.simpledbm.rss.impl.wal.LogFactoryImpl;

public class TestFreeSpaceManager extends BaseTestCase {

    public TestFreeSpaceManager(String arg0) {
        super(arg0);
    }

    public void testOneBitSpaceMapPage() throws Exception {

        MyDB db = new MyDB(platform, true);

        try {
            FreeSpaceManagerImpl.OneBitSpaceMapPage onebitsmp = (FreeSpaceManagerImpl.OneBitSpaceMapPage) db.pageFactory
                    .getInstance(FreeSpaceManagerImpl.TYPE_ONEBITSPACEMAPPAGE,
                            new PageId(1, 0));
            onebitsmp.setFirstPageNumber(0);
            assertThrows(FreeSpaceManagerException.class, () -> onebitsmp.setSpaceBits(0, 2));
            assertEquals(onebitsmp.getCount(), 65328);
            for (int i = 0; i < onebitsmp.getCount(); i++) {
                assertTrue(onebitsmp.getSpaceBits(i) == 0);
            }
            onebitsmp.setSpaceBits(0, 1);
            onebitsmp.setSpaceBits(onebitsmp.getLastPageNumber(), 1);
            try {
                onebitsmp.setSpaceBits(onebitsmp.getCount(), 1);
                fail();
            } catch (FreeSpaceManagerException e) {
            }
            assertTrue(onebitsmp.getSpaceBits(0) == 1);
            assertTrue(onebitsmp.getSpaceBits(onebitsmp.getLastPageNumber()) == 1);
            for (int i = 1; i < onebitsmp.getLastPageNumber(); i++) {
                assertTrue(onebitsmp.getSpaceBits(i) == 0);
            }

            FreeSpaceManagerImpl.TwoBitSpaceMapPage twobitsmp = (FreeSpaceManagerImpl.TwoBitSpaceMapPage) db.pageFactory
                    .getInstance(FreeSpaceManagerImpl.TYPE_TWOBITSPACEMAPPAGE,
                            new PageId(1, 0));
            twobitsmp.setFirstPageNumber(0);
            assertThrows(FreeSpaceManagerException.class, () -> twobitsmp.setSpaceBits(2, 4));
            for (int i = 0; i < twobitsmp.getCount(); i++) {
                assertTrue(twobitsmp.getSpaceBits(i) == 0);
            }
            twobitsmp.setSpaceBits(0, 2);
            twobitsmp.setSpaceBits(twobitsmp.getLastPageNumber(), 3);
            try {
                twobitsmp.setSpaceBits(twobitsmp.getCount(), 1);
                fail();
            } catch (FreeSpaceManagerException e) {
            }
            assertTrue(twobitsmp.getSpaceBits(0) == 2);
            assertTrue(twobitsmp.getSpaceBits(twobitsmp.getLastPageNumber()) == 3);
            for (int i = 1; i < twobitsmp.getLastPageNumber(); i++) {
                assertTrue(twobitsmp.getSpaceBits(i) == 0);
            }

            assertEquals(twobitsmp.getCount(), 32664);
        } finally {
            db.shutdown();
        }
    }

    public void doCreateContainer(boolean commit) throws Exception {

        FreeSpaceManagerImpl.SpaceMapPageImpl.TESTING = true;

        MyDB db = new MyDB(platform, false);

        if (!commit) {
            db.spacemgr.setTesting(1);
        }
        try {
            Transaction trx = db.trxmgr.begin(IsolationMode.SERIALIZABLE);
            boolean okay = false;
            try {
                db.spacemgr.createContainer(trx, "testctr.dat", 1, 1, 8,
                        db.pageFactory.getRawPageType());
                assertTrue(db.storageManager.getInstance(1) != null);
                okay = true;
            } finally {
                if (okay && commit) {
                    trx.commit();
                } else {
                    trx.abort();
                    assertTrue(db.storageManager.getInstance(1) == null);
                }
            }
        } finally {
            db.shutdown();
        }
    }

    public void testCreateContainerAbort() throws Exception {
        try {
            doCreateContainer(false);
        } catch (FreeSpaceManagerException.TestException e) {
            // Expected
        }
    }

    public void testCreateContainerCommit() throws Exception {
        doCreateContainer(true);
    }

    void doTestOpenAndDropContainer(boolean commit) throws Exception {

        FreeSpaceManagerImpl.SpaceMapPageImpl.TESTING = true;

        MyDB db = new MyDB(platform, false);

        try {
            assertTrue(db.storageManager.getInstance(0) != null);
            assertTrue(db.storageManager.getInstance(1) != null);

            Transaction trx = db.trxmgr.begin(IsolationMode.SERIALIZABLE);
            db.spacemgr.dropContainer(trx, 1);
            if (commit) {
                trx.commit();
                assertTrue(db.storageManager.getInstance(1) == null);
            } else {
                trx.abort();
                assertTrue(db.storageManager.getInstance(1) != null);
            }
        } finally {
            db.shutdown();
        }
    }

    void doTestOpenAndDropContainerRollback() throws Exception {

        FreeSpaceManagerImpl.SpaceMapPageImpl.TESTING = true;

        MyDB db = new MyDB(platform, false);

        try {
            assertTrue(db.storageManager.getInstance(0) != null);
            assertTrue(db.storageManager.getInstance(1) != null);

            Transaction trx = db.trxmgr.begin(IsolationMode.SERIALIZABLE);
            Savepoint sp = trx.createSavepoint(false);
            db.spacemgr.dropContainer(trx, 1);
            trx.rollback(sp);
            trx.commit();
            assertTrue(db.storageManager.getInstance(1) != null);
        } finally {
            db.shutdown();
        }
    }

    public void testDropContainerCommit() throws Exception {
        doTestOpenAndDropContainer(true);
    }

    public void testCreateContainerCommit2() throws Exception {
        doCreateContainer(true);
    }

    public void testDropContainerAbort() throws Exception {
        doTestOpenAndDropContainer(false);
    }

    public void testDropContainerRollback() throws Exception {
        doTestOpenAndDropContainerRollback();
    }

    public void testExtendContainer() throws Exception {

        FreeSpaceManagerImpl.SpaceMapPageImpl.TESTING = true;

        MyDB db = new MyDB(platform, false);

        try {
            assertTrue(db.storageManager.getInstance(0) != null);
            assertTrue(db.storageManager.getInstance(1) != null);

            Transaction trx = db.trxmgr.begin(IsolationMode.SERIALIZABLE);
            db.spacemgr.extendContainer(trx, 1);
            trx.abort();
        } finally {
            db.shutdown();
        }
    }

    public void testSpaceCursor() throws Exception {

        FreeSpaceManagerImpl.SpaceMapPageImpl.TESTING = true;

        MyDB db = new MyDB(platform, false);

        try {
            assertTrue(db.storageManager.getInstance(0) != null);
            assertTrue(db.storageManager.getInstance(1) != null);

            int expectedPages[] = {2, 3, 4, 5, 6, 7, 8, 9, 11, 12, 13, 14, 15,
                    -1};

            SpaceCursorImpl spaceCursor = new SpaceCursorImpl(db.spacemgr, 1);
            for (int i = 0; i < (expectedPages.length + 5); i++) {
                int pageNumber = spaceCursor
                        .findAndFixSpaceMapPageExclusively(new FreeSpaceChecker() {
                            public boolean hasSpace(int value) {
                                return value == 0;
                            }
                        });
                assertTrue(i < expectedPages.length);
                assertEquals(expectedPages[i], pageNumber);
                if (pageNumber == -1) {
                    break;
                }
                Transaction trx = db.trxmgr.begin(IsolationMode.SERIALIZABLE);
                spaceCursor.updateAndLogRedoOnly(trx, pageNumber, 1);
                spaceCursor.unfixCurrentSpaceMapPage();
                trx.commit();
            }

            expectedPages = new int[]{2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13,
                    14, 15, -1};

            FreeSpaceScan spaceScan = db.spacemgr.openScan(1);
            try {
                int i = 0;
                while (spaceScan.fetchNext()) {
                    int pageNumber = spaceScan.getCurrentPage();
                    assertTrue(i < expectedPages.length);
                    assertEquals(expectedPages[i], pageNumber);
                    i++;
                }
                assertTrue(spaceScan.isEof());
            } finally {
                spaceScan.close();
            }

            Transaction trx = db.trxmgr.begin(IsolationMode.SERIALIZABLE);
            db.spacemgr.dropContainer(trx, 1);
            trx.commit();
            assertTrue(db.storageManager.getInstance(1) == null);
        } finally {
            db.shutdown();
        }
    }

    public void testReopenContainer() throws Exception {

        FreeSpaceManagerImpl.SpaceMapPageImpl.TESTING = true;

        MyDB db = new MyDB(platform, false);

        try {
            assertTrue(db.storageManager.getInstance(0) != null);
            assertTrue(db.storageManager.getInstance(1) == null);
        } finally {
            db.shutdown();
        }
    }

    private static final String DEFAULT_PATH = "testdata/TestFreeSpaceManager";
    private String testPath = DEFAULT_PATH;
    private int buffers = 3;

    private MyDB createSmallContainer() throws Exception {
        testPath = Files.createTempDirectory("rss-fsm-").toString();
        FreeSpaceManagerImpl.SpaceMapPageImpl.TESTING = true;
        MyDB db = new MyDB(platform, true);
        Transaction trx = db.trxmgr.begin(IsolationMode.SERIALIZABLE);
        db.spacemgr.createContainer(trx, "small.dat", 1, 2, 8,
                db.pageFactory.getRawPageType());
        trx.commit();
        return db;
    }

    @Override
    protected void tearDown() throws Exception {
        try {
            FreeSpaceManagerImpl.SpaceMapPageImpl.TESTING = false;
            if (!testPath.equals(DEFAULT_PATH)) {
                Properties p = new Properties();
                p.setProperty("storage.basePath", testPath);
                new FileStorageContainerFactory(platform, p).drop();
            }
        } finally {
            super.tearDown();
        }
    }

    public void testWrappedSearch() throws Exception {
        checkWrappedSearch();
    }

    private void checkWrappedSearch() throws Exception {
        MyDB db = createSmallContainer();
        try {
            Transaction trx = db.trxmgr.begin(IsolationMode.SERIALIZABLE);
            db.spacemgr.extendContainer(trx, 1);
            FreeSpaceCursor cursor = db.spacemgr.getSpaceCursor(1);
            cursor.fixSpaceMapPageExclusively(10, 11);
            try {
                cursor.updateAndLogRedoOnly(trx, 11, 2);
            } finally {
                cursor.unfixCurrentSpaceMapPage();
            }
            trx.commit();
            for (int i = 0; i < 2; i++) {
                try {
                    assertEquals(11, cursor.findAndFixSpaceMapPageShared(value -> value == 2));
                } finally {
                    cursor.unfixCurrentSpaceMapPage();
                }
            }
        } finally {
            db.shutdown();
        }
    }

    public void testMapCreationWithResidentExtent() throws Exception {
        buffers = 24;
        checkWrappedSearch();
    }

    public void testCursorAfterExtension() throws Exception {
        MyDB db = createSmallContainer();
        try {
            FreeSpaceCursor cursor = db.spacemgr.getSpaceCursor(1);
            assertEquals(-1, cursor.findAndFixSpaceMapPageShared(value -> false));
            FreeSpaceCursor stale = db.spacemgr.getSpaceCursor(1);
            assertEquals(-1, stale.findAndFixSpaceMapPageShared(value -> false));
            Transaction trx = db.trxmgr.begin(IsolationMode.SERIALIZABLE);
            db.spacemgr.extendContainer(trx, 1);
            FreeSpaceCursor writer = db.spacemgr.getSpaceCursor(1);
            writer.fixSpaceMapPageExclusively(1, 8);
            try {
                writer.updateAndLogRedoOnly(trx, 8, 2);
            } finally {
                writer.unfixCurrentSpaceMapPage();
            }
            trx.commit();
            // Search past the cached limit within a single call. Page 8
            // is covered by the old map even though a new map is linked.
            try {
                assertEquals(8, stale.findAndFixSpaceMapPageShared(value -> value == 2));
            } finally {
                stale.unfixCurrentSpaceMapPage();
            }
            for (int n = 2; n <= 15; n++) {
                if (n == 10) {
                    continue;
                }
                try {
                    assertEquals(n, cursor.findAndFixSpaceMapPageExclusively(value -> value < 3));
                } finally {
                    cursor.unfixCurrentSpaceMapPage();
                }
            }
        } finally {
            db.shutdown();
        }
    }

    public void testExtensionUndoImage() throws Exception {
        MyDB db = createSmallContainer();
        try {
            Transaction trx = db.trxmgr.begin(IsolationMode.SERIALIZABLE);
            db.spacemgr.extendContainer(trx, 1);
            db.spacemgr.extendContainer(trx, 1);
            Loggable end = db.loggableFactory.getInstance(db.logmgr.read(trx.getLastLsn()));
            FreeSpaceManagerImpl.UpdateHeaderPage header =
                    (FreeSpaceManagerImpl.UpdateHeaderPage) db.loggableFactory.getInstance(
                            db.logmgr.read(end.getPrevTrxLsn()));
            trx.abort();
            assertEquals(10, header.oldLastSpaceMapPage);
            assertEquals(2, header.oldNumberOfExtents);
            assertEquals(3, header.newNumberOfExtents);
        } finally {
            db.shutdown();
        }
    }

    public void testRejectedMapWrites() throws Exception {
        MyDB db = createSmallContainer();
        try {
            Transaction trx = db.trxmgr.begin(IsolationMode.SERIALIZABLE);
            FreeSpaceCursor cursor = db.spacemgr.getSpaceCursor(1);
            Lsn before = trx.getLastLsn();
            assertThrows(FreeSpaceManagerException.class,
                    () -> cursor.fixSpaceMapPageExclusively(0, 2));
            cursor.fixSpaceMapPageExclusively(1, 2);
            try {
                assertThrows(FreeSpaceManagerException.class,
                        () -> cursor.updateAndLogRedoOnly(trx, 2, 4));
                assertThrows(FreeSpaceManagerException.class,
                        () -> cursor.updateAndLogUndoably(trx, 2, -1));
                assertThrows(FreeSpaceManagerException.class,
                        () -> cursor.updateAndLogRedoOnly(trx, 10, 1));
                assertEquals(0, cursor.getCurrentSpaceMapPage().getSpaceBits(3));
                assertEquals(before, trx.getLastLsn());
            } finally {
                cursor.unfixCurrentSpaceMapPage();
            }
            trx.abort();
        } finally {
            db.shutdown();
        }
    }

    public void testSharedMapOwnership() throws Exception {
        MyDB db = createSmallContainer();
        try {
            Transaction trx = db.trxmgr.begin(IsolationMode.SERIALIZABLE);
            FreeSpaceCursor cursor = db.spacemgr.getPooledSpaceCursor(1);
            Lsn before = trx.getLastLsn();
            int page = cursor.findAndFixSpaceMapPageShared(value -> value == 0);
            try {
                assertThrows(FreeSpaceManagerException.class,
                        () -> cursor.updateAndLogUndoably(trx, page, 2));
                assertEquals(before, trx.getLastLsn());
                assertEquals(0, cursor.getCurrentSpaceMapPage().getSpaceBits(page));
                assertThrows(SimpleDBMException.class,
                        () -> cursor.findAndFixSpaceMapPageShared(value -> true));
                assertThrows(SimpleDBMException.class,
                        () -> db.spacemgr.releaseSpaceCursor(cursor));
            } finally {
                cursor.unfixCurrentSpaceMapPage();
            }
            db.spacemgr.releaseSpaceCursor(cursor);
            trx.abort();
        } finally {
            db.shutdown();
        }
    }

    public void testMapRollback() throws Exception {
        MyDB db = createSmallContainer();
        try {
            Transaction trx = db.trxmgr.begin(IsolationMode.SERIALIZABLE);
            FreeSpaceCursor cursor = db.spacemgr.getSpaceCursor(1);
            cursor.fixSpaceMapPageExclusively(1, 2);
            try {
                cursor.updateAndLogRedoOnly(trx, 2, 1);
                cursor.updateAndLogUndoably(trx, 2, 3);
                cursor.updateAndLogRedoOnly(trx, 3, 2);
            } finally {
                cursor.unfixCurrentSpaceMapPage();
            }
            trx.abort();
            cursor.fixSpaceMapPageExclusively(1, 2);
            try {
                assertEquals(1, cursor.getCurrentSpaceMapPage().getSpaceBits(2));
                assertEquals(2, cursor.getCurrentSpaceMapPage().getSpaceBits(3));
            } finally {
                cursor.unfixCurrentSpaceMapPage();
            }
        } finally {
            db.shutdown();
        }
    }

    private void discardCache(MyDB db) {
        // Neither a final buffer flush nor a new checkpoint should run.
        db.logmgr.shutdown();
        db.storageManager.shutdown();
        platform.shutdown();
        platform = new PlatformImpl(new Properties());
    }

    public void testFormatWriteFailureDuringCreate() throws Exception {
        checkCreateFailure(false);
    }

    public void testFormatFlushFailureDuringCreate() throws Exception {
        checkCreateFailure(true);
    }

    private void checkCreateFailure(boolean failFlush) throws Exception {
        buffers = 24;
        testPath = Files.createTempDirectory("rss-fsm-create").toString();
        MyDB db = new MyDB(platform, true);
        try {
            db.failFlush = failFlush;
            db.failPage = failFlush ? -1 : 3;
            Transaction trx = db.trxmgr.begin(IsolationMode.SERIALIZABLE);
            try {
                assertSame(failFlush ? db.flushFailure : db.writeFailure,
                        assertThrows(IllegalStateException.class,
                                () -> db.spacemgr.createContainer(trx, "small.dat", 1, 2, 8,
                                        db.pageFactory.getRawPageType())));
                assertEquals(failFlush ? 0L : 3L * db.pageFactory.getPageSize(),
                        Files.size(Path.of(testPath, "small.dat")));
            } finally {
                trx.abort();
            }
            assertNull(db.storageManager.getInstance(1));
            assertFalse(db.storageFactory.exists("small.dat"));
        } finally {
            db.shutdown();
        }
    }

    public void testFormatWriteFailureDuringExtension() throws Exception {
        buffers = 24;
        MyDB db = createSmallContainer();
        try {
            // The second map is formatted after the new data pages.
            db.failPage = 10;
            Transaction trx = db.trxmgr.begin(IsolationMode.SERIALIZABLE);
            try {
                assertSame(db.writeFailure, assertThrows(IllegalStateException.class,
                        () -> db.spacemgr.extendContainer(trx, 1)));
            } finally {
                trx.abort();
            }
            var handle = db.bufmgr.fixShared(new PageId(1, 0), 0);
            try {
                var header = (FreeSpaceManagerImpl.HeaderPage) handle.getPage();
                assertEquals(1, header.getNumberOfExtents());
                assertEquals(1, header.getNumberOfSpaceMapPages());
                assertEquals(1, header.getLastSpaceMapPage());
            } finally {
                handle.unfix();
            }
            db.failPage = -1;
            Transaction retry = db.trxmgr.begin(IsolationMode.SERIALIZABLE);
            db.spacemgr.extendContainer(retry, 1);
            // Later pages already grew the file on the failed attempt.
            // Read the map itself before commit or buffer writeback.
            var map = (FreeSpaceManagerImpl.SpaceMapPageImpl)
                    db.pageFactory.retrieve(new PageId(1, 10));
            assertEquals(10, map.getFirstPageNumber());
            retry.commit();
        } finally {
            db.shutdown();
        }
    }

    public void testRestartWithMissingExtension() throws Exception {
        buffers = 24;
        MyDB db = createSmallContainer();
        long extentBytes = 8L * db.pageFactory.getPageSize();
        Path file = Path.of(testPath, "small.dat");
        try {
            db.bufmgr.writeBuffers();
            Transaction trx = db.trxmgr.begin(IsolationMode.SERIALIZABLE);
            db.spacemgr.extendContainer(trx, 1);
            assertEquals(2 * extentBytes, Files.size(file));
            trx.commit();
            ((TransactionManagerImpl) db.trxmgr).checkpoint();
        } finally {
            discardCache(db);
        }
        // Simulate loss of the new extent after the WAL has survived.
        try (FileChannel channel = FileChannel.open(file, StandardOpenOption.WRITE)) {
            channel.truncate(extentBytes);
        }
        MyDB firstRestart = new MyDB(platform, false);
        try {
            assertEquals(2 * extentBytes, Files.size(file));
        } finally {
            discardCache(firstRestart);
        }
        MyDB reopened = new MyDB(platform, false);
        try {
            reopened.bufmgr.writeBuffers();
            var header = (FreeSpaceManagerImpl.HeaderPage)
                    reopened.pageFactory.retrieve(new PageId(1, 0));
            assertEquals(2, header.getNumberOfExtents());
            var first = (FreeSpaceManagerImpl.SpaceMapPageImpl)
                    reopened.pageFactory.retrieve(new PageId(1, 1));
            assertEquals(10, first.getNextSpaceMapPage());
            for (int i = 8; i < 16; i++) {
                Page page = reopened.pageFactory.retrieve(new PageId(1, i));
                assertFalse(page.getPageLsn().isNull());
                if (i == 10) {
                    var map = (FreeSpaceManagerImpl.SpaceMapPageImpl) page;
                    assertEquals(10, map.getFirstPageNumber());
                    assertEquals(map.fullValue(), map.getSpaceBits(10));
                } else {
                    assertEquals(reopened.pageFactory.getRawPageType(), page.getType());
                }
            }
        } finally {
            reopened.shutdown();
        }
    }

    public void testRestartWithCheckpointedCreate() throws Exception {
        buffers = 24;
        MyDB db = createSmallContainer();
        try {
            ((TransactionManagerImpl) db.trxmgr).checkpoint();
            assertEquals(8L * db.pageFactory.getPageSize(),
                    Files.size(Path.of(testPath, "small.dat")));
        } finally {
            discardCache(db);
        }
        checkSmallContainer();
    }

    private void checkSmallContainer() throws Exception {
        MyDB reopened = new MyDB(platform, false);
        try {
            FreeSpaceCursor cursor = reopened.spacemgr.getSpaceCursor(1);
            try {
                assertEquals(2, cursor.findAndFixSpaceMapPageShared(value -> value == 0));
            } finally {
                cursor.unfixCurrentSpaceMapPage();
            }
        } finally {
            reopened.shutdown();
        }
    }

    public void testRestartWithReusedId() throws Exception {
        buffers = 24;
        MyDB db = createSmallContainer();
        try {
            Transaction trx = db.trxmgr.begin(IsolationMode.SERIALIZABLE);
            db.spacemgr.dropContainer(trx, 1);
            trx.commit();
            trx = db.trxmgr.begin(IsolationMode.SERIALIZABLE);
            db.spacemgr.createContainer(trx, "replacement.dat", 1, 1, 4,
                    db.pageFactory.getRawPageType());
            trx.commit();
        } finally {
            discardCache(db);
        }
        checkSmallContainer();
        assertFalse(db.storageFactory.exists("small.dat"));
        assertTrue(db.storageFactory.exists("replacement.dat"));
    }

    public void testRestartAfterLoggedDrop() throws Exception {
        buffers = 24;
        MyDB db = createSmallContainer();
        try {
            Transaction trx = db.trxmgr.begin(IsolationMode.SERIALIZABLE);
            db.spacemgr.dropContainer(trx, 1);
            trx.commit();
            db.logmgr.flush();
        } finally {
            discardCache(db);
        }
        MyDB reopened = new MyDB(platform, false);
        try {
            assertNull(reopened.storageManager.getInstance(1));
            assertFalse(reopened.storageFactory.exists("small.dat"));
        } finally {
            reopened.shutdown();
        }
    }

    public void testRestartAfterPhysicalDrop() throws Exception {
        MyDB db = createSmallContainer();
        // Keep the checkpoint listing the container and the durable transaction
        // end, but interrupt the callback before the completion record.
        RuntimeException interruption = new RuntimeException("after delete");
        try {
            db.bufmgr.writeBuffers();
            ((TransactionManagerImpl) db.trxmgr).checkpoint();
            db.moduleRegistry.registerModule(FreeSpaceManagerImpl.MODULE_ID,
                    new BaseTransactionalModule() {
                        public void redo(Page page, Redoable record) {
                            db.spacemgr.redo(page, record);
                        }

                        public void redo(Loggable record) {
                            db.spacemgr.redo(record);
                            throw interruption;
                        }
                    });
            Transaction trx = db.trxmgr.begin(IsolationMode.SERIALIZABLE);
            db.spacemgr.dropContainer(trx, 1);
            assertSame(interruption, assertThrows(RuntimeException.class, trx::commit));
            assertFalse(db.storageFactory.exists("small.dat"));
        } finally {
            discardCache(db);
        }
        MyDB reopened = new MyDB(platform, false);
        try {
            assertNull(reopened.storageManager.getInstance(1));
            assertFalse(reopened.storageFactory.exists("small.dat"));
            Transaction trx = reopened.trxmgr.begin(IsolationMode.SERIALIZABLE);
            reopened.spacemgr.createContainer(trx, "small.dat", 1, 1, 4,
                    reopened.pageFactory.getRawPageType());
            trx.commit();
        } finally {
            reopened.shutdown();
        }
    }

    class MyDB {
        /* Create the write ahead log */
        final Platform platform;
        final LogFactoryImpl logFactory;
        final ObjectRegistry objectFactory;
        final StorageContainerFactory storageFactory;
        final StorageManager storageManager;
        final LatchFactory latchFactory;
        final PageManager pageFactory;
        final LockMgrFactory lockmgrFactory;
        final LockManager lockmgr;
        final LogManager logmgr;
        final BufferManagerImpl bufmgr;
        final LoggableFactory loggableFactory;
        final TransactionalModuleRegistry moduleRegistry;
        final TransactionManager trxmgr;
        final FreeSpaceManagerImpl spacemgr;
        int failPage = -1;
        final IllegalStateException writeFailure = new IllegalStateException("Format write failed");

        boolean failFlush;
        final IllegalStateException flushFailure = new IllegalStateException("Format flush failed");

        // Observe just the FSM's direct writes and forces. Buffer writeback
        // and transaction processing still use the underlying managers.
        private <T> T observeFormats(Class<T> api, T target) {
            return api.cast(Proxy.newProxyInstance(api.getClassLoader(),
                    new Class<?>[] {api}, (proxy, method, args) -> {
                        if (failFlush && method.getName().equals("flush")) {
                            throw flushFailure;
                        }
                        if (method.getName().equals("store")) {
                            Page page = (Page) args[0];
                            Lsn lsn = page.getPageLsn();
                            assertFalse(lsn.isNull());
                            assertTrue("WAL behind " + page.getPageId(),
                                    logmgr.getDurableLsn().compareTo(lsn) >= 0);
                            if (page.getPageId().getPageNumber() == failPage) {
                                throw writeFailure;
                            }
                        }
                        try {
                            return method.invoke(target, args);
                        } catch (InvocationTargetException e) {
                            throw e.getCause();
                        }
                    }));
        }

        MyDB(Platform platform, boolean create) throws Exception {

            Properties properties = new Properties();
            properties.setProperty("log.ctl.1", "ctl.a");
            properties.setProperty("log.ctl.2", "ctl.b");
            properties.setProperty("log.groups.1.path", ".");
            properties.setProperty("log.archive.path", ".");
            properties.setProperty("log.group.files", "3");
            properties.setProperty("log.file.size", "16384");
            properties.setProperty("log.buffer.size", "16384");
            properties.setProperty("log.buffer.limit", "4");
            properties.setProperty("log.flush.interval", "3600");
            properties.setProperty("logging.properties.file",
                    "classpath:simpledbm.logging.properties");
            properties.setProperty("logging.properties.type", "log4j");
            properties.setProperty("storage.basePath", testPath);
            properties.setProperty("transaction.ckpt.interval", "2147483647");

//            platform = new PlatformImpl(properties);
            this.platform = platform;

            /* Create the write ahead log */
            storageFactory = new FileStorageContainerFactory(platform,
                    properties);
            logFactory = new LogFactoryImpl(platform, storageFactory, properties);
            if (create) {
                logFactory.createLog();
            }

            objectFactory = new ObjectRegistryImpl(platform, properties);
            storageManager = new StorageManagerImpl(platform, properties);
            latchFactory = new LatchFactoryImpl(platform, properties);
            pageFactory = new PageManagerImpl(platform, objectFactory,
                    storageManager, latchFactory, properties);
            lockmgrFactory = new LockManagerFactoryImpl(platform, properties);
            lockmgr = lockmgrFactory.create(latchFactory, properties);
            logmgr = logFactory.getLog();
            bufmgr = new BufferManagerImpl(platform, logmgr, pageFactory, buffers, 11);
            bufmgr.setBufferWriterSleepInterval(Integer.MAX_VALUE);
            loggableFactory = new LoggableFactoryImpl(platform, objectFactory,
                    properties);
            moduleRegistry = new TransactionalModuleRegistryImpl(platform,
                    properties);
            trxmgr = new TransactionManagerImpl(platform, logmgr,
                    storageFactory, storageManager, bufmgr, lockmgr,
                    loggableFactory, latchFactory, objectFactory,
                    moduleRegistry, properties);
            spacemgr = new FreeSpaceManagerImpl(platform, objectFactory,
                    observeFormats(PageManager.class, pageFactory),
                    observeFormats(LogManager.class, logmgr), bufmgr, storageManager,
                    storageFactory, loggableFactory, trxmgr, moduleRegistry,
                    properties);

            bufmgr.setStorageManager(storageManager);

            logmgr.start();
            bufmgr.start();

            if (create) {
                StorageContainer sc = storageFactory.create("dual");
                storageManager.register(0, sc);
                Page page = pageFactory.getInstance(pageFactory
                        .getRawPageType(), new PageId(0, 0));
                pageFactory.store(page);
            }

            try {
                trxmgr.start();
            } catch (RuntimeException | Error e) {
                bufmgr.shutdown();
                logmgr.shutdown();
                storageManager.shutdown();
                throw e;
            }
        }

        void shutdown() {
            trxmgr.shutdown();
            bufmgr.shutdown();
            logmgr.shutdown();
            storageManager.shutdown();
        }

    }


    public static Test suite() {
        TestSuite suite = new TestSuite();
        suite.addTest(new TestFreeSpaceManager("testOneBitSpaceMapPage"));
        suite.addTest(new TestFreeSpaceManager("testCreateContainerAbort"));
        suite.addTest(new TestFreeSpaceManager("testCreateContainerCommit"));
        suite.addTest(new TestFreeSpaceManager("testDropContainerCommit"));
        suite.addTest(new TestFreeSpaceManager("testCreateContainerCommit2"));
        suite.addTest(new TestFreeSpaceManager("testDropContainerAbort"));
        suite.addTest(new TestFreeSpaceManager("testDropContainerRollback"));
        suite.addTest(new TestFreeSpaceManager("testExtendContainer"));
        suite.addTest(new TestFreeSpaceManager("testSpaceCursor"));
        suite.addTest(new TestFreeSpaceManager("testReopenContainer"));
        suite.addTest(new TestFreeSpaceManager("testWrappedSearch"));
        suite.addTest(new TestFreeSpaceManager("testCursorAfterExtension"));
        suite.addTest(new TestFreeSpaceManager("testExtensionUndoImage"));
        suite.addTest(new TestFreeSpaceManager("testRejectedMapWrites"));
        suite.addTest(new TestFreeSpaceManager("testSharedMapOwnership"));
        suite.addTest(new TestFreeSpaceManager("testMapRollback"));
        suite.addTest(new TestFreeSpaceManager("testRestartAfterPhysicalDrop"));
        suite.addTest(new TestFreeSpaceManager("testRestartAfterLoggedDrop"));
        suite.addTest(new TestFreeSpaceManager("testRestartWithReusedId"));
        suite.addTest(new TestFreeSpaceManager("testFormatFlushFailureDuringCreate"));
        suite.addTest(new TestFreeSpaceManager("testFormatWriteFailureDuringCreate"));
        suite.addTest(new TestFreeSpaceManager("testFormatWriteFailureDuringExtension"));
        suite.addTest(new TestFreeSpaceManager("testRestartWithMissingExtension"));
        suite.addTest(new TestFreeSpaceManager("testRestartWithCheckpointedCreate"));
        suite.addTest(new TestFreeSpaceManager("testMapCreationWithResidentExtent"));
        return suite;
    }
}
