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
package org.simpledbm.rss.impl.im.btree;

import static org.junit.Assert.assertThrows;

import java.nio.file.Files;
import java.util.Properties;

import junit.framework.TestCase;
import org.simpledbm.common.api.locking.LockMode;
import org.simpledbm.common.api.tx.IsolationMode;
import org.simpledbm.common.impl.platform.PlatformImpl;
import org.simpledbm.rss.api.bm.BufferAccessBlock;
import org.simpledbm.rss.api.fsm.FreeSpaceMapPage;
import org.simpledbm.rss.api.im.IndexScan;
import org.simpledbm.rss.api.locking.LockDuration;
import org.simpledbm.rss.api.pm.Page;
import org.simpledbm.rss.api.pm.PageId;
import org.simpledbm.rss.api.tx.Transaction;
import org.simpledbm.rss.api.wal.Lsn;
import org.simpledbm.rss.impl.im.btree.BTreeIndexManagerImpl.BTreeContext;
import org.simpledbm.rss.impl.im.btree.BTreeIndexManagerImpl.BTreeImpl;
import org.simpledbm.rss.impl.im.btree.BTreeIndexManagerImpl.IndexItem;
import org.simpledbm.rss.impl.im.btree.TestBTreeManager.BTreeDB;
import org.simpledbm.rss.impl.im.btree.TestBTreeManager.RowLocation;
import org.simpledbm.rss.impl.im.btree.TestBTreeManager.StringKey;

/** Restart with durable WAL and selected data pages, without a shutdown checkpoint. */
public class TestBTreeRecovery extends TestCase {
    private String path;
    private BTreeDB db;
    private BTreeImpl tree;
    private boolean running;

    private Transaction begin() {
        return db.trxmgr.begin(IsolationMode.SERIALIZABLE);
    }

    private void open(boolean create) throws Exception {
        var platform = new PlatformImpl(new Properties());
        try {
            db = new BTreeDB(platform, create, path, true);
            running = true;
        } catch (Exception | Error e) {
            platform.shutdown();
            throw e;
        }
        if (create) {
            Transaction trx = begin();
            db.btreeMgr.createIndex(trx, "index.dat", 1, 8, TestBTreeManager.TYPE_STRINGKEYFACTORY,
                    TestBTreeManager.TYPE_ROWLOCATIONFACTORY, true);
            trx.commit();
        }
        tree = (BTreeImpl) db.btreeMgr.getIndex(1);
    }

    @Override
    protected void setUp() throws Exception {
        path = Files.createTempDirectory("rss-recovery-").toString();
        try {
            open(true);
            Transaction trx = begin();
            for (int n = 1; n <= 6; n++) {
                change(trx, n, true);
            }
            trx.commit();
            baseline();
        } catch (Exception | Error e) {
            if (running) tearDown();
            throw e;
        }
    }

    private void baseline() {
        db.bufmgr.writeBuffers();
        db.trxmgr.checkpoint();
    }

    private void discard() {
        if (!running) return;
        running = false;
        // No buffer writer was started. Discard the transaction table and
        // buffer pool, leaving page files exactly as written by the test.
        try {
            db.logmgr.shutdown();
        } finally {
            try {
                db.storageManager.shutdown();
            } finally {
                db.lockmgr.shutdown();
                db.platform.shutdown();
            }
        }
    }

    @Override
    protected void tearDown() {
        try {
            discard();
        } finally {
            db.storageFactory.drop();
        }
    }

    private void restart() throws Exception {
        discard();
        open(false);
    }

    private void change(Transaction trx, int n, boolean insert) {
        StringKey key = new StringKey("k" + n);
        RowLocation row = new RowLocation(Integer.toString(n));
        trx.acquireLock(row, LockMode.EXCLUSIVE, LockDuration.COMMIT_DURATION);
        if (insert) tree.insert(trx, key, row);
        else tree.delete(trx, key, row);
    }

    private void checkRows(int... keys) {
        Transaction trx = begin();
        IndexScan scan = tree.openScan(trx, null, null, false);
        try {
            for (int n : keys) {
                assertTrue("Missing row " + n, scan.fetchNext());
                assertEquals("k" + n, scan.getCurrentKey().toString());
                assertEquals(new RowLocation(Integer.toString(n)), scan.getCurrentLocation());
            }
            assertFalse(scan.fetchNext());
        } finally {
            scan.close();
            trx.commit();
        }
    }

    private BufferAccessBlock update(int page) {
        return db.bufmgr.fixForUpdate(new PageId(1, page), 0);
    }

    private void persist(int page) {
        BufferAccessBlock pin = db.bufmgr.fixShared(new PageId(1, page), 0);
        try {
            db.logmgr.flush(pin.getPage().getPageLsn());
            db.pageFactory.store(pin.getPage());
        } finally {
            pin.unfix();
        }
    }

    private void checkAllocation(int page, int expected) {
        BufferAccessBlock pin = db.bufmgr.fixShared(new PageId(1, 1), 0);
        try {
            assertEquals("Space bit for page " + page, expected,
                    ((FreeSpaceMapPage) pin.getPage()).getSpaceBits(page));
        } finally {
            pin.unfix();
        }
    }

    private BTreeContext context() {
        BTreeContext c = new BTreeContext(db.tracer);
        c.searchKey = new IndexItem(new StringKey("k1"), new RowLocation("1"), -1, true, true);
        return c;
    }

    // Interpose only at the boundary under test. All pins and latches are real.
    private static class Pin implements BufferAccessBlock {
        private final BufferAccessBlock pin;
        Pin(BufferAccessBlock pin) { this.pin = pin; }
        public Page getPage() { return pin.getPage(); }
        public void setDirty(Lsn lsn) { pin.setDirty(lsn); }
        public void upgradeUpdateLatch() { pin.upgradeUpdateLatch(); }
        public void downgradeExclusiveLatch() { pin.downgradeExclusiveLatch(); }
        public void unfix() { pin.unfix(); }
        public boolean isLatchedForUpdate() { return pin.isLatchedForUpdate(); }
        public boolean isLatchedExclusively() { return pin.isLatchedExclusively(); }
        public boolean isLatchedShared() { return pin.isLatchedShared(); }
    }

    private void split(boolean checkpoint) {
        Transaction trx = begin();
        BTreeContext c = context();
        try {
            c.setQ(new Pin(update(2)) {
                public void setDirty(Lsn lsn) {
                    if (checkpoint) {
                        assertEquals(lsn, c.getR().getPage().getPageLsn());
                        db.trxmgr.checkpoint();
                    }
                    super.setDirty(lsn);
                }
            });
            tree.doSplit(trx, c);
        } finally {
            c.unfixAll();
        }
        trx.commit();
    }

    private void grow() {
        split(false);
        Transaction trx = begin();
        BTreeContext c = context();
        try {
            c.setQ(update(2));
            c.setR(update(3));
            tree.doIncreaseTreeHeight(trx, c);
        } finally {
            c.unfixAll();
        }
        trx.commit();
        baseline();
    }

    private void partialSplit(int durable) throws Exception {
        split(true);
        persist(durable);
        for (int i = 0; i < 2; i++) {
            restart();
            checkAllocation(3, 1);
            checkRows(1, 2, 3, 4, 5, 6);
        }
    }

    public void testSplitOnlyLeftWritten() throws Exception { partialSplit(2); }
    public void testSplitOnlyRightWritten() throws Exception { partialSplit(3); }

    public void testAllocationBeforeSplitRecord() throws Exception {
        Transaction loser = begin();
        var cursor = tree.spaceCursor;
        int page = cursor.findAndFixSpaceMapPageExclusively(value -> value == 0);
        try {
            assertEquals(3, page);
            cursor.updateAndLogUndoably(loser, page, 1);
        } finally {
            cursor.unfixCurrentSpaceMapPage();
        }
        persist(1);
        for (int i = 0; i < 2; i++) {
            restart();
            checkAllocation(page, 0);
            checkRows(1, 2, 3, 4, 5, 6);
        }
    }

    public void testCheckpointBeforeMapDirty() throws Exception {
        split(false);
        baseline();
        Transaction trx = begin();
        BTreeContext c = context();
        try {
            c.setQ(update(2));
            c.setR(new Pin(update(3)) {
                public void setDirty(Lsn lsn) {
                    super.setDirty(lsn);
                    // Both leaf updates are visible. The map is still clean.
                    db.trxmgr.checkpoint();
                }
            });
            tree.doMerge(trx, c);
        } finally {
            c.unfixAll();
        }
        trx.commit();
        persist(3);
        for (int i = 0; i < 2; i++) {
            restart();
            checkAllocation(3, 0);
            checkRows(1, 2, 3, 4, 5, 6);
        }
    }

    public void testUndoInsertAtMinimum() throws Exception {
        grow();
        Transaction loser = begin();
        change(loser, 7, true);
        Transaction winner = begin();
        change(winner, 4, false);
        change(winner, 5, false);
        winner.commit();
        baseline();
        for (int i = 0; i < 2; i++) {
            restart();
            checkRows(1, 2, 3, 6);
            // Removing 7 from the two-row right leaf requires underflow repair.
            checkAllocation(3, 0);
        }
    }

    public void testReuseAfterMerge() throws Exception {
        split(false);
        baseline();
        Transaction trx = begin();
        BTreeContext c = context();
        try {
            c.setQ(update(2));
            c.setR(update(3));
            tree.doMerge(trx, c);
        } finally {
            c.unfixAll();
        }
        trx.commit();
        checkAllocation(3, 0);
        // A fresh allocation cursor reuses the lowest free page.
        tree = (BTreeImpl) db.btreeMgr.getIndex(1);
        split(false);
        checkAllocation(3, 1);
        persist(1);
        persist(3);
        for (int i = 0; i < 2; i++) {
            restart();
            checkAllocation(3, 1);
            checkRows(1, 2, 3, 4, 5, 6);
        }
    }

    public void testUndoDeleteAfterSplit() throws Exception {
        Transaction loser = begin();
        change(loser, 6, false);
        split(false);
        baseline();
        for (int i = 0; i < 2; i++) {
            restart();
            checkRows(1, 2, 3, 4, 5, 6);
        }
    }

    private static final class InterruptedRelease extends RuntimeException {
        private static final long serialVersionUID = 1L;
    }

    private Pin interruptAtDowngrade(int page) {
        return new Pin(update(page)) {
            public void downgradeExclusiveLatch() {
                super.downgradeExclusiveLatch();
                throw new InterruptedRelease();
            }
        };
    }

    private void checkRelease(boolean shrink) throws Exception {
        grow();
        Transaction trx = begin();
        BTreeContext c = context();
        try {
            c.setP(update(2));
            c.setQ(shrink ? update(4) : interruptAtDowngrade(4));
            c.setR(update(3));
            tree.doUnlink(trx, c);
            if (shrink) {
                tree.doMerge(trx, c);
                c.unfixQ();
                baseline();
                c.setP(interruptAtDowngrade(2));
                c.setQ(update(4));
                assertThrows(InterruptedRelease.class, () -> tree.doDecreaseTreeHeight(trx, c));
            } else {
                assertThrows(InterruptedRelease.class, () -> tree.doMerge(trx, c));
            }
        } finally {
            c.unfixAll();
        }
        // Another allocation advances the same map's on-disk LSN before restart.
        Transaction other = begin();
        var map = db.spacemgr.getSpaceCursor(1);
        map.fixSpaceMapPageExclusively(1, 7);
        try {
            map.updateAndLogRedoOnly(other, 7, 1);
        } finally {
            map.unfixCurrentSpaceMapPage();
        }
        other.commit();
        persist(1);
        for (int i = 0; i < 2; i++) {
            restart();
            checkRows(1, 2, 3, 4, 5, 6);
            checkAllocation(7, 1);
            checkAllocation(3, 0);
            checkAllocation(4, shrink ? 0 : 1);
        }
    }

    public void testMergeRelease() throws Exception { checkRelease(false); }
    public void testRootContractionRelease() throws Exception { checkRelease(true); }
}
