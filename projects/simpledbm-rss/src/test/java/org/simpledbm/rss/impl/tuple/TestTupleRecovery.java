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
package org.simpledbm.rss.impl.tuple;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertThrows;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.nio.file.Files;
import java.util.Properties;

import junit.framework.TestCase;
import org.simpledbm.common.api.tx.IsolationMode;
import org.simpledbm.common.impl.platform.PlatformImpl;
import org.simpledbm.rss.api.bm.BufferAccessBlock;
import org.simpledbm.rss.api.fsm.FreeSpaceMapPage;
import org.simpledbm.rss.api.pm.PageId;
import org.simpledbm.rss.api.sp.SlottedPage;
import org.simpledbm.rss.api.tuple.TupleInserter;
import org.simpledbm.rss.api.tuple.TupleScan;
import org.simpledbm.rss.api.tx.Compensation;
import org.simpledbm.rss.api.tx.Transaction;
import org.simpledbm.rss.api.tx.Undoable;
import org.simpledbm.rss.impl.tuple.TestTupleManager.StringTuple;
import org.simpledbm.rss.impl.tuple.TestTupleManager.TupleDB;
import org.simpledbm.rss.impl.tuple.TupleManagerImpl.TupleContainerImpl;
import org.simpledbm.rss.impl.tuple.TupleManagerImpl.TupleHelper;
import org.simpledbm.rss.impl.tuple.TupleManagerImpl.TupleInserterImpl;
import org.simpledbm.rss.impl.tuple.TupleManagerImpl.TwoBitSpaceCheckerImpl;
import org.simpledbm.rss.impl.tuple.TupleManagerImpl.UndoableReplaceSegmentLink;
import org.simpledbm.rss.impl.tuple.TupleManagerImpl.UpdateSegmentLink;

/** Restart with durable log records and only explicitly written pages. */
public class TestTupleRecovery extends TestCase {
    private final Properties properties = TestTupleManager.getLogProperties();
    private TupleDB db;
    private boolean running;

    @Override
    protected void setUp() throws Exception {
        properties.setProperty("storage.basePath", Files.createTempDirectory("rss-tuple-").toString());
        try {
            open(true);
            baseline();
        } catch (Exception | Error e) {
            if (running) tearDown();
            throw e;
        }
    }

    private void open(boolean create) throws Exception {
        var platform = new PlatformImpl(new Properties());
        try {
            db = new TupleDB(platform, properties, create, true);
            db.lockmgr.start();
            running = true;
        } catch (Exception | Error e) {
            platform.shutdown();
            throw e;
        }
        if (create) {
            TestTupleManager.initialize(db);
        } else {
            db.trxmgr.start();
        }
    }

    private void baseline() {
        db.bufmgr.writeBuffers();
        db.trxmgr.checkpoint();
    }

    private void discard() {
        if (!running) return;
        running = false;
        // No transaction shutdown checkpoint or buffer pool flush.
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

    private void persist(int page) {
        BufferAccessBlock pin = db.bufmgr.fixShared(new PageId(1, page), 0);
        try {
            db.logmgr.flush(pin.getPage().getPageLsn());
            db.pageFactory.store(pin.getPage());
        } finally {
            pin.unfix();
        }
    }

    private Transaction begin() {
        return db.trxmgr.begin(IsolationMode.SERIALIZABLE);
    }

    private TupleContainerImpl rows(Transaction trx) {
        return (TupleContainerImpl) db.tuplemgr.getTupleContainer(trx, 1);
    }

    private StringTuple value(int length) {
        byte[] bytes = new byte[length];
        for (int n = 0; n < length; n++) {
            bytes[n] = (byte) (n * 31 + length);
        }
        return new StringTuple(bytes);
    }

    private TupleId insert(Transaction trx, int length) {
        TupleInserter insert = rows(trx).insert(trx, value(length));
        insert.completeInsert();
        return (TupleId) insert.getLocation();
    }

    private TupleId committed(int length) {
        Transaction trx = begin();
        TupleId id = insert(trx, length);
        trx.commit();
        baseline();
        return id;
    }

    private void checkRow(TupleId id, int length) {
        Transaction trx = begin();
        TupleScan scan = rows(trx).openScan(trx, false);
        try {
            if (id != null) {
                assertTrue(scan.fetchNext());
                assertEquals(id, scan.getCurrentLocation());
                var bytes = java.nio.ByteBuffer.allocate(length + 2);
                value(length).store(bytes);
                assertArrayEquals(bytes.array(), scan.getCurrentTuple());
            }
            assertFalse(scan.fetchNext());
        } finally {
            scan.close();
            trx.commit();
        }
    }

    // Scans skip orphan continuations. Check the physical slots as well.
    private void checkPage(int number, int expectedSlots) {
        BufferAccessBlock pin = db.bufmgr.fixShared(new PageId(1, number), 0);
        int expectedBits;
        try {
            SlottedPage page = (SlottedPage) pin.getPage();
            int slots = 0;
            for (int slot = 0; slot < page.getNumberOfSlots(); slot++) {
                if (!page.isSlotDeleted(slot)) {
                    assertFalse(TupleHelper.isDeleted(page, slot));
                    slots++;
                }
            }
            assertEquals("Slots on page " + number, expectedSlots, slots);
            expectedBits = TwoBitSpaceCheckerImpl.mapFreeSpaceInfo(page.getSpace(), page.getFreeSpace());
        } finally {
            pin.unfix();
        }
        checkMap(number, expectedBits);
    }

    private void checkMap(int number, int expectedBits) {
        BufferAccessBlock pin = db.bufmgr.fixShared(new PageId(1, 1), 0);
        try {
            assertEquals("Space estimate for page " + number, expectedBits,
                    ((FreeSpaceMapPage) pin.getPage()).getSpaceBits(number));
        } finally {
            pin.unfix();
        }
    }

    private static class InterruptedWrite extends RuntimeException {
        private static final long serialVersionUID = 1L;
    }

    // Fail before a selected WAL append. Delegate all earlier operations
    // to the real transaction, including log writes to the space map.
    private static class StopBefore {
        private int remaining;
        private final Class<?> type;
        private Undoable lastUndoable;

        StopBefore(Class<?> type, int occurrence) {
            this.type = type;
            remaining = occurrence;
        }

        Transaction wrap(Transaction trx) {
            return (Transaction) Proxy.newProxyInstance(Transaction.class.getClassLoader(),
                    new Class<?>[] { Transaction.class }, (proxy, method, args) -> {
                        if (method.getName().equals("logInsert")) {
                            if (type.isInstance(args[1]) && --remaining == 0) {
                                throw new InterruptedWrite();
                            }
                            if (args[1] instanceof Undoable record) {
                                lastUndoable = record;
                            }
                        }
                        try {
                            return method.invoke(trx, args);
                        } catch (InvocationTargetException e) {
                            throw e.getCause();
                        }
                    });
        }
    }

    public void testInsertBeforeFirstLink() throws Exception {
        Transaction trx = new StopBefore(UpdateSegmentLink.class, 1).wrap(begin());
        TupleInserterImpl insert = (TupleInserterImpl) rows(trx).insert(trx, value(17000));
        // Bypass the public wrapper's automatic savepoint rollback.
        assertThrows(InterruptedWrite.class, insert::doCompleteInsert);
        persist(3);
        restart();
        checkRow(null, 0);
        checkPage(2, 0);
        checkPage(3, 0);
    }

    public void testGrowthBeforeLastLink() throws Exception {
        TupleId id = committed(4000);
        Transaction trx = new StopBefore(UpdateSegmentLink.class, 1).wrap(begin());
        // The first link from an existing row is undoable. Interrupt the
        // following redo-only link after the new tail has been inserted.
        assertThrows(InterruptedWrite.class, () -> rows(trx).doUpdate(trx, id, value(21000)));
        persist(2);
        persist(1);
        restart();
        checkRow(id, 4000);
        checkPage(2, 1);
        checkPage(3, 0);
        checkPage(4, 0);
        // Lose the cache again. Recovery must replay the compensation records.
        restart();
        checkRow(id, 4000);
        checkPage(3, 0);
    }

    public void testPartialDelete() throws Exception {
        TupleId id = committed(17000);
        Transaction trx = new StopBefore(UndoableReplaceSegmentLink.class, 3).wrap(begin());
        assertThrows(InterruptedWrite.class, () -> rows(trx).doDelete(trx, id));
        persist(3);
        restart();
        checkRow(id, 17000);
        for (int page = 2; page <= 4; page++) checkPage(page, 1);
    }

    public void testCommittedGrowth() throws Exception {
        TupleId id = committed(4000);
        Transaction trx = begin();
        rows(trx).update(trx, id, value(21000));
        trx.commit();
        persist(3);
        restart();
        checkRow(id, 21000);
        for (int page = 2; page <= 5; page++) checkPage(page, 1);
    }

    public void testReclaimAndReuse() throws Exception {
        TupleId id = committed(4000);
        Transaction deleting = begin();
        rows(deleting).delete(deleting, id);
        deleting.commit();
        baseline();
        // Discard the pooled cursor so allocation starts at page 2 again.
        restart();
        Transaction replacing = begin();
        assertEquals(id, insert(replacing, 4100));
        persist(1);
        restart();
        checkRow(null, 0);
        checkPage(2, 0);
    }

    public void testGrowthBesideCommittedDelete() throws Exception {
        TupleId id = committed(4000);
        restart();
        Transaction neighbour = begin();
        TupleId other = insert(neighbour, 2000);
        assertEquals(id.getPageId(), other.getPageId());
        neighbour.commit();
        Transaction deleting = begin();
        rows(deleting).delete(deleting, other);
        deleting.commit();
        baseline();
        // Physical free space is below one third. Reclaiming the neighbour
        // makes enough room for another 2000-byte tuple.
        checkMap(2, 2);
        Transaction growing = begin();
        rows(growing).update(growing, id, value(11000));
        persist(2);
        restart();
        checkRow(id, 4000);
        checkMap(2, 2);
        Transaction replacing = begin();
        assertEquals(other, insert(replacing, 2000));
        replacing.abort();
        checkRow(id, 4000);
    }

    public void testFailedReclamationReleasesPage() throws Exception {
        TupleId id = committed(4000);
        Transaction deleting = begin();
        rows(deleting).delete(deleting, id);
        deleting.commit();
        baseline();
        restart();
        Transaction trx = new StopBefore(TupleManagerImpl.DeleteSlot.class, 1).wrap(begin());
        assertThrows(InterruptedWrite.class, () -> insert(trx, 4100));
        // The candidate was clean at restart. A leaked exclusive fix would
        // still appear in the checkpoint's potentially dirty page list.
        for (var info : db.bufmgr.getDirtyPages()) {
            assertFalse(id.getPageId().equals(info.getPageId()));
        }
        trx.abort();
        restart();
        Transaction retry = begin();
        assertEquals(id, insert(retry, 4100));
        retry.commit();
        restart();
        checkRow(id, 4100);
        checkPage(2, 1);
    }

    private void interruptedUndo(boolean delete) throws Exception {
        TupleId id = delete ? committed(4000) : null;
        StopBefore stop = new StopBefore(Compensation.class, 1);
        Transaction trx = stop.wrap(begin());
        if (delete) {
            rows(trx).delete(trx, id);
        } else {
            id = insert(trx, 4000);
        }
        persist(2);
        checkMap(2, delete ? 1 : 2);
        Undoable original = stop.lastUndoable;
        assertThrows(InterruptedWrite.class, () -> ((TupleManagerImpl) db.tuplemgr).undo(trx, original));
        BufferAccessBlock pin = db.bufmgr.fixShared(id.getPageId(), 0);
        try {
            SlottedPage page = (SlottedPage) pin.getPage();
            assertEquals(original.getLsn(), page.getPageLsn());
            assertFalse("Unlogged removal", page.isSlotDeleted(id.getSlotNumber()));
            assertEquals("Unlogged change of delete flag", delete,
                    TupleHelper.isDeleted(page, id.getSlotNumber()));
        } finally {
            pin.unfix();
        }
        // The map update precedes the failed compensation append.
        checkMap(2, delete ? 2 : 1);
        persist(1);
        restart();
        checkRow(delete ? id : null, 4000);
        checkPage(2, delete ? 1 : 0);
    }

    public void testInterruptedInsertUndo() throws Exception { interruptedUndo(false); }
    public void testInterruptedDeleteUndo() throws Exception { interruptedUndo(true); }
}
