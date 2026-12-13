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

import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.util.HashSet;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import org.simpledbm.common.api.key.IndexKey;
import org.simpledbm.common.api.locking.LockMode;
import org.simpledbm.common.api.tx.IsolationMode;
import org.simpledbm.junit.BaseTestCase;
import org.simpledbm.rss.api.bm.BufferAccessBlock;
import org.simpledbm.rss.api.im.IndexContainer;
import org.simpledbm.rss.api.im.IndexException;
import org.simpledbm.rss.api.im.IndexManager;
import org.simpledbm.rss.api.im.IndexScan;
import org.simpledbm.rss.api.im.UniqueConstraintViolationException;
import org.simpledbm.rss.api.loc.Location;
import org.simpledbm.rss.api.locking.LockDuration;
import org.simpledbm.rss.api.pm.PageId;
import org.simpledbm.rss.api.tx.Transaction;
import org.simpledbm.rss.impl.im.btree.BTreeIndexManagerImpl.BTreeNode;
import org.simpledbm.rss.impl.im.btree.BTreeIndexManagerImpl.IndexItem;
import org.simpledbm.rss.impl.im.btree.BTreeIndexManagerImpl.IndexItemFactory;
import org.simpledbm.rss.impl.im.btree.TestBTreeManager.BTreeDB;
import org.simpledbm.rss.impl.im.btree.TestBTreeManager.RowLocation;
import org.simpledbm.rss.impl.im.btree.TestBTreeManager.RowLocationFactory;
import org.simpledbm.rss.impl.im.btree.TestBTreeManager.StringKey;
import org.simpledbm.rss.impl.im.btree.TestBTreeManager.StringKeyFactory;

public class TestIndexItems extends BaseTestCase {
    private final StringKey key = new StringKey("a");
    private final Location first = new RowLocation("1");
    private final Location second = new RowLocation("2");

    private void assertEquivalent(IndexItem a, IndexItem b) {
        assertEquals(0, a.compareTo(b));
        assertEquals(a, b);
        assertEquals(a.hashCode(), b.hashCode());
        HashSet<IndexItem> items = new HashSet<>();
        items.add(a);
        assertTrue(items.contains(b));
    }

    public void testUniqueIdentity() {
        IndexItem leaf = new IndexItem(key, first, -1, true, true);
        assertEquivalent(leaf, new IndexItem(key, second, -1, true, true));
        assertEquivalent(leaf, new IndexItem(key, null, 7, false, true));
        assertEquivalent(leaf, new IndexItem(leaf));
    }

    public void testNonUniqueIdentity() {
        IndexItem leaf = new IndexItem(key, first, -1, true, false);
        IndexItem separator = new IndexItem(key, first, 9, false, false);
        assertEquivalent(leaf, separator);
        assertEquivalent(leaf, new IndexItem(leaf));
        IndexItem next = new IndexItem(key, second, -1, true, false);
        assertTrue(separator.compareTo(next) < 0);
        assertFalse(leaf.equals(next));
    }

    public void testDifferentUniquenessModes() {
        IndexItem unique = new IndexItem(key, null, 2, false, true);
        IndexItem a = new IndexItem(key, first, -1, true, false);
        IndexItem b = new IndexItem(key, second, -1, true, false);
        // A unique separator must not compare equal to two different pairs.
        assertFalse(unique.equals(a));
        assertFalse(unique.equals(b));
        assertEquals(-Integer.signum(a.compareTo(unique)), Integer.signum(unique.compareTo(a)));
        assertEquals(Integer.signum(unique.compareTo(a)), Integer.signum(unique.compareTo(b)));
    }

    public void testStoredItems() {
        for (boolean leaf : new boolean[] {false, true}) {
            for (boolean unique : new boolean[] {false, true}) {
                IndexItem item = new IndexItem(key, first, leaf ? -1 : 17, leaf, unique);
                int expected = key.getStoredLength() + (leaf ? 0 : Integer.BYTES)
                        + (leaf || !unique ? first.getStoredLength() : 0);
                assertEquals(expected, item.getStoredLength());
                ByteBuffer buffer = ByteBuffer.allocate(expected + 2);
                buffer.position(1);
                item.store(buffer);
                assertEquals(expected + 1, buffer.position());
                buffer.put((byte) 99).flip().position(1);
                IndexItem restored = new IndexItem(leaf, unique, 1, new StringKeyFactory(),
                        new RowLocationFactory(), buffer);
                assertEquals(99, buffer.get());
                assertEquals(item.getChildPageNumber(), restored.getChildPageNumber());
                assertEquals(leaf || !unique ? first : null, restored.getLocation());
                assertEquals(0, item.compareTo(restored));
            }
        }
    }

    private BTreeDB createIndex() throws Exception {
        BTreeDB db = new BTreeDB(platform, true, Files.createTempDirectory("rss-im-").toString());
        Transaction trx = db.trxmgr.begin(IsolationMode.SERIALIZABLE);
        try {
            db.btreeMgr.createIndex(trx, "index.dat", 1, 8, TestBTreeManager.TYPE_STRINGKEYFACTORY,
                    TestBTreeManager.TYPE_ROWLOCATIONFACTORY, true);
            IndexContainer index = db.btreeMgr.getIndex(trx, 1);
            trx.acquireLock(first, LockMode.EXCLUSIVE, LockDuration.COMMIT_DURATION);
            index.insert(trx, key, first);
            trx.commit();
            return db;
        } catch (RuntimeException | Error failure) {
            close(db);
            throw failure;
        }
    }

    private void close(BTreeDB db) {
        db.shutdown();
        db.storageFactory.drop();
    }

    public void testScanWaitForReplacedUniqueEntry() throws Exception {
        checkUniqueWait(false);
    }

    public void testInsertWaitForExistingUniqueEntry() throws Exception {
        checkUniqueWait(true);
    }

    private void checkUniqueWait(boolean insert) throws Exception {
        BTreeDB db = createIndex();
        try (var worker = Executors.newSingleThreadExecutor()) {
            CountDownLatch waiting = new CountDownLatch(1);
            db.lockmgr.addLockEventListener((owner, row, mode) -> {
                if (first.equals(row) && mode == LockMode.SHARED) {
                    waiting.countDown();
                }
            });
            Transaction writer = db.trxmgr.begin(IsolationMode.SERIALIZABLE);
            writer.acquireLock(first, LockMode.EXCLUSIVE, LockDuration.COMMIT_DURATION);
            var check = worker.submit(() -> {
                Transaction reader = db.trxmgr.begin(IsolationMode.READ_COMMITTED);
                try {
                    IndexContainer index = db.btreeMgr.getIndex(reader, 1);
                    if (insert) {
                        reader.acquireLock(second, LockMode.EXCLUSIVE, LockDuration.COMMIT_DURATION);
                        assertThrows(UniqueConstraintViolationException.class,
                                () -> index.insert(reader, key, second));
                    } else {
                        IndexScan scan = index.openScan(reader, key, null, false);
                        try {
                            assertTrue(scan.fetchNext());
                            assertEquals(second, scan.getCurrentLocation());
                            assertEquals(LockMode.SHARED, reader.hasLock(second));
                        } finally {
                            scan.close();
                        }
                    }
                    assertEquals(LockMode.NONE, reader.hasLock(first));
                } finally {
                    reader.abort();
                }
            });
            try {
                assertTrue(waiting.await(10, TimeUnit.SECONDS));
                if (!insert) {
                    IndexContainer index = db.btreeMgr.getIndex(writer, 1);
                    writer.acquireLock(second, LockMode.EXCLUSIVE, LockDuration.COMMIT_DURATION);
                    index.delete(writer, key, first);
                    index.insert(writer, key, second);
                }
            } finally {
                writer.commit();
            }
            check.get(10, TimeUnit.SECONDS);
        } finally {
            db.lockmgr.clearLockEventListeners();
            close(db);
        }
    }

    public void testOverlappingUpdateScans() throws Exception {
        BTreeDB db = createIndex();
        try {
            Transaction trx = db.trxmgr.begin(IsolationMode.SERIALIZABLE);
            try {
                IndexContainer index = db.btreeMgr.getIndex(trx, 1);
                IndexScan a = index.openScan(trx, key, first, true);
                IndexScan b = index.openScan(trx, key, first, true);
                try {
                    assertTrue(a.fetchNext());
                    assertTrue(b.fetchNext());
                    a.close();
                    assertEquals(LockMode.UPDATE, trx.hasLock(first));
                    b.close();
                    assertEquals(LockMode.SHARED, trx.hasLock(first));
                } finally {
                    a.close();
                    b.close();
                }
            } finally {
                trx.abort();
            }
        } finally {
            close(db);
        }
    }

    public void testScanOnlyReleasesItsOwnLock() throws Exception {
        BTreeDB db = createIndex();
        try {
            for (IsolationMode mode : new IsolationMode[] {
                    IsolationMode.READ_COMMITTED, IsolationMode.CURSOR_STABILITY }) {
                Transaction trx = db.trxmgr.begin(mode);
                try {
                    IndexContainer index = db.btreeMgr.getIndex(trx, 1);
                    trx.acquireLock(first, LockMode.SHARED, LockDuration.MANUAL_DURATION);
                    index.openScan(trx, key, first, false).close();
                    assertEquals(LockMode.SHARED, trx.hasLock(first));
                    IndexScan scan = index.openScan(trx, key, first, false);
                    try {
                        assertTrue(scan.fetchNext());
                    } finally {
                        scan.close();
                    }
                    scan.close();
                    assertEquals(LockMode.SHARED, trx.hasLock(first));
                    trx.releaseLock(first);
                    assertEquals(LockMode.NONE, trx.hasLock(first));
                } finally {
                    trx.abort();
                }
            }
        } finally {
            close(db);
        }
    }

    public void testScanRollbackPositions() throws Exception {
        BTreeDB db = createIndex();
        try {
            Transaction trx = db.trxmgr.begin(IsolationMode.READ_COMMITTED);
            try {
                IndexContainer index = db.btreeMgr.getIndex(trx, 1);
                var beforeOpen = trx.createSavepoint(true);
                IndexScan scan = index.openScan(trx, key, first, false);
                try {
                    var beforeFetch = trx.createSavepoint(true);
                    assertTrue(scan.fetchNext());
                    trx.rollback(beforeFetch);
                    assertEquals(LockMode.NONE, trx.hasLock(first));
                    assertTrue(scan.fetchNext());
                    var onRow = trx.createSavepoint(true);
                    assertFalse(scan.fetchNext());
                    trx.rollback(onRow);
                    assertEquals(first, scan.getCurrentLocation());
                    assertEquals(LockMode.SHARED, trx.hasLock(first));
                    assertFalse(scan.fetchNext());
                    var atEnd = trx.createSavepoint(true);
                    trx.rollback(atEnd);
                    assertFalse(scan.fetchNext());
                    trx.rollback(beforeOpen);
                    assertTrue(scan.isEof());
                    assertNull(scan.getCurrentLocation());
                    assertFalse(scan.fetchNext());
                } finally {
                    scan.close();
                }
            } finally {
                trx.abort();
            }
        } finally {
            close(db);
        }
    }

    public void testScanEndLock() throws Exception {
        BTreeDB db = createIndex();
        try {
            for (IsolationMode mode : new IsolationMode[] { IsolationMode.READ_COMMITTED,
                    IsolationMode.CURSOR_STABILITY, IsolationMode.REPEATABLE_READ,
                    IsolationMode.SERIALIZABLE }) {
                Transaction trx = db.trxmgr.begin(mode);
                try {
                    IndexScan scan = db.btreeMgr.getIndex(trx, 1).openScan(trx, key, first, true);
                    try {
                        assertTrue(scan.fetchNext());
                        assertEquals(LockMode.UPDATE, trx.hasLock(first));
                        assertFalse(scan.fetchNext());
                        assertTrue(scan.isEof());
                        assertEquals(mode == IsolationMode.SERIALIZABLE ? LockMode.SHARED : LockMode.NONE,
                                trx.hasLock(scan.getCurrentLocation()));
                        assertFalse(scan.fetchNext());
                    } finally {
                        scan.close();
                    }
                } finally {
                    trx.abort();
                }
            }
        } finally {
            close(db);
        }
    }

    public void testWrongLocationOnUniqueDelete() throws Exception {
        BTreeDB db = createIndex();
        try {
            Transaction trx = db.trxmgr.begin(IsolationMode.SERIALIZABLE);
            boolean rejected = false;
            try {
                IndexContainer index = db.btreeMgr.getIndex(trx, 1);
                trx.acquireLock(second, LockMode.EXCLUSIVE, LockDuration.COMMIT_DURATION);
                try {
                    index.delete(trx, key, second);
                } catch (IndexException expected) {
                    assertEquals(4, expected.getErrorCode());
                    rejected = true;
                }
            } finally {
                trx.abort();
            }
            Transaction reader = db.trxmgr.begin(IsolationMode.SERIALIZABLE);
            try {
                IndexScan scan = db.btreeMgr.getIndex(reader, 1).openScan(reader, key, null, false);
                try {
                    assertTrue(scan.fetchNext());
                    assertEquals(first, scan.getCurrentLocation());
                } finally {
                    scan.close();
                }
            } finally {
                reader.commit();
            }
            assertTrue("Mismatched delete must fail", rejected);
        } finally {
            close(db);
        }
    }

    private void checkEmptyLeaf(BTreeDB db) {
        StringKeyFactory keys = new StringKeyFactory() {
            @Override
            public IndexKey newIndexKey(int containerId, ByteBuffer bytes) {
                fail("Empty leaf has no data keys to decode");
                return null;
            }
        };
        BufferAccessBlock root = db.bufmgr.fixShared(new PageId(1, 2), 0);
        try {
            BTreeNode node = new BTreeNode(platform.getPlatformObjects(IndexManager.LOGGER_NAME),
                    new IndexItemFactory(keys, new RowLocationFactory(), true), root.getPage());
            assertEquals(0, node.getKeyCount());
            assertFalse(node.covers(new IndexItem(key, first, -1, true, true)));
        } finally {
            root.unfix();
        }
    }

    public void testAbortDeleteOfOnlyEntry() throws Exception {
        BTreeDB db = createIndex();
        try {
            Transaction trx = db.trxmgr.begin(IsolationMode.SERIALIZABLE);
            try {
                IndexContainer index = db.btreeMgr.getIndex(trx, 1);
                trx.acquireLock(first, LockMode.EXCLUSIVE, LockDuration.COMMIT_DURATION);
                index.delete(trx, key, first);
                checkEmptyLeaf(db);
                IndexScan scan = index.openScan(trx, null, null, false);
                try {
                    assertFalse(scan.fetchNext());
                } finally {
                    scan.close();
                }
            } finally {
                trx.abort();
            }
            Transaction reader = db.trxmgr.begin(IsolationMode.SERIALIZABLE);
            try {
                IndexScan scan = db.btreeMgr.getIndex(reader, 1).openScan(reader, null, null, false);
                try {
                    assertTrue(scan.fetchNext());
                    assertEquals(key, scan.getCurrentKey());
                    assertEquals(first, scan.getCurrentLocation());
                    assertFalse(scan.fetchNext());
                } finally {
                    scan.close();
                }
            } finally {
                reader.commit();
            }
        } finally {
            close(db);
        }
    }

    public void testMaximumKeyUsesIndexOrdering() throws Exception {
        BTreeDB db = createIndex();
        try {
            // IndexKey requires ordering and storage. Object equality can be identity.
            StringKey max = new StringKey(StringKey.MAX_KEY) {
                @Override
                public boolean equals(Object other) {
                    return this == other;
                }
            };
            Transaction trx = db.trxmgr.begin(IsolationMode.SERIALIZABLE);
            try {
                IndexContainer index = db.btreeMgr.getIndex(trx, 1);
                trx.acquireLock(second, LockMode.EXCLUSIVE, LockDuration.COMMIT_DURATION);
                assertEquals(13, assertThrows(IndexException.class,
                        () -> index.insert(trx, max, second)).getErrorCode());
                assertEquals(13, assertThrows(IndexException.class,
                        () -> index.delete(trx, max, second)).getErrorCode());
            } finally {
                trx.abort();
            }
        } finally {
            close(db);
        }
    }
}
