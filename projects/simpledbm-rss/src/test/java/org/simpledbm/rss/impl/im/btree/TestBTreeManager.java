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

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Properties;
import java.util.StringTokenizer;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;

import junit.framework.Test;
import junit.framework.TestSuite;

import org.simpledbm.common.api.exception.SimpleDBMException;
import org.simpledbm.common.api.key.IndexKey;
import org.simpledbm.common.api.key.IndexKeyFactory;
import org.simpledbm.common.api.locking.LockMode;
import org.simpledbm.common.api.platform.Platform;
import org.simpledbm.common.api.platform.PlatformObjects;
import org.simpledbm.common.api.registry.ObjectRegistry;
import org.simpledbm.common.api.tx.IsolationMode;
import org.simpledbm.common.impl.registry.ObjectRegistryImpl;
import org.simpledbm.common.tools.diagnostics.TraceBuffer;
import org.simpledbm.common.util.ByteString;
import org.simpledbm.junit.BaseTestCase;
import org.simpledbm.rss.api.bm.BufferAccessBlock;
import org.simpledbm.rss.api.fsm.FreeSpaceManager;
import org.simpledbm.rss.api.fsm.FreeSpaceMapPage;
import org.simpledbm.rss.api.im.IndexContainer;
import org.simpledbm.rss.api.im.IndexManager;
import org.simpledbm.rss.api.im.IndexScan;
import org.simpledbm.rss.api.im.UniqueConstraintViolationException;
import org.simpledbm.rss.api.latch.LatchFactory;
import org.simpledbm.rss.api.loc.Location;
import org.simpledbm.rss.api.loc.LocationFactory;
import org.simpledbm.rss.api.locking.LockDeadlockException;
import org.simpledbm.rss.api.locking.LockDuration;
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
import org.simpledbm.rss.api.tx.BaseLockable;
import org.simpledbm.rss.api.tx.Compensation;
import org.simpledbm.rss.api.tx.LoggableFactory;
import org.simpledbm.rss.api.tx.MultiPageRedo;
import org.simpledbm.rss.api.tx.Savepoint;
import org.simpledbm.rss.api.tx.Transaction;
import org.simpledbm.rss.api.tx.TransactionalModuleRegistry;
import org.simpledbm.rss.api.wal.Lsn;
import org.simpledbm.rss.impl.bm.BufferManagerImpl;
import org.simpledbm.rss.impl.fsm.FreeSpaceManagerImpl;
import org.simpledbm.rss.impl.im.btree.BTreeIndexManagerImpl.BTreeContext;
import org.simpledbm.rss.impl.im.btree.BTreeIndexManagerImpl.BTreeImpl;
import org.simpledbm.rss.impl.im.btree.BTreeIndexManagerImpl.BTreeNode;
import org.simpledbm.rss.impl.im.btree.BTreeIndexManagerImpl.IndexItem;
import org.simpledbm.rss.impl.im.btree.BTreeIndexManagerImpl.IndexItemFactory;
import org.simpledbm.rss.impl.im.btree.BTreeIndexManagerImpl.LoadPageOperation;
import org.simpledbm.rss.impl.im.btree.BTreeIndexManagerImpl.SearchResult;
import org.simpledbm.rss.impl.latch.LatchFactoryImpl;
import org.simpledbm.rss.impl.locking.LockEventListener;
import org.simpledbm.rss.impl.locking.LockManagerFactoryImpl;
import org.simpledbm.rss.impl.locking.LockManagerImpl;
import org.simpledbm.rss.impl.locking.util.DefaultLockAdaptor;
import org.simpledbm.rss.impl.pm.PageManagerImpl;
import org.simpledbm.rss.impl.sp.SlottedPageImpl;
import org.simpledbm.rss.impl.sp.SlottedPageManagerImpl;
import org.simpledbm.rss.impl.st.FileStorageContainerFactory;
import org.simpledbm.rss.impl.st.StorageManagerImpl;
import org.simpledbm.rss.impl.tx.LoggableFactoryImpl;
import org.simpledbm.rss.impl.tx.TransactionManagerImpl;
import org.simpledbm.rss.impl.tx.TransactionalModuleRegistryImpl;
import org.simpledbm.rss.impl.wal.LogFactoryImpl;
import org.simpledbm.rss.impl.wal.LogManagerImpl;

public class TestBTreeManager extends BaseTestCase {

    static final short TYPE_STRINGKEYFACTORY = 25000;
    static final short TYPE_ROWLOCATIONFACTORY = 25001;

    boolean doCrashTesting = false;

    public TestBTreeManager() {
        super();
    }

    public TestBTreeManager(String arg0) {
        super(arg0);
    }

    public TestBTreeManager(String arg0, boolean crashTesting) {
        super(arg0);
        doCrashTesting = crashTesting;
    }

    static boolean compressKeys = false;
    static boolean largeBM = false;

    /**
     * A simple string key.
     */
    public static class StringKey implements IndexKey {

        static final String MAX_KEY = "<INFINITY>";
        static final String MIN_KEY = "<NEG_INFINITY>";

        ByteString string = new ByteString();

        public StringKey() {
        }

        public StringKey(StringKey key) {
            string = new ByteString(key.string);
        }

        public StringKey(ByteBuffer bb) {
            string = new ByteString(bb);
        }

        public IndexKey cloneIndexKey() {
            return new StringKey(this);
        }

        public StringKey(final String s) {
            setString(s);
        }

        public void setBytes(byte[] bytes) {
            string = new ByteString(bytes);
        }

        @Override
        public String toString() {
            if (isMaxKey()) {
                return MAX_KEY;
            } else if (isMinKey()) {
                return MIN_KEY;
            }
            return string.toString().trim();
        }

        public void setString(String string) {
            if (MAX_KEY.equals(string)) {
                this.string = new ByteString(new byte[1]);
            } else if (MIN_KEY.equals(string)) {
                byte[] data = { ' ' };
                this.string = new ByteString(data);
            } else {
                byte data[];
                if (!compressKeys) {
                    data = new byte[1024];
                    Arrays.fill(data, (byte) ' ');
                    byte[] srcdata = string.getBytes();
                    System.arraycopy(srcdata, 0, data, 0, srcdata.length);
                } else {
                    data = string.getBytes();
                }
                this.string = new ByteString(data);
            }
        }

        public int getStoredLength() {
            return string.getStoredLength();
        }

        public void store(ByteBuffer bb) {
            string.store(bb);
        }

        public boolean isMaxKey() {
            return string.length() == 1 && string.get(0) == 0;
        }

        public boolean isMinKey() {
            return string.length() == 1 && string.get(0) == ' ';
        }

        public int compareTo(IndexKey o) {
            StringKey sk = (StringKey) o;
            if (isMaxKey() || sk.isMaxKey()) {
                if (isMaxKey() && sk.isMaxKey()) {
                    return 0;
                } else if (isMaxKey()) {
                    return 1;
                } else {
                    return -1;
                }
            } else if (isMinKey() || sk.isMinKey()) {
                if (isMinKey() && sk.isMinKey()) {
                    return 0;
                } else if (isMinKey()) {
                    return -1;
                } else {
                    return 1;
                }
            }
            return string.compareTo(sk.string);
        }

        @Override
        public boolean equals(Object arg0) {
            return compareTo((IndexKey) arg0) == 0;
        }
    }

    public static class StringKeyFactory implements IndexKeyFactory {

        public IndexKey newIndexKey(int id) {
            return new StringKey();
        }

        public IndexKey maxIndexKey(int id) {
            StringKey s = new StringKey();
            s.setBytes(new byte[1]);
            return s;
        }

        public IndexKey minIndexKey(int id) {
            StringKey s = new StringKey(StringKey.MIN_KEY);
            return s;
        }

        public IndexKey newIndexKey(int containerId, ByteBuffer bb) {
            return new StringKey(bb);
        }

        public IndexKey parseIndexKey(int containerId, String s) {
            return new StringKey(s);
        }

    }

    /**
     * A simple location.
     */
    public static class RowLocation extends BaseLockable implements Location {

        int loc;

        protected RowLocation() {
            super((byte) 'R');
        }

        RowLocation(RowLocation other) {
            super(other);
            this.loc = other.loc;
        }

        RowLocation(ByteBuffer bb) {
            super((byte) 'R');
            loc = bb.getInt();
        }

        RowLocation(String s) {
            super((byte) 'R');
            loc = Integer.parseInt(s);
        }

        public Location cloneLocation() {
            return new RowLocation(this);
        }

        public void store(ByteBuffer bb) {
            bb.putInt(loc);
        }

        public int getStoredLength() {
            return Integer.SIZE / Byte.SIZE;
        }

        public int compareTo(Location o) {
            RowLocation rl = (RowLocation) o;
            return Integer.compare(loc, rl.loc);
        }

        @Override
        public boolean equals(Object o) {
            return o instanceof RowLocation other && loc == other.loc;
        }

        @Override
        public int hashCode() {
            return loc;
        }

        @Override
        public String toString() {
            return Integer.toString(loc);
        }

        public int getContainerId() {
            return loc;
        }

        public int getX() {
            return 0;
        }

        public int getY() {
            return 0;
        }
    }

    public static class RowLocationFactory implements LocationFactory {

        public Location newLocation() {
            return new RowLocation();
        }

        public Location newLocation(ByteBuffer bb) {
            return new RowLocation(bb);
        }

        public Location newLocation(String s) {
            return new RowLocation(s);
        }

    }

    private IndexItem generateKey(IndexItemFactory btree, String s,
            int location, int childpage, boolean isLeaf) {
        StringKey key = (StringKey) btree.getNewIndexKey(1, s);
        RowLocation loc = (RowLocation) btree.getNewLocation();
        loc.loc = location;
        IndexItem item = new IndexItem(key, loc, childpage, isLeaf, btree
                .isUnique());
        return item;
    }

    /**
     * Initialize the test harness. New log is created, and the test container
     * initialized. The container is allocated an extent of 64 pages which ought
     * to be large enough for all the test cases.
     */
    void doInitContainer() throws Exception {

        final BTreeDB db = new BTreeDB(platform, true);

        try {
            Transaction trx = db.trxmgr.begin(IsolationMode.SERIALIZABLE);
            db.spacemgr.createContainer(trx, "testctr.dat", 1, 1, 20, db.spmgr
                    .getPageType());
            trx.commit();
        } finally {
            db.shutdown();
        }
    }

    void doInitContainer2() throws Exception {
        final BTreeDB db = new BTreeDB(platform, true);

        try {
            Transaction trx = db.trxmgr.begin(IsolationMode.SERIALIZABLE);
            db.btreeMgr.createIndex(trx, "testctr.dat", 1, 20,
                    TYPE_STRINGKEYFACTORY, TYPE_ROWLOCATIONFACTORY, true);
            trx.commit();
        } finally {
            db.shutdown();
        }

    }

    void doLoadData(ScanResult[] results) throws Exception {

        final BTreeDB db = new BTreeDB(platform, false);
        try {
            IndexContainer index = db.btreeMgr.getIndex(1);

            IndexKeyFactory keyFactory = (IndexKeyFactory) db.objectFactory
                    .getSingleton(TYPE_STRINGKEYFACTORY);
            LocationFactory locationFactory = (LocationFactory) db.objectFactory
                    .getSingleton(TYPE_ROWLOCATIONFACTORY);

            for (int i = 0; i < results.length; i++) {
                IndexKey key = keyFactory.parseIndexKey(1, results[i].getKey());
                Location location = locationFactory.newLocation(results[i]
                        .getLocation());

                Transaction trx = db.trxmgr.begin(IsolationMode.SERIALIZABLE);
                index.insert(trx, key, location);
                trx.commit();
            }
        } finally {
            db.shutdown();
        }
    }

    void doLoadData(String filename) throws Exception {

        BufferedReader reader = new BufferedReader(new InputStreamReader(Thread
                .currentThread().getContextClassLoader().getResourceAsStream(
                        filename)));
        final BTreeDB db = new BTreeDB(platform, false);
        try {
            IndexContainer index = db.btreeMgr.getIndex(1);

            IndexKeyFactory keyFactory = (IndexKeyFactory) db.objectFactory
                    .getSingleton(TYPE_STRINGKEYFACTORY);
            LocationFactory locationFactory = (LocationFactory) db.objectFactory
                    .getSingleton(TYPE_ROWLOCATIONFACTORY);

            String line = reader.readLine();
            while (line != null) {
                StringTokenizer st = new StringTokenizer(line, " ");
                String k = st.nextToken();
                IndexKey key = keyFactory.parseIndexKey(1, k);
                String l = st.nextToken();
                Location location = locationFactory.newLocation(l);

                Transaction trx = db.trxmgr.begin(IsolationMode.SERIALIZABLE);
                // System.out.println("Inserting (" + key + ", " + location +
                // ")");
                index.insert(trx, key, location);
                trx.commit();
                line = reader.readLine();
            }
        } finally {
            reader.close();
            db.shutdown();
        }
    }

    /**
     * Initialize data pages by loading data from specified XML resource.
     */
    public void doLoadXml(boolean testUnique, String dataFile) throws Exception {

        final BTreeDB db = new BTreeDB(platform, false);

        try {
            BTreeIndexManagerImpl.XMLLoader loader = new BTreeIndexManagerImpl.XMLLoader(
                    db.btreeMgr);
            Transaction trx = db.trxmgr.begin(IsolationMode.SERIALIZABLE);
            try {
                loader.parseResource(dataFile);
                for (LoadPageOperation loadPageOp : loader.getPageOperations()) {
                    final PageId pageid = loadPageOp.getPageId();
                    final BTreeIndexManagerImpl btreemgr = db.btreeMgr;
                    BufferAccessBlock bab = btreemgr.bufmgr.fixExclusive(
                            pageid, false, -1, 0);
                    try {
                        PageId spaceMapPageId = new PageId(pageid
                                .getContainerId(), loadPageOp
                                .getSpaceMapPageNumber());
                        BufferAccessBlock smpBab = btreemgr.bufmgr
                                .fixExclusive(spaceMapPageId, false, -1, 0);
                        try {
                            Lsn lsn = trx.logInsert(bab.getPage(), loadPageOp);
                            btreemgr.redo(bab.getPage(), loadPageOp);
                            bab.setDirty(lsn);
                            btreemgr.redo(smpBab.getPage(), loadPageOp);
                            smpBab.setDirty(lsn);
                        } finally {
                            smpBab.unfix();
                        }
                    } finally {
                        bab.unfix();
                    }
                }
            } finally {
                // Doesn't matter whether we commit or abort as the changes are
                // logged as redo-only.
                trx.abort();
            }
        } finally {
            db.shutdown();
        }
    }

    /**
     * Initialize data pages by loading data from specified XML resource.
     */
    public void doValidateTree(String dataFile) throws Exception {

        final BTreeDB db = new BTreeDB(platform, false);
        try {
            doValidateTree(db, dataFile);
        } finally {
            db.shutdown();
        }
    }

    /**
     * Initialize data pages by loading data from specified XML resource.
     */
    public void doValidateTree(final BTreeDB db, String dataFile)
            throws Exception {

        BTreeIndexManagerImpl.XMLLoader loader = new BTreeIndexManagerImpl.XMLLoader(
                db.btreeMgr);
        loader.parseResource(dataFile);
        for (LoadPageOperation loadPageOp : loader.getPageOperations()) {
            final PageId pageid = loadPageOp.getPageId();
            final BTreeIndexManagerImpl btreemgr = db.btreeMgr;
            final PlatformObjects po = db.platform
                    .getPlatformObjects(IndexManager.LOGGER_NAME);
            BufferAccessBlock bab = btreemgr.bufmgr.fixExclusive(pageid, false,
                    -1, 0);
            try {
                /*
                 * Log record is being applied to BTree page.
                 */
                SlottedPage r = (SlottedPage) bab.getPage();
                BTreeNode node = new BTreeNode(po, loadPageOp
                        .getIndexItemFactory(), r);
                // System.out.println("Validating page ->");
                // node.dumpAsXml();
                // System.out.println("------------------");
                assertEquals(node.header.keyCount, loadPageOp.items.size());
                assertEquals(node.header.leftSibling, loadPageOp.leftSibling);
                assertEquals(node.header.rightSibling, loadPageOp.rightSibling);
                assertEquals(node.header.keyFactoryType, loadPageOp
                        .getKeyFactoryType());
                assertEquals(node.header.locationFactoryType, loadPageOp
                        .getLocationFactoryType());
                assertEquals(node.isLeaf(), loadPageOp.isLeaf());
                assertEquals(node.isUnique(), loadPageOp.isUnique());
                for (int k = 1, i = 0; k < r.getNumberOfSlots(); k++, i++) {
                    if (r.isSlotDeleted(k)) {
                        continue;
                    }
                    IndexItem item = loadPageOp.items.get(i);
                    IndexItem item1 = node.getItem(k);
                    assertEquals(item, item1);
                    if (!node.isLeaf()) {
                        assertEquals(item.getChildPageNumber(), item1.getChildPageNumber());
                    }
                }
            } finally {
                bab.unfix();
            }
        }
    }

    /*
     * Splits page 2 into 2 and 3.
     */
    void doPageSplit(boolean testLeaf, boolean testUnique) throws Exception {
        /* Create the write ahead log */
        final BTreeDB db = new BTreeDB(platform, false);

        try {
            final BTreeImpl btree = db.btreeMgr.getBTreeImpl(1,
                    TYPE_STRINGKEYFACTORY, TYPE_ROWLOCATIONFACTORY, testUnique);

            int pageNumber = 2;
            Transaction trx;

            BTreeContext bcursor = new BTreeContext(db.tracer);
            bcursor.setQ(db.bufmgr.fixForUpdate(new PageId(1, pageNumber), 0));
            try {
                trx = db.trxmgr.begin(IsolationMode.SERIALIZABLE);
                boolean okay = false;
                try {
                    // System.out.println("--> SPLITTING PAGE");
                    bcursor.searchKey = generateKey(btree.indexItemFactory,
                            "da", 5, -1, testLeaf);
                    btree.doSplit(trx, bcursor);
                    checkAllocationLog(db, trx);
                } finally {
                    if (okay)
                        trx.commit();
                    else {
                        trx.abort();
                    }
                }
            } finally {
                bcursor.unfixQ();
            }
        } finally {
            db.shutdown();
        }
    }

    /*
     * Merges previously split pages 2 and 3.
     */
    void doRestartAndMerge(boolean testLeaf, boolean testUnique, int l, int r)
            throws Exception {
        final BTreeDB db = new BTreeDB(platform, false);
        final PlatformObjects po = db.platform
                .getPlatformObjects(IndexManager.LOGGER_NAME);

        try {
            final BTreeImpl btree = db.btreeMgr.getBTreeImpl(1,
                    TYPE_STRINGKEYFACTORY, TYPE_ROWLOCATIONFACTORY, testUnique);

            // System.out.println("--> BEFORE MERGE");
            BufferAccessBlock bab = db.bufmgr.fixShared(new PageId(1, l), 0);
            try {
                BTreeNode node = new BTreeNode(po, btree.indexItemFactory, bab
                        .getPage());
                node.dump();
            } finally {
                bab.unfix();
            }
            bab = db.bufmgr.fixShared(new PageId(1, r), 0);
            try {
                BTreeNode node = new BTreeNode(po, btree.indexItemFactory, bab
                        .getPage());
                node.dump();
            } finally {
                bab.unfix();
            }

            BTreeContext bcursor = new BTreeContext(db.tracer);
            bcursor.setQ(db.bufmgr.fixForUpdate(new PageId(1, l), 0));
            bcursor.setR(db.bufmgr.fixForUpdate(new PageId(1, r), 0));
            try {
                Transaction trx = db.trxmgr.begin(IsolationMode.SERIALIZABLE);
                boolean okay = false;
                try {
                    // System.out.println("--> MERGING PAGE");
                    btree.doMerge(trx, bcursor);
                    checkReleaseRedo(db, bcursor.getQ().getPage(), r);
                } finally {
                    if (okay)
                        trx.commit();
                    else {
                        trx.abort();
                    }
                }
            } finally {
                bcursor.unfixQ();
            }
        } finally {
            db.shutdown();
        }
    }

    /*
     * Merges previously split pages 2 and 3.
     */
    void doRestart() throws Exception {
        final BTreeDB db = new BTreeDB(platform, false);
        try {
            System.out.println("RESTART PROCESSING COMPLETED");
        } finally {
            db.shutdown();
        }
    }

    void doRestartAndLink(boolean testLeaf, boolean testUnique)
            throws Exception {
        final BTreeDB db = new BTreeDB(platform, false);
        final PlatformObjects po = db.platform
                .getPlatformObjects(IndexManager.LOGGER_NAME);
        try {
            final BTreeImpl btree = db.btreeMgr.getBTreeImpl(1,
                    TYPE_STRINGKEYFACTORY, TYPE_ROWLOCATIONFACTORY, testUnique);

            // System.out.println("--> BEFORE LINKING CHILD TO PARENT");
            BufferAccessBlock bab = db.bufmgr.fixShared(new PageId(1, 2), 0);
            try {
                BTreeNode node = new BTreeNode(po, btree.indexItemFactory, bab
                        .getPage());
                node.dump();
            } finally {
                bab.unfix();
            }
            bab = db.bufmgr.fixShared(new PageId(1, 3), 0);
            try {
                BTreeNode node = new BTreeNode(po, btree.indexItemFactory, bab
                        .getPage());
                node.dump();
            } finally {
                bab.unfix();
            }

            // prepareParentPage(pageFactory, bufmgr, btree, 1, 4, testUnique,
            // 2);

            BTreeContext bcursor = new BTreeContext(db.tracer);
            bcursor.setQ(db.bufmgr.fixForUpdate(new PageId(1, 2), 0));
            bcursor.setR(db.bufmgr.fixForUpdate(new PageId(1, 3), 0));
            bcursor.setP(db.bufmgr.fixForUpdate(new PageId(1, 4), 0));
            try {
                Transaction trx = db.trxmgr.begin(IsolationMode.SERIALIZABLE);
                boolean okay = false;
                try {
                    // System.out.println("--> LINKING CHILD TO PARENT");
                    btree.doLink(trx, bcursor);
                } finally {
                    if (okay)
                        trx.commit();
                    else {
                        trx.abort();
                    }
                }
            } finally {
                bcursor.unfixQ();
                bcursor.unfixR();
                bcursor.unfixP();
            }

            bcursor.setQ(db.bufmgr.fixForUpdate(new PageId(1, 2), 0));
            bcursor.setR(db.bufmgr.fixForUpdate(new PageId(1, 3), 0));
            bcursor.setP(db.bufmgr.fixForUpdate(new PageId(1, 4), 0));
            try {
                Transaction trx = db.trxmgr.begin(IsolationMode.SERIALIZABLE);
                boolean okay = false;
                try {
                    // System.out.println("--> DE-LINKING CHILD FROM PARENT");
                    btree.doUnlink(trx, bcursor);
                } finally {
                    if (okay)
                        trx.commit();
                    else {
                        trx.abort();
                    }
                }
            } finally {
                bcursor.unfixQ();
                bcursor.unfixR();
            }

        } finally {
            db.shutdown();
        }
    }

    void doRestartLink(boolean testLeaf, boolean testUnique) throws Exception {
        final BTreeDB db = new BTreeDB(platform, false);
        final PlatformObjects po = db.platform
                .getPlatformObjects(IndexManager.LOGGER_NAME);
        try {
            final BTreeImpl btree = db.btreeMgr.getBTreeImpl(1,
                    TYPE_STRINGKEYFACTORY, TYPE_ROWLOCATIONFACTORY, testUnique);

            // System.out.println("--> BEFORE LINKING CHILD TO PARENT");
            BufferAccessBlock bab = db.bufmgr.fixShared(new PageId(1, 2), 0);
            try {
                BTreeNode node = new BTreeNode(po, btree.indexItemFactory, bab
                        .getPage());
                node.dump();
            } finally {
                bab.unfix();
            }
            bab = db.bufmgr.fixShared(new PageId(1, 3), 0);
            try {
                BTreeNode node = new BTreeNode(po, btree.indexItemFactory, bab
                        .getPage());
                node.dump();
            } finally {
                bab.unfix();
            }

            // prepareParentPage(pageFactory, bufmgr, btree, 1, 4, testUnique,
            // 2);

            BTreeContext bcursor = new BTreeContext(db.tracer);
            bcursor.setQ(db.bufmgr.fixForUpdate(new PageId(1, 2), 0));
            bcursor.setR(db.bufmgr.fixForUpdate(new PageId(1, 3), 0));
            bcursor.setP(db.bufmgr.fixForUpdate(new PageId(1, 4), 0));
            try {
                Transaction trx = db.trxmgr.begin(IsolationMode.SERIALIZABLE);
                boolean okay = false;
                try {
                    // System.out.println("--> LINKING CHILD TO PARENT");
                    btree.doLink(trx, bcursor);
                } finally {
                    if (okay)
                        trx.commit();
                    else {
                        trx.abort();
                    }
                }
            } finally {
                bcursor.unfixQ();
                bcursor.unfixR();
                bcursor.unfixP();
            }
        } finally {
            db.shutdown();
        }
    }

    void doRestartDelink(boolean testLeaf, boolean testUnique) throws Exception {
        final BTreeDB db = new BTreeDB(platform, false);
        try {
            final BTreeImpl btree = db.btreeMgr.getBTreeImpl(1,
                    TYPE_STRINGKEYFACTORY, TYPE_ROWLOCATIONFACTORY, testUnique);

            BTreeContext bcursor = new BTreeContext(db.tracer);
            bcursor.setQ(db.bufmgr.fixForUpdate(new PageId(1, 2), 0));
            bcursor.setR(db.bufmgr.fixForUpdate(new PageId(1, 3), 0));
            bcursor.setP(db.bufmgr.fixForUpdate(new PageId(1, 4), 0));
            try {
                Transaction trx = db.trxmgr.begin(IsolationMode.SERIALIZABLE);
                boolean okay = false;
                try {
                    // System.out.println("--> DE-LINKING CHILD FROM PARENT");
                    btree.doUnlink(trx, bcursor);
                } finally {
                    if (okay)
                        trx.commit();
                    else {
                        trx.abort();
                    }
                }
            } finally {
                bcursor.unfixQ();
                bcursor.unfixR();
            }

        } finally {
            db.shutdown();
        }
    }

    void doRestartAndUnlink(boolean testLeaf, boolean testUnique, int p, int q,
            int r) throws Exception {
        final BTreeDB db = new BTreeDB(platform, false);
        try {
            final BTreeImpl btree = db.btreeMgr.getBTreeImpl(1,
                    TYPE_STRINGKEYFACTORY, TYPE_ROWLOCATIONFACTORY, testUnique);

            BTreeContext bcursor = new BTreeContext(db.tracer);
            bcursor.setQ(db.bufmgr.fixForUpdate(new PageId(1, q), 0));
            bcursor.setR(db.bufmgr.fixForUpdate(new PageId(1, r), 0));
            bcursor.setP(db.bufmgr.fixForUpdate(new PageId(1, p), 0));
            try {
                Transaction trx = db.trxmgr.begin(IsolationMode.SERIALIZABLE);
                boolean okay = false;
                try {
                    // System.out.println("--> DE-LINKING CHILD FROM PARENT");
                    btree.doUnlink(trx, bcursor);
                } finally {
                    if (okay)
                        trx.commit();
                    else {
                        trx.abort();
                    }
                }
            } finally {
                bcursor.unfixQ();
                bcursor.unfixR();
            }
        } finally {
            db.shutdown();
        }
    }

    void doRestartAndRedistribute(boolean testLeaf, boolean testUnique)
            throws Exception {
        final BTreeDB db = new BTreeDB(platform, false);
        final PlatformObjects po = db.platform
                .getPlatformObjects(IndexManager.LOGGER_NAME);
        try {
            final BTreeImpl btree = db.btreeMgr.getBTreeImpl(1,
                    TYPE_STRINGKEYFACTORY, TYPE_ROWLOCATIONFACTORY, testUnique);

            // System.out.println("--> BEFORE REDISTRIBUTING KEYS");
            BufferAccessBlock bab = db.bufmgr.fixShared(new PageId(1, 2), 0);
            try {
                BTreeNode node = new BTreeNode(po, btree.indexItemFactory, bab
                        .getPage());
                node.dump();
            } finally {
                bab.unfix();
            }
            bab = db.bufmgr.fixShared(new PageId(1, 3), 0);
            try {
                BTreeNode node = new BTreeNode(po, btree.indexItemFactory, bab
                        .getPage());
                node.dump();
            } finally {
                bab.unfix();
            }

            BTreeContext bcursor = new BTreeContext(db.tracer);
            bcursor.setQ(db.bufmgr.fixForUpdate(new PageId(1, 2), 0));
            bcursor.setR(db.bufmgr.fixForUpdate(new PageId(1, 3), 0));
            try {
                Transaction trx = db.trxmgr.begin(IsolationMode.SERIALIZABLE);
                boolean okay = false;
                try {
                    bcursor.searchKey = generateKey(btree.indexItemFactory,
                            "da", 5, -1, testLeaf);
                    // System.out.println("--> REDISTRIBUTING KEYS");
                    btree.doRedistribute(trx, bcursor);
                } finally {
                    if (okay)
                        trx.commit();
                    else {
                        trx.abort();
                    }
                }
            } finally {
                bcursor.unfixQ();
            }
        } finally {
            db.shutdown();
        }
    }

    void doRedistributeIssue28() throws Exception {
        boolean testUnique = false;
        boolean testLeaf = true;

        final BTreeDB db = new BTreeDB(platform, false);
        final PlatformObjects po = db.platform
                .getPlatformObjects(IndexManager.LOGGER_NAME);
        try {
            final BTreeImpl btree = db.btreeMgr.getBTreeImpl(1,
                    TYPE_STRINGKEYFACTORY, TYPE_ROWLOCATIONFACTORY, testUnique);
            BufferAccessBlock bab = db.bufmgr.fixShared(new PageId(1, 2), 0);
            try {
                BTreeNode node = new BTreeNode(po, btree.indexItemFactory, bab
                        .getPage());
                node.dump();
            } finally {
                bab.unfix();
            }
            bab = db.bufmgr.fixShared(new PageId(1, 3), 0);
            try {
                BTreeNode node = new BTreeNode(po, btree.indexItemFactory, bab
                        .getPage());
                node.dump();
            } finally {
                bab.unfix();
            }

            BTreeContext bcursor = new BTreeContext(db.tracer);
            bcursor.setQ(db.bufmgr.fixForUpdate(new PageId(1, 2), 0));
            bcursor.setR(db.bufmgr.fixForUpdate(new PageId(1, 3), 0));
            try {
                Transaction trx = db.trxmgr.begin(IsolationMode.SERIALIZABLE);
                boolean okay = false;
                try {
                    bcursor.searchKey = generateKey(btree.indexItemFactory,
                            "da", 5, -1, testLeaf);
                    btree.doRedistribute(trx, bcursor);
                } finally {
                    if (okay)
                        trx.commit();
                    else {
                        trx.abort();
                    }
                }
            } finally {
                bcursor.unfixQ();
            }
        } finally {
            db.shutdown();
        }
    }

    void doRestartAndIncreaseTreeHeight(boolean testLeaf, boolean testUnique)
            throws Exception {
        final BTreeDB db = new BTreeDB(platform, false);
        final PlatformObjects po = db.platform
                .getPlatformObjects(IndexManager.LOGGER_NAME);
        try {
            final BTreeImpl btree = db.btreeMgr.getBTreeImpl(1,
                    TYPE_STRINGKEYFACTORY, TYPE_ROWLOCATIONFACTORY, testUnique);

            // System.out.println("--> BEFORE INCREASING TREE HEIGHT");
            BufferAccessBlock bab = db.bufmgr.fixShared(new PageId(1, 2), 0);
            try {
                BTreeNode node = new BTreeNode(po, btree.indexItemFactory, bab
                        .getPage());
                node.dump();
            } finally {
                bab.unfix();
            }
            bab = db.bufmgr.fixShared(new PageId(1, 3), 0);
            try {
                BTreeNode node = new BTreeNode(po, btree.indexItemFactory, bab
                        .getPage());
                node.dump();
            } finally {
                bab.unfix();
            }

            BTreeContext bcursor = new BTreeContext(db.tracer);
            bcursor.setQ(db.bufmgr.fixForUpdate(new PageId(1, 2), 0));
            bcursor.setR(db.bufmgr.fixForUpdate(new PageId(1, 3), 0));
            try {
                Transaction trx = db.trxmgr.begin(IsolationMode.SERIALIZABLE);
                boolean okay = false;
                try {
                    bcursor.searchKey = generateKey(btree.indexItemFactory,
                            "da", 5, -1, testLeaf);
                    // System.out.println("--> INCREASING TREE HEIGHT");
                    btree.doIncreaseTreeHeight(trx, bcursor);
                    checkAllocationLog(db, trx);
                } finally {
                    if (okay)
                        trx.commit();
                    else {
                        trx.abort();
                    }
                }
            } finally {
                bcursor.unfixQ();
            }
        } finally {
            db.shutdown();
        }
    }

    void doRestartAndDecreaseTreeHeight(boolean testLeaf, boolean testUnique,
            int p, int q) throws Exception {
        final BTreeDB db = new BTreeDB(platform, false);
        final PlatformObjects po = db.platform
                .getPlatformObjects(IndexManager.LOGGER_NAME);
        try {
            final BTreeImpl btree = db.btreeMgr.getBTreeImpl(1,
                    TYPE_STRINGKEYFACTORY, TYPE_ROWLOCATIONFACTORY, testUnique);

            // System.out.println("--> BEFORE DECREASING TREE HEIGHT");
            BufferAccessBlock bab = db.bufmgr.fixShared(new PageId(1, p), 0);
            try {
                BTreeNode node = new BTreeNode(po, btree.indexItemFactory, bab
                        .getPage());
                node.dump();
            } finally {
                bab.unfix();
            }
            bab = db.bufmgr.fixShared(new PageId(1, q), 0);
            try {
                BTreeNode node = new BTreeNode(po, btree.indexItemFactory, bab
                        .getPage());
                node.dump();
            } finally {
                bab.unfix();
            }

            BTreeContext bcursor = new BTreeContext(db.tracer);
            bcursor.setP(db.bufmgr.fixForUpdate(new PageId(1, p), 0));
            bcursor.setQ(db.bufmgr.fixForUpdate(new PageId(1, q), 0));
            try {
                Transaction trx = db.trxmgr.begin(IsolationMode.SERIALIZABLE);
                boolean okay = false;
                try {
                    bcursor.searchKey = generateKey(btree.indexItemFactory,
                            "da", 5, -1, testLeaf);
                    // System.out.println("--> DECREASING TREE HEIGHT");
                    btree.doDecreaseTreeHeight(trx, bcursor);
                    checkReleaseRedo(db, bcursor.getP().getPage(), q);
                } finally {
                    if (okay)
                        trx.commit();
                    else {
                        trx.abort();
                    }
                }
            } finally {
                bcursor.unfixP();
            }
        } finally {
            db.shutdown();
        }
    }

    private void checkAllocationLog(BTreeDB db, Transaction trx) {
        var op = db.loggableFactory.getInstance(db.logmgr.read(trx.getLastLsn()));
        PageId[] pages = ((MultiPageRedo) op).getPageIds();
        assertEquals(2, pages.length);
        assertEquals(new PageId(1, 2), pages[0]);
        var allocation = (FreeSpaceManagerImpl.UndoableUpdateSpaceMapPage)
                db.loggableFactory.getInstance(db.logmgr.read(op.getPrevTrxLsn()));
        assertEquals(new PageId(1, 1), allocation.getPageId());
        assertEquals(pages[1].getPageNumber(), allocation.getPageNumber());
        assertEquals(1, allocation.getSpaceValue());
        // Aborting the caller must skip the allocation of the new live page.
        assertEquals(allocation.getPrevTrxLsn(), ((Compensation) op).getUndoNextLsn());
    }

    private void checkReleaseRedo(BTreeDB db, Page survivor, int retired) {
        MultiPageRedo op = (MultiPageRedo) db.loggableFactory.getInstance(
                db.logmgr.read(survivor.getPageLsn()));
        PageId mapId = new PageId(1, 1);
        assertEquals(Arrays.asList(survivor.getPageId(), new PageId(1, retired), mapId),
                Arrays.asList(op.getPageIds()));
        // Simulate a crash before the separate space-map update.
        FreeSpaceMapPage map = (FreeSpaceMapPage) db.pageFactory.retrieve(mapId);
        map.latchExclusive();
        try {
            map.setSpaceBits(retired, 1);
            db.btreeMgr.redo(map, op);
            assertEquals(0, map.getSpaceBits(retired));
        } finally {
            map.unlatchExclusive();
        }
    }

    private void checkRedistributionRedo(BTreeDB db, Page copy, MultiPageRedo op, Lsn lsn) {
        copy.latchExclusive();
        try {
            db.btreeMgr.redo(copy, op);
            copy.setPageLsn(lsn);
            BufferAccessBlock live = db.bufmgr.fixShared(copy.getPageId(), 0);
            try {
                ByteBuffer expected = ByteBuffer.allocate(copy.getStoredLength());
                ByteBuffer actual = ByteBuffer.allocate(copy.getStoredLength());
                live.getPage().store(expected);
                copy.store(actual);
                assertEquals(expected.flip(), actual.flip());
            } finally {
                live.unfix();
            }
        } finally {
            copy.unlatchExclusive();
        }
    }

    void doNewRedistribute(boolean testLeaf, boolean moveLeft) throws Exception {
        final BTreeDB db = new BTreeDB(platform, false);
        try {
            BTreeImpl btree = db.btreeMgr.getBTreeImpl(1,
                    TYPE_STRINGKEYFACTORY, TYPE_ROWLOCATIONFACTORY, false);
            // The fixture was closed and reopened. Keep independent pre-images for redo.
            Page left = db.pageFactory.retrieve(new PageId(1, 2));
            Page right = db.pageFactory.retrieve(new PageId(1, 3));
            BTreeContext bcursor = new BTreeContext(db.tracer);
            Transaction trx = db.trxmgr.begin(IsolationMode.SERIALIZABLE);
            try {
                try {
                    bcursor.setQ(db.bufmgr.fixForUpdate(left.getPageId(), 0));
                    bcursor.setR(db.bufmgr.fixForUpdate(right.getPageId(), 0));
                    // The new inclusive boundary is (d2, 11). Also test its successor.
                    bcursor.searchKey = generateKey(btree.indexItemFactory,
                            "d2", moveLeft ? 11 : 12, -1, testLeaf);
                    btree.doNewRedistribute(trx, bcursor);
                    assertNull(bcursor.getR());
                    assertTrue(bcursor.getQ().isLatchedForUpdate());
                    assertEquals(moveLeft ? left.getPageId() : right.getPageId(),
                            bcursor.getQ().getPage().getPageId());
                } finally {
                    bcursor.unfixR();
                    bcursor.unfixQ();
                }
                Lsn lsn = trx.getLastLsn();
                var record = db.loggableFactory.getInstance(db.logmgr.read(lsn));
                assertEquals(BTreeIndexManagerImpl.NewRedistributeOperation.class, record.getClass());
                var op = (BTreeIndexManagerImpl.NewRedistributeOperation) record;
                assertEquals(Arrays.asList(left.getPageId(), right.getPageId()),
                        Arrays.asList(op.getPageIds()));
                checkRedistributionRedo(db, left, op, lsn);
                checkRedistributionRedo(db, right, op, lsn);
            } finally {
                // The structural change must survive transaction rollback.
                trx.abort();
            }
        } finally {
            db.shutdown();
        }
    }

    /**
     * Test case for Issue 64.
     */
    void doSearchIssue64() throws Exception {
        final boolean testUnique = false;

        final BTreeDB db = new BTreeDB(platform, false);
        try {
            final BTreeImpl btree = db.btreeMgr.getBTreeImpl(1,
                    TYPE_STRINGKEYFACTORY, TYPE_ROWLOCATIONFACTORY, testUnique);

            IndexKeyFactory keyFactory = (IndexKeyFactory) db.objectFactory
                    .getSingleton(TYPE_STRINGKEYFACTORY);
            LocationFactory locationFactory = (LocationFactory) db.objectFactory
                    .getSingleton(TYPE_ROWLOCATIONFACTORY);
            IndexKey key = keyFactory.parseIndexKey(1, "zzz");
            Location location = locationFactory.newLocation();
            Transaction trx = db.trxmgr.begin(IsolationMode.SERIALIZABLE);
            IndexScan scan = btree.openScan(trx, key, location, true);
            try {
                if (scan.fetchNext()) {
                    fail("Unexpected result");
                }
            } catch (SimpleDBMException e) {
                fail("Unexpected exception " + e.getMessage());
            } finally {
                scan.close();
                trx.abort();
            }
        } finally {
            db.shutdown();
        }
    }

    void doSingleInsert(boolean testUnique, boolean commit, String k, String loc)
            throws Exception {
        doSingleInsert(testUnique, commit, k, loc, null, null);
    }

    void doSingleInsert(boolean testUnique, boolean commit, String k,
            String loc, String commitresult, String abortresult)
            throws Exception {
        final BTreeDB db = new BTreeDB(platform, false);
        try {
            final BTreeImpl btree = db.btreeMgr.getBTreeImpl(1,
                    TYPE_STRINGKEYFACTORY, TYPE_ROWLOCATIONFACTORY, testUnique);

            IndexKeyFactory keyFactory = (IndexKeyFactory) db.objectFactory
                    .getSingleton(TYPE_STRINGKEYFACTORY);
            LocationFactory locationFactory = (LocationFactory) db.objectFactory
                    .getSingleton(TYPE_ROWLOCATIONFACTORY);
            IndexKey key = keyFactory.parseIndexKey(1, k);
            Location location = locationFactory.newLocation(loc);
            Transaction trx = db.trxmgr.begin(IsolationMode.SERIALIZABLE);
            boolean okay = false;
            try {
                // System.out.println("--> INSERTING KEY");
                btree.insert(trx, key, location);
                if (commitresult != null) {
                    doValidateTree(db, commitresult);
                }
                okay = true;
            } finally {
                if (okay && commit) {
                    // System.out.println("--> COMMITTING INSERT");
                    trx.commit();
                    if (commitresult != null) {
                        doValidateTree(db, commitresult);
                    }
                } else {
                    // System.out.println("--> ABORTING INSERT");
                    trx.abort();
                    if (abortresult != null) {
                        doValidateTree(db, abortresult);
                    }
                }
            }
        } finally {
            db.shutdown();
        }
    }

    void doDoubleInsert(boolean testUnique, boolean commit1, String k1,
            String loc1, boolean commit2, String k2, String loc2,
            String result1, String result2, String result3) throws Exception {
        final BTreeDB db = new BTreeDB(platform, false);
        try {
            final BTreeImpl btree = db.btreeMgr.getBTreeImpl(1,
                    TYPE_STRINGKEYFACTORY, TYPE_ROWLOCATIONFACTORY, testUnique);

            IndexKeyFactory keyFactory = (IndexKeyFactory) db.objectFactory
                    .getSingleton(TYPE_STRINGKEYFACTORY);
            LocationFactory locationFactory = (LocationFactory) db.objectFactory
                    .getSingleton(TYPE_ROWLOCATIONFACTORY);

            IndexKey key1 = keyFactory.parseIndexKey(1, k1);
            Location location1 = locationFactory.newLocation(loc1);
            Transaction trx1 = db.trxmgr.begin(IsolationMode.SERIALIZABLE);
            boolean okay1 = false;
            try {
                // System.out.println("--> INSERTING KEY 1");
                btree.insert(trx1, key1, location1);
                doValidateTree(db, result1);
                okay1 = true;

                IndexKey key2 = keyFactory.parseIndexKey(1, k2);
                Location location2 = locationFactory.newLocation(loc2);
                Transaction trx2 = db.trxmgr.begin(IsolationMode.SERIALIZABLE);
                boolean okay2 = false;

                try {
                    // System.out.println("--> INSERTING KEY 2");
                    btree.insert(trx2, key2, location2);
                    doValidateTree(db, result2);
                    okay2 = true;
                } finally {
                    if (okay2 && commit2) {
                        // System.out.println("--> COMMITTING KEY 2");
                        trx2.commit();
                    } else {
                        // System.out.println("--> ABORTING KEY 2");
                        trx2.abort();
                    }
                }
            } finally {
                if (okay1 && commit1) {
                    // System.out.println("--> COMMITTING KEY 1");
                    trx1.commit();
                } else {
                    // System.out.println("--> ABORTING KEY 1");
                    trx1.abort();
                    doValidateTree(db, result3);
                }
            }
        } finally {
            db.shutdown();
        }
    }

    void doSingleDelete(boolean testUnique, boolean commit, String k, String loc)
            throws Exception {
        final BTreeDB db = new BTreeDB(platform, false);
        try {
            final BTreeImpl btree = db.btreeMgr.getBTreeImpl(1,
                    TYPE_STRINGKEYFACTORY, TYPE_ROWLOCATIONFACTORY, testUnique);

            IndexKeyFactory keyFactory = (IndexKeyFactory) db.objectFactory
                    .getSingleton(TYPE_STRINGKEYFACTORY);
            LocationFactory locationFactory = (LocationFactory) db.objectFactory
                    .getSingleton(TYPE_ROWLOCATIONFACTORY);
            IndexKey key = keyFactory.parseIndexKey(1, k);
            Location location = locationFactory.newLocation(loc);
            Transaction trx = db.trxmgr.begin(IsolationMode.SERIALIZABLE);
            boolean okay = false;
            try {
                // System.out.println("--> DELETING KEY");
                btree.delete(trx, key, location);
                okay = true;
            } finally {
                if (okay && commit)
                    trx.commit();
                else {
                    trx.abort();
                }
            }
        } finally {
            db.shutdown();
        }
    }

    boolean t1Failed = false;
    boolean t2Failed = false;

    /**
     * In this test, a delete is started on one thread, and on aother thread, a
     * concurrent insert is started. The test should have following behaviour.
     * The insert should wait for the outcome of the delete. If the delete
     * commits, the insert should successfully proceed. If the delete aborts,
     * the insert should fail with unique constraint violation error.
     */
    void doDeleteInsertThreads(final boolean testUnique,
            final boolean commitDelete, final String k, final String loc,
            final String deleteResult, final String insertResult)
            throws Exception {
        final BTreeDB db = new BTreeDB(platform, false);
        final boolean testingUniqueIndex = testUnique;
        try {
            final Thread t1 = new Thread(new Runnable() {
                public void run() {
                    try {
                        final BTreeImpl btree = db.btreeMgr.getBTreeImpl(1,
                                TYPE_STRINGKEYFACTORY, TYPE_ROWLOCATIONFACTORY,
                                testingUniqueIndex);
                        IndexKeyFactory keyFactory = (IndexKeyFactory) db.objectFactory
                                .getSingleton(TYPE_STRINGKEYFACTORY);
                        LocationFactory locationFactory = (LocationFactory) db.objectFactory
                                .getSingleton(TYPE_ROWLOCATIONFACTORY);
                        IndexKey key = keyFactory.parseIndexKey(1, k);
                        Location location = locationFactory.newLocation(loc);
                        Transaction trx = db.trxmgr
                                .begin(IsolationMode.SERIALIZABLE);
                        boolean okay = false;
                        try {
                            // System.out.println("--> DELETING KEY");
                            btree.delete(trx, key, location);
                            if (deleteResult != null)
                                doValidateTree(db, deleteResult);
                            Thread.sleep(2000);
                            okay = true;
                        } finally {
                            if (okay && commitDelete)
                                trx.commit();
                            else {
                                trx.abort();
                            }
                            t1Failed = false;
                        }
                    } catch (Exception e) {
                        e.printStackTrace();
                    }
                }
            }, "T1");

            final Thread t2 = new Thread(new Runnable() {
                public void run() {
                    try {
                        final BTreeImpl btree = db.btreeMgr.getBTreeImpl(1,
                                TYPE_STRINGKEYFACTORY, TYPE_ROWLOCATIONFACTORY,
                                testingUniqueIndex);
                        IndexKeyFactory keyFactory = (IndexKeyFactory) db.objectFactory
                                .getSingleton(TYPE_STRINGKEYFACTORY);
                        LocationFactory locationFactory = (LocationFactory) db.objectFactory
                                .getSingleton(TYPE_ROWLOCATIONFACTORY);
                        IndexKey key = keyFactory.parseIndexKey(1, k);
                        Location location = locationFactory.newLocation(loc);
                        Transaction trx = db.trxmgr
                                .begin(IsolationMode.SERIALIZABLE);
                        boolean okay = false;
                        try {
                            // System.out.println("--> INSERTING KEY");
                            btree.insert(trx, key, location);
                            if (insertResult != null)
                                doValidateTree(db, insertResult);
                            okay = true;
                            if (commitDelete) {
                                // System.out.println("Setting t2Failed to
                                // false");
                                t2Failed = false;
                            }
                        } finally {
                            if (okay /* && commit */) {
                                trx.commit();
                            } else {
                                trx.abort();
                            }
                        }
                    } catch (Exception e) {
                        if (!commitDelete
                                && e instanceof UniqueConstraintViolationException) {
                            t2Failed = false;
                        }
                        e.printStackTrace();
                    }
                }
            }, "T2");

            t1Failed = true;
            t2Failed = true;
            t1.start();
            Thread.sleep(1000);
            t2.start();
            t1.join();
            t2.join();
            assertTrue(!t1.isAlive());
            assertTrue(!t2.isAlive());
            assertTrue(!t2Failed);
        } finally {
            db.shutdown();
        }
    }

    void doScanAndDelete(boolean testUnique, boolean commit, String k,
            String loc) throws Exception {
        final BTreeDB db = new BTreeDB(platform, false);
        try {
            final BTreeImpl btree = db.btreeMgr.getBTreeImpl(1,
                    TYPE_STRINGKEYFACTORY, TYPE_ROWLOCATIONFACTORY, testUnique);

            IndexKeyFactory keyFactory = (IndexKeyFactory) db.objectFactory
                    .getSingleton(TYPE_STRINGKEYFACTORY);
            LocationFactory locationFactory = (LocationFactory) db.objectFactory
                    .getSingleton(TYPE_ROWLOCATIONFACTORY);
            IndexKey key = keyFactory.parseIndexKey(1, k);
            Location location = locationFactory.newLocation(loc);
            Transaction trx = db.trxmgr.begin(IsolationMode.SERIALIZABLE);
            boolean okay = false;
            IndexScan scan = btree.openScan(trx, key, location, true);
            try {
                // System.out.println("--> SCANNING TREE");
                while (scan.fetchNext()) {
                    // System.out.println("new ScanResult(\"" +
                    // scan.getCurrentKey() + "\", \"" +
                    // scan.getCurrentLocation() + "\"),");
                    // System.out.println("SCAN=" + scan.getCurrentKey() + "," +
                    // scan.getCurrentLocation());
                    trx.acquireLock(scan.getCurrentLocation(),
                            LockMode.EXCLUSIVE, LockDuration.COMMIT_DURATION);
                    if (scan.isEof()) {
                        break;
                    }
                    // System.out.println("DELETING=" + scan.getCurrentKey() +
                    // "," + scan.getCurrentLocation());
                    btree.delete(trx, scan.getCurrentKey(), scan
                            .getCurrentLocation());
                    scan.fetchCompleted(true);
                }
            } finally {
                scan.close();
                if (!doCrashTesting) {
                    if (okay && commit)
                        trx.commit();
                    else {
                        trx.abort();
                    }
                }
            }
        } finally {
            db.shutdown();
        }
    }

    class ScanResult {
        String key;
        String location;

        public ScanResult(String key, String location) {
            this.key = key;
            this.location = location;
        }

        public String getKey() {
            return key;
        }

        public void setKey(String key) {
            this.key = key;
        }

        public String getLocation() {
            return location;
        }

        public void setLocation(String location) {
            this.location = location;
        }
    }

    /**
     * Scans the tree from a starting key to the eof.
     */
    void doScanTree(boolean testUnique, boolean commit, String k, String loc,
            ScanResult[] result) throws Exception {
        final BTreeDB db = new BTreeDB(platform, false);
        try {
            final BTreeImpl btree = db.btreeMgr.getBTreeImpl(1,
                    TYPE_STRINGKEYFACTORY, TYPE_ROWLOCATIONFACTORY, testUnique);

            IndexKeyFactory keyFactory = (IndexKeyFactory) db.objectFactory
                    .getSingleton(TYPE_STRINGKEYFACTORY);
            LocationFactory locationFactory = (LocationFactory) db.objectFactory
                    .getSingleton(TYPE_ROWLOCATIONFACTORY);
            IndexKey key = keyFactory.parseIndexKey(1, k);
            Location location = locationFactory.newLocation(loc);
            Transaction trx = db.trxmgr.begin(IsolationMode.SERIALIZABLE);
            boolean okay = false;
            IndexScan scan = btree.openScan(trx, key, location, false);
            try {
                // System.out.println("--> SCANNING TREE {");
                int i = 0;
                while (scan.fetchNext()) {
                    if (result != null) {
                        assertEquals(result[i].getKey(), scan.getCurrentKey()
                                .toString());
                        assertEquals(result[i].getLocation(), scan
                                .getCurrentLocation().toString());
                        i++;
                    }
                    scan.fetchCompleted(true);
                    // System.out.println("new ScanResult(\"" +
                    // scan.getCurrentKey() + "\", \"" +
                    // scan.getCurrentLocation() + "\"),");
                }
            } finally {
                scan.close();
                if (okay && commit)
                    trx.commit();
                else {
                    trx.abort();
                }
            }
        } finally {
            db.shutdown();
        }
    }

    /**
     * Scans the tree from a starting key to the eof, and then rolls back to
     * savepoint.
     */
    void doTestCursorStateAfterRollbackToSavepoint(boolean testUnique,
            boolean commit, String k, String loc) throws Exception {
        final BTreeDB db = new BTreeDB(platform, false);
        try {
            final BTreeImpl btree = db.btreeMgr.getBTreeImpl(1,
                    TYPE_STRINGKEYFACTORY, TYPE_ROWLOCATIONFACTORY, testUnique);

            IndexKeyFactory keyFactory = (IndexKeyFactory) db.objectFactory
                    .getSingleton(TYPE_STRINGKEYFACTORY);
            LocationFactory locationFactory = (LocationFactory) db.objectFactory
                    .getSingleton(TYPE_ROWLOCATIONFACTORY);
            IndexKey key = keyFactory.parseIndexKey(1, k);
            Location location = locationFactory.newLocation(loc);
            Transaction trx = db.trxmgr.begin(IsolationMode.SERIALIZABLE);
            boolean okay = false;
            IndexScan scan = btree.openScan(trx, key, location, false);

            try {
                int i;
                // fetch a couple of items just to set the initial position
                for (i = 0; i < 2; i++) {
                    if (scan.fetchNext()) {
                        scan.fetchCompleted(true);
                    } else {
                        break;
                    }
                }
                assertEquals(2, i);
                // make a note of where we are
                IndexKey savedkey = scan.getCurrentKey();
                Location savedlocation = scan.getCurrentLocation();
                // create savepoint and save cursor position
                Savepoint sp = trx.createSavepoint(true);
                i = 0;
                while (scan.fetchNext()) {
                    i++;
                    scan.fetchCompleted(true);
                }
                assertEquals(32, i);
                int j = i;
                // rollback to savepoint
                trx.rollback(sp);
                // verify that we are back to the remembered position
                assertEquals(savedkey, scan.getCurrentKey());
                assertEquals(savedlocation, scan.getCurrentLocation());
                // repeat scan of remaining items
                i = 0;
                while (scan.fetchNext()) {
                    i++;
                    scan.fetchCompleted(true);
                }
                // verify that we got the same count as before.
                assertEquals(j, i);
            } finally {
                scan.close();
                if (okay && commit)
                    trx.commit();
                else {
                    trx.abort();
                }
            }
        } finally {
            db.shutdown();
        }
    }

    /**
     * Scans the tree from a starting key to the eof, and then rolls back to
     * savepoint.
     */
    void doTestCursorStateAfterRollbackToSavepoint2(boolean testUnique,
            boolean commit, String k, String loc) throws Exception {
        final BTreeDB db = new BTreeDB(platform, false);
        try {
            final BTreeImpl btree = db.btreeMgr.getBTreeImpl(1,
                    TYPE_STRINGKEYFACTORY, TYPE_ROWLOCATIONFACTORY, testUnique);

            IndexKeyFactory keyFactory = (IndexKeyFactory) db.objectFactory
                    .getSingleton(TYPE_STRINGKEYFACTORY);
            LocationFactory locationFactory = (LocationFactory) db.objectFactory
                    .getSingleton(TYPE_ROWLOCATIONFACTORY);
            IndexKey key = keyFactory.parseIndexKey(1, k);
            Location location = locationFactory.newLocation(loc);
            Transaction trx = db.trxmgr.begin(IsolationMode.SERIALIZABLE);
            boolean okay = false;
            IndexScan scan = btree.openScan(trx, key, location, false);

            try {
                Savepoint sp = trx.createSavepoint(true);
                int i;
                // fetch a couple of items just to set the initial position
                for (i = 0; i < 2; i++) {
                    if (scan.fetchNext()) {
                        scan.fetchCompleted(true);
                    } else {
                        break;
                    }
                }
                assertEquals(2, i);
                // make a note of where we are
                IndexKey savedkey = scan.getCurrentKey();
                Location savedlocation = scan.getCurrentLocation();
                // create savepoint and save cursor position
                i = 0;
                while (scan.fetchNext()) {
                    i++;
                    scan.fetchCompleted(true);
                }
                assertEquals(32, i);
                int j = i;
                // rollback to savepoint
                trx.rollback(sp);
                // verify that we are back to the remembered position
                for (i = 0; i < 2; i++) {
                    if (scan.fetchNext()) {
                        scan.fetchCompleted(true);
                    } else {
                        break;
                    }
                }
                assertEquals(2, i);
                assertEquals(savedkey, scan.getCurrentKey());
                assertEquals(savedlocation, scan.getCurrentLocation());
                // repeat scan of remaining items
                i = 0;
                while (scan.fetchNext()) {
                    i++;
                    scan.fetchCompleted(true);
                }
                // verify that we got the same count as before.
                assertEquals(j, i);
            } finally {
                scan.close();
                if (okay && commit)
                    trx.commit();
                else {
                    trx.abort();
                }
            }
        } finally {
            db.shutdown();
        }
    }

    /**
     * Scans the tree from a starting key to the eof.
     */
    void doScanTree(String filename) throws Exception {
        BufferedReader reader = new BufferedReader(new InputStreamReader(Thread
                .currentThread().getContextClassLoader().getResourceAsStream(
                        filename)));
        final BTreeDB db = new BTreeDB(platform, false);
        try {
            IndexContainer index = db.btreeMgr.getIndex(1);

            IndexKeyFactory keyFactory = (IndexKeyFactory) db.objectFactory
                    .getSingleton(TYPE_STRINGKEYFACTORY);
            LocationFactory locationFactory = (LocationFactory) db.objectFactory
                    .getSingleton(TYPE_ROWLOCATIONFACTORY);

            String line = reader.readLine();
            IndexScan scan = null;
            Transaction trx = db.trxmgr.begin(IsolationMode.SERIALIZABLE);
            try {
                while (line != null) {
                    StringTokenizer st = new StringTokenizer(line, " ");

                    String k = st.nextToken();
                    IndexKey key = keyFactory.parseIndexKey(1, k);
                    String l = st.nextToken();
                    Location location = locationFactory.newLocation(l);

                    if (scan == null) {
                        scan = index.openScan(trx, key, location, false);
                    }
                    if (scan.fetchNext()) {
                        // System.out.println("new ScanResult(\"" +
                        // scan.getCurrentKey() + "\", \"" +
                        // scan.getCurrentLocation() + "\"),");
                        assertEquals(key.toString(), scan.getCurrentKey()
                                .toString());
                        assertEquals(location.toString(), scan
                                .getCurrentLocation().toString());
                        scan.fetchCompleted(true);
                    } else {
                        fail("Scan for next key failed at (" + key + ", "
                                + location + ")");
                    }
                    line = reader.readLine();
                }
            } finally {
                if (scan != null) {
                    scan.close();
                }
                trx.abort();
            }
        } finally {
            reader.close();
            db.shutdown();
        }
    }

    /**
     * Scans the tree from a starting key to the eof.
     */
    void doFindInTree(String filename) throws Exception {
        BufferedReader reader = new BufferedReader(new InputStreamReader(Thread
                .currentThread().getContextClassLoader().getResourceAsStream(
                        filename)));
        final BTreeDB db = new BTreeDB(platform, false);
        try {
            IndexContainer index = db.btreeMgr.getIndex(1);

            IndexKeyFactory keyFactory = (IndexKeyFactory) db.objectFactory
                    .getSingleton(TYPE_STRINGKEYFACTORY);
            LocationFactory locationFactory = (LocationFactory) db.objectFactory
                    .getSingleton(TYPE_ROWLOCATIONFACTORY);

            String line = reader.readLine();
            Transaction trx = db.trxmgr.begin(IsolationMode.SERIALIZABLE);
            try {
                while (line != null) {
                    StringTokenizer st = new StringTokenizer(line, " ");

                    String k = st.nextToken();
                    IndexKey key = keyFactory.parseIndexKey(1, k);
                    String l = st.nextToken();
                    Location location = locationFactory.newLocation(l);

                    IndexScan scan = index.openScan(trx, key, location, false);
                    if (scan.fetchNext()) {
                        // System.out.println("new FindResult(\"" +
                        // scan.getCurrentKey() + "\", \"" +
                        // scan.getCurrentLocation() + "\"),");
                        assertEquals(key.toString(), scan.getCurrentKey()
                                .toString());
                        assertEquals(location.toString(), scan
                                .getCurrentLocation().toString());
                        scan.fetchCompleted(true);
                    } else {
                        fail("Find failed for (" + key + ", " + location + ")");
                    }
                    scan.close();
                    line = reader.readLine();
                }
            } finally {
                trx.abort();
            }
        } finally {
            reader.close();
            db.shutdown();
        }
    }

    /**
     * Starts two threads. First thread starts a delete on a key and then goes
     * to sleep. Second thread scans the tree, and blocks when it reaches the
     * deleted key. The delete thread resumes and commits the delete. This lets
     * the scan thread continue and finish the scan.
     */
    void doDeleteAndScanThreads(final boolean testUnique, final boolean commit,
            final String k, final String loc, final ScanResult[] result)
            throws Exception {
        final BTreeDB db = new BTreeDB(platform, false);
        final boolean testingUniqueIndex = testUnique;
        final Lock lock = new ReentrantLock();
        final Condition deleted = lock.newCondition();
        final Condition lockWaitStarted = lock.newCondition();
        final LockEventListener listener = new LockEventListener() {
            public void beforeLockWait(Object owner, Object lockable,
                    LockMode mode) {
                // System.out.println("LOCK WAIT STARTED");
                lock.lock();
                lockWaitStarted.signal();
                lock.unlock();
            }
        };
        try {
            Thread t1 = new Thread(new Runnable() {
                public void run() {
                    try {
                        final BTreeImpl btree = db.btreeMgr.getBTreeImpl(1,
                                TYPE_STRINGKEYFACTORY, TYPE_ROWLOCATIONFACTORY,
                                testingUniqueIndex);
                        IndexKeyFactory keyFactory = (IndexKeyFactory) db.objectFactory
                                .getSingleton(TYPE_STRINGKEYFACTORY);
                        LocationFactory locationFactory = (LocationFactory) db.objectFactory
                                .getSingleton(TYPE_ROWLOCATIONFACTORY);
                        IndexKey key = keyFactory.parseIndexKey(1, k);
                        Location location = locationFactory.newLocation(loc);
                        // Allow the main thread to enter lock wait
                        Thread.sleep(100);
                        Transaction trx = db.trxmgr
                                .begin(IsolationMode.SERIALIZABLE);
                        boolean okay = false;
                        try {
                            // System.out.println("--> DELETING KEY [" + k + ","
                            // + loc + "]");
                            btree.delete(trx, key, location);
                            lock.lock();
                            try {
                                deleted.signal();
                                // System.out.println("Awaiting
                                // lockWaitStarted");
                                long n = lockWaitStarted
                                        .awaitNanos(TimeUnit.NANOSECONDS
                                                .convert(2, TimeUnit.SECONDS));
                                assertFalse(n <= 0);
                                // System.out.println("Received lockWaitStarted
                                // signal");
                            } finally {
                                lock.unlock();
                            }
                            // Thread.sleep(5000);
                            okay = true;
                        } finally {
                            if (okay && commit) {
                                // System.out.println("--> COMMITTING DELETE OF
                                // KEY [" + k + "," + loc + "]");
                                trx.commit();
                            } else {
                                // System.out.println("--> ABORTING DELETE OF
                                // KEY [" + k + "," + loc + "]");
                                trx.abort();
                            }
                        }
                    } catch (Exception e) {
                        e.printStackTrace();
                        t1Failed = true;
                    }
                }
            }, "T1");

            Thread t2 = new Thread(new Runnable() {
                public void run() {
                    try {
                        final BTreeImpl btree = db.btreeMgr.getBTreeImpl(1,
                                TYPE_STRINGKEYFACTORY, TYPE_ROWLOCATIONFACTORY,
                                testingUniqueIndex);
                        IndexKeyFactory keyFactory = (IndexKeyFactory) db.objectFactory
                                .getSingleton(TYPE_STRINGKEYFACTORY);
                        LocationFactory locationFactory = (LocationFactory) db.objectFactory
                                .getSingleton(TYPE_ROWLOCATIONFACTORY);
                        IndexKey key = keyFactory.parseIndexKey(1, "a1");
                        Location location = locationFactory.newLocation("10");
                        Transaction trx = db.trxmgr
                                .begin(IsolationMode.SERIALIZABLE);
                        boolean okay = false;
                        IndexScan scan = btree.openScan(trx, key, location,
                                false);
                        db.lockmgr.addLockEventListener(listener);
                        try {
                            // System.out.println("--> SCANNING TREE");
                            int i = 0;
                            while (scan.fetchNext()) {
                                if (result != null) {
                                    assertEquals(result[i].getKey(), scan
                                            .getCurrentKey().toString());
                                    assertEquals(result[i].getLocation(), scan
                                            .getCurrentLocation().toString());
                                    i++;
                                }
                                scan.fetchCompleted(true);
                                if (scan.isEof()) {
                                    break;
                                }
                            }
                        } finally {
                            db.lockmgr.clearLockEventListeners();
                            scan.close();
                            if (okay && commit)
                                trx.commit();
                            else {
                                trx.abort();
                            }
                        }
                    } catch (Exception e) {
                        e.printStackTrace();
                        t2Failed = true;
                    }
                }
            }, "T2");

            t1Failed = false;
            t2Failed = false;
            t1.start();
            lock.lock();
            try {
                long n = deleted.awaitNanos(TimeUnit.NANOSECONDS.convert(2,
                        TimeUnit.SECONDS));
                assertFalse(n <= 0);
            } finally {
                lock.unlock();
            }
            // System.out.println("PROCEEDING");
            // Thread.sleep(1000);
            t2.start();
            t1.join();
            t2.join();
            assertTrue(!t1.isAlive());
            assertTrue(!t2.isAlive());
            assertFalse(t1Failed);
            assertFalse(t2Failed);
        } finally {
            db.shutdown();
        }
    }

    void doScanAndDeleteThreads(final boolean testUnique, final boolean commit,
            final String k, final String loc, final ScanResult[] result)
            throws Exception {
        final BTreeDB db = new BTreeDB(platform, false);
        final boolean testingUniqueIndex = testUnique;
        final Lock lock = new ReentrantLock();
        final Condition lockWaitStarted = lock.newCondition();
        final LockEventListener listener = new LockEventListener() {
            public void beforeLockWait(Object owner, Object lockable,
                    LockMode mode) {
                // System.out.println("LOCK WAIT STARTED");
                lock.lock();
                try {
                    lockWaitStarted.signal();
                } finally {
                    lock.unlock();
                }
            }
        };
        try {
            final Thread t1 = new Thread(new Runnable() {
                public void run() {
                    try {
                        final BTreeImpl btree = db.btreeMgr.getBTreeImpl(1,
                                TYPE_STRINGKEYFACTORY, TYPE_ROWLOCATIONFACTORY,
                                testingUniqueIndex);
                        IndexKeyFactory keyFactory = (IndexKeyFactory) db.objectFactory
                                .getSingleton(TYPE_STRINGKEYFACTORY);
                        LocationFactory locationFactory = (LocationFactory) db.objectFactory
                                .getSingleton(TYPE_ROWLOCATIONFACTORY);
                        IndexKey key = keyFactory.parseIndexKey(1, k);
                        Location location = locationFactory.newLocation(loc);
                        Transaction trx = db.trxmgr
                                .begin(IsolationMode.SERIALIZABLE);
                        boolean okay = false;
                        try {
                            // System.out.println("--> DELETING KEY [" + k + ","
                            // + loc + "]");
                            db.lockmgr.addLockEventListener(listener);
                            trx.acquireLock(location, LockMode.EXCLUSIVE,
                                    LockDuration.COMMIT_DURATION);
                            btree.delete(trx, key, location);
                            okay = true;
                        } finally {
                            db.lockmgr.clearLockEventListeners();
                            if (okay && commit) {
                                // System.out.println("--> COMMITTING DELETE OF
                                // KEY [" + k + "," + loc + "]");
                                trx.commit();
                            } else {
                                // System.out.println("--> ABORTING DELETE OF
                                // KEY [" + k + "," + loc + "]");
                                trx.abort();
                            }
                        }
                    } catch (Exception e) {
                        e.printStackTrace();
                        t1Failed = true;
                    }
                }
            }, "T1");

            Thread t2 = new Thread(new Runnable() {
                public void run() {
                    try {
                        final BTreeImpl btree = db.btreeMgr.getBTreeImpl(1,
                                TYPE_STRINGKEYFACTORY, TYPE_ROWLOCATIONFACTORY,
                                testingUniqueIndex);
                        IndexKeyFactory keyFactory = (IndexKeyFactory) db.objectFactory
                                .getSingleton(TYPE_STRINGKEYFACTORY);
                        LocationFactory locationFactory = (LocationFactory) db.objectFactory
                                .getSingleton(TYPE_ROWLOCATIONFACTORY);
                        IndexKey key = keyFactory.parseIndexKey(1, "a1");
                        Location location = locationFactory.newLocation("10");
                        IndexKey delkey = keyFactory.parseIndexKey(1, k);
                        Transaction trx = db.trxmgr
                                .begin(IsolationMode.SERIALIZABLE);
                        boolean okay = false;
                        IndexScan scan = btree.openScan(trx, key, location,
                                false);
                        try {
                            // System.out.println("--> SCANNING TREE");
                            int i = 0;
                            while (scan.fetchNext()) {
                                if (result != null) {
                                    assertEquals(result[i].getKey(), scan
                                            .getCurrentKey().toString());
                                    assertEquals(result[i].getLocation(), scan
                                            .getCurrentLocation().toString());
                                    i++;
                                }
                                if (scan.getCurrentKey().equals(delkey)) {
                                    lock.lock();
                                    lockWaitStarted.await(15, TimeUnit.SECONDS);
                                    lock.unlock();
                                }
                                scan.fetchCompleted(true);
                                if (scan.isEof()) {
                                    break;
                                }
                            }
                        } finally {
                            scan.close();
                            if (okay && commit)
                                trx.commit();
                            else {
                                trx.abort();
                            }
                        }
                    } catch (Exception e) {
                        e.printStackTrace();
                        t2Failed = true;
                    }
                }
            }, "T2");

            t1Failed = false;
            t2Failed = false;
            t2.start();
            Thread.sleep(1000);
            t1.start();
            t1.join();
            t2.join();
            assertTrue(!t1.isAlive());
            assertTrue(!t2.isAlive());
        } finally {
            db.shutdown();
        }
    }

    /**
     * Tests that when serialization mode is enabled, even if read unique for X
     * fails, another transaction must wait for the reader to finish before it
     * can insert X.
     */
    void doReadUniqueX() throws Exception {
        final boolean testingUniqueIndex = true;
        final Lock lock = new ReentrantLock();
        final Condition lockWaitStarted = lock.newCondition();
        final AtomicInteger status = new AtomicInteger(0);
        final LockEventListener listener = new LockEventListener() {
            public void beforeLockWait(Object owner, Object lockable,
                    LockMode mode) {
                // System.out.println("LOCK WAIT STARTED");
                lock.lock();
                lockWaitStarted.signal();
                status.incrementAndGet();
                lock.unlock();
            }
        };
        final BTreeDB db = new BTreeDB(platform, false);
        final Thread t1 = new Thread(new Runnable() {
            public void run() {
                try {
                    final BTreeImpl btree = db.btreeMgr.getBTreeImpl(1,
                            TYPE_STRINGKEYFACTORY, TYPE_ROWLOCATIONFACTORY,
                            testingUniqueIndex);
                    IndexKeyFactory keyFactory = (IndexKeyFactory) db.objectFactory
                            .getSingleton(TYPE_STRINGKEYFACTORY);
                    LocationFactory locationFactory = (LocationFactory) db.objectFactory
                            .getSingleton(TYPE_ROWLOCATIONFACTORY);
                    IndexKey key = keyFactory.parseIndexKey(1, "x");
                    Location location = locationFactory.newLocation("2");
                    Transaction trx = db.trxmgr
                            .begin(IsolationMode.SERIALIZABLE);
                    boolean okay = false;
                    try {
                        IndexScan scan = btree.openScan(trx, key, location,
                                false);
                        try {
                            scan.fetchNext();
                            lock.lock();
                            lockWaitStarted.await(3, TimeUnit.SECONDS);
                            lock.unlock();
                            scan.fetchCompleted(true);
                        } finally {
                            scan.close();
                        }
                        okay = true;
                    } finally {
                        if (okay) {
                            trx.commit();
                        } else {
                            trx.abort();
                        }
                    }
                } catch (Exception e) {
                    setThreadFailed(Thread.currentThread(), e);
                }
            }
        }, "T1");
        final Thread t2 = new Thread(new Runnable() {
            public void run() {
                try {
                    final BTreeImpl btree = db.btreeMgr.getBTreeImpl(1,
                            TYPE_STRINGKEYFACTORY, TYPE_ROWLOCATIONFACTORY,
                            testingUniqueIndex);
                    IndexKeyFactory keyFactory = (IndexKeyFactory) db.objectFactory
                            .getSingleton(TYPE_STRINGKEYFACTORY);
                    LocationFactory locationFactory = (LocationFactory) db.objectFactory
                            .getSingleton(TYPE_ROWLOCATIONFACTORY);
                    IndexKey key = keyFactory.parseIndexKey(1, "x");
                    Location location = locationFactory.newLocation("2");
                    Transaction trx = db.trxmgr
                            .begin(IsolationMode.SERIALIZABLE);
                    boolean okay = false;
                    try {
                        try {
                            db.lockmgr.addLockEventListener(listener);
                            trx.acquireLock(location, LockMode.EXCLUSIVE,
                                    LockDuration.COMMIT_DURATION);
                            btree.insert(trx, key, location);
                        } finally {
                            db.lockmgr.clearLockEventListeners();
                        }
                        okay = true;
                    } finally {
                        if (okay) {
                            trx.commit();
                        } else {
                            trx.abort();
                        }
                    }
                } catch (Exception e) {
                    setThreadFailed(Thread.currentThread(), e);
                }
            }
        }, "T2");
        try {
            t1.start();
            Thread.sleep(1000);
            t2.start();
            t1.join(10000);
            t2.join(10000);
            assertTrue(!t1.isAlive());
            assertTrue(!t2.isAlive());
            checkThreadFailures();
            assertEquals(1, status.get());
        } finally {
            db.shutdown();
        }
    }

    /**
     * Tests the situation where a transaction needs to wait for the next key
     * lock during insert, and between the gap when it releases the latches and
     * attempts an unconditional lock, another transaction inserts a key that
     * changes the key range, and forces the first transaction, after it obtains
     * the lock, to restart.
     */
    void doReadUniqueX2() throws Exception {
        final boolean testingUniqueIndex = true;
        final Lock lock = new ReentrantLock();
        final Condition lockWaitStarted = lock.newCondition();
        final AtomicInteger status = new AtomicInteger(0);
        final LockEventListener listener = new LockEventListener() {
            public void beforeLockWait(Object owner, Object lockable,
                    LockMode mode) {
                // System.out.println("LOCK WAIT STARTED");
                lock.lock();
                lockWaitStarted.signal();
                status.incrementAndGet();
                lock.unlock();
            }
        };
        final BTreeDB db = new BTreeDB(platform, false);
        final Thread t1 = new Thread(new Runnable() {
            public void run() {
                try {
                    final BTreeImpl btree = db.btreeMgr.getBTreeImpl(1,
                            TYPE_STRINGKEYFACTORY, TYPE_ROWLOCATIONFACTORY,
                            testingUniqueIndex);
                    IndexKeyFactory keyFactory = (IndexKeyFactory) db.objectFactory
                            .getSingleton(TYPE_STRINGKEYFACTORY);
                    LocationFactory locationFactory = (LocationFactory) db.objectFactory
                            .getSingleton(TYPE_ROWLOCATIONFACTORY);
                    IndexKey key = keyFactory.parseIndexKey(1, "x");
                    Location location = locationFactory.newLocation("2");
                    Transaction trx = db.trxmgr
                            .begin(IsolationMode.SERIALIZABLE);
                    boolean okay = false;
                    try {
                        IndexScan scan = btree.openScan(trx, key, location,
                                false);
                        try {
                            scan.fetchNext();
                            lock.lock();
                            lockWaitStarted.await(3, TimeUnit.SECONDS);
                            lock.unlock();
                            scan.fetchCompleted(true);
                        } finally {
                            scan.close();
                        }
                        okay = true;
                    } finally {
                        if (okay) {
                            trx.commit();
                        } else {
                            trx.abort();
                        }
                    }
                } catch (Exception e) {
                    setThreadFailed(Thread.currentThread(), e);
                }
            }
        }, "T1");
        final Thread t2 = new Thread(new Runnable() {
            public void run() {
                try {
                    final BTreeImpl btree = db.btreeMgr.getBTreeImpl(1,
                            TYPE_STRINGKEYFACTORY, TYPE_ROWLOCATIONFACTORY,
                            testingUniqueIndex);
                    IndexKeyFactory keyFactory = (IndexKeyFactory) db.objectFactory
                            .getSingleton(TYPE_STRINGKEYFACTORY);
                    LocationFactory locationFactory = (LocationFactory) db.objectFactory
                            .getSingleton(TYPE_ROWLOCATIONFACTORY);
                    IndexKey key = keyFactory.parseIndexKey(1, "x");
                    Location location = locationFactory.newLocation("2");
                    Transaction trx = db.trxmgr
                            .begin(IsolationMode.SERIALIZABLE);
                    boolean okay = false;
                    try {
                        try {
                            trx.acquireLock(location, LockMode.EXCLUSIVE,
                                    LockDuration.COMMIT_DURATION);
                            btree.insert(trx, key, location);
                        } finally {
                        }
                        okay = true;
                    } finally {
                        if (okay) {
                            trx.commit();
                        } else {
                            trx.abort();
                        }
                    }
                } catch (Exception e) {
                    setThreadFailed(Thread.currentThread(), e);
                }
            }
        }, "TestingInsertRestartDueToKeyRangeModification");
        final Thread t3 = new Thread(new Runnable() {
            public void run() {
                try {
                    final BTreeImpl btree = db.btreeMgr.getBTreeImpl(1,
                            TYPE_STRINGKEYFACTORY, TYPE_ROWLOCATIONFACTORY,
                            testingUniqueIndex);
                    IndexKeyFactory keyFactory = (IndexKeyFactory) db.objectFactory
                            .getSingleton(TYPE_STRINGKEYFACTORY);
                    LocationFactory locationFactory = (LocationFactory) db.objectFactory
                            .getSingleton(TYPE_ROWLOCATIONFACTORY);
                    IndexKey key = keyFactory.parseIndexKey(1, "x1");
                    Location location = locationFactory.newLocation("21");
                    Transaction trx = db.trxmgr
                            .begin(IsolationMode.SERIALIZABLE);
                    boolean okay = false;
                    try {
                        try {
                            db.lockmgr.addLockEventListener(listener);
                            trx.acquireLock(location, LockMode.EXCLUSIVE,
                                    LockDuration.COMMIT_DURATION);
                            btree.insert(trx, key, location);
                        } finally {
                            db.lockmgr.clearLockEventListeners();
                        }
                        okay = true;
                    } finally {
                        if (okay) {
                            trx.commit();
                        } else {
                            trx.abort();
                        }
                    }
                } catch (Exception e) {
                    setThreadFailed(Thread.currentThread(), e);
                }
            }
        }, "T3");
        try {
            t1.start();
            Thread.sleep(1000);
            t2.start();
            Thread.sleep(1000);
            t3.start();
            t1.join(10000);
            t2.join(10000);
            t3.join(10000);
            assertTrue(!t1.isAlive());
            assertTrue(!t2.isAlive());
            assertTrue(!t3.isAlive());
            assertEquals(1, status.get());
            checkThreadFailures();
        } finally {
            db.shutdown();
        }
    }

    public void testPageSplitLeafUnique() throws Exception {
        doInitContainer();
        doLoadXml(true, "org/simpledbm/rss/impl/im/btree/data1ul.xml");
        doPageSplit(true, true);
        doValidateTree("org/simpledbm/rss/impl/im/btree/testPageSplitLeafUnique.xml");
    }

    public void testPageSplitNonLeafUnique2() throws Exception {
        doInitContainer();
        doLoadXml(true, "org/simpledbm/rss/impl/im/btree/data1unl.xml");
        doPageSplit(false, true);
        doValidateTree("org/simpledbm/rss/impl/im/btree/testPageSplitNonLeafUnique2.xml");
        doRestartAndMerge(false, true, 2, 3);
        doValidateTree("org/simpledbm/rss/impl/im/btree/testRestartAndMerge.xml");
    }

    public void testPageSplitLeafUnique2() throws Exception {
        doInitContainer();
        doLoadXml(true, "org/simpledbm/rss/impl/im/btree/data1ul.xml");
        doPageSplit(true, true);
        doValidateTree("org/simpledbm/rss/impl/im/btree/testPageSplitLeafUnique2.xml");
        doLoadXml(true, "org/simpledbm/rss/impl/im/btree/data2unl.xml");
        doRestartLink(false, true);
        doValidateTree("org/simpledbm/rss/impl/im/btree/testRestartLink.xml");
        doRestartDelink(false, true);
        doValidateTree("org/simpledbm/rss/impl/im/btree/testRestartDelink.xml");
        doLoadXml(true, "org/simpledbm/rss/impl/im/btree/data2unl.xml");
        doRestartAndLink(false, true);
        doRestartAndRedistribute(false, true);
        doValidateTree("org/simpledbm/rss/impl/im/btree/testRestartAndRedistribute.xml");
        doRestartAndIncreaseTreeHeight(false, true);
        doValidateTree("org/simpledbm/rss/impl/im/btree/testRestartAndIncreaseTreeHeight.xml");
        doRestartAndUnlink(false, true, 2, 5, 3);
        doRestartAndMerge(false, true, 5, 3);
        doRestartAndDecreaseTreeHeight(false, true, 2, 5);
        doValidateTree("org/simpledbm/rss/impl/im/btree/testRestartAndDecreaseTreeHeight.xml");
    }

    public void testRedistributeIssue28() throws Exception {
        doInitContainer();
        doLoadXml(false, "org/simpledbm/rss/impl/im/btree/data9nul.xml");
        doRedistributeIssue28();
        doValidateTree("org/simpledbm/rss/impl/im/btree/testRedistributeIssue28.xml");
    }

    /**
     * Test leaf right to left
     */
    public void testNewRedistribute1() throws Exception {
        doInitContainer();
        doLoadXml(false, "org/simpledbm/rss/impl/im/btree/data10nul.xml");
        doNewRedistribute(true, true);
        doValidateTree("org/simpledbm/rss/impl/im/btree/testNewRedistribute.xml");
    }

    /**
     * Test leaf left to right
     */
    public void testNewRedistribute2() throws Exception {
        doInitContainer();
        doLoadXml(false, "org/simpledbm/rss/impl/im/btree/data11nul.xml");
        doNewRedistribute(true, false);
        doValidateTree("org/simpledbm/rss/impl/im/btree/testNewRedistribute.xml");
    }

    /**
     * Test non-leaf right to left
     */
    public void testNewRedistribute3() throws Exception {
        doInitContainer();
        doLoadXml(false, "org/simpledbm/rss/impl/im/btree/data10nu.xml");
        doNewRedistribute(false, true);
        doValidateTree("org/simpledbm/rss/impl/im/btree/testNewRedistribute_i.xml");
    }

    /**
     * Test non-leaf left to right
     */
    public void testNewRedistribute4() throws Exception {
        doInitContainer();
        doLoadXml(false, "org/simpledbm/rss/impl/im/btree/data11nu.xml");
        doNewRedistribute(false, false);
        doValidateTree("org/simpledbm/rss/impl/im/btree/testNewRedistribute_i.xml");
    }

    public void testSearchIssue64() throws Exception {
        doInitContainer();
        doLoadXml(false, "org/simpledbm/rss/impl/im/btree/dataIssue64.xml");
        doSearchIssue64();
    }

    public void testSimpleInsertAbort() throws Exception {
        doInitContainer();
        doLoadXml(false, "org/simpledbm/rss/impl/im/btree/data3nul.xml");
        doSingleInsert(false, false, "a", "1",
                "org/simpledbm/rss/impl/im/btree/testSimpleInsertAbort_1.xml",
                "org/simpledbm/rss/impl/im/btree/testSimpleInsertAbort_2.xml");
    }

    public void testSimpleInsertCommit() throws Exception {
        doInitContainer();
        doLoadXml(false, "org/simpledbm/rss/impl/im/btree/data3nul.xml");
        doSingleInsert(false, true, "a", "1",
                "org/simpledbm/rss/impl/im/btree/testSimpleInsertAbort_1.xml",
                "org/simpledbm/rss/impl/im/btree/testSimpleInsertAbort_1.xml");
    }

    public void testInsertSplitRootAbort() throws Exception {
        doInitContainer();
        // Generate a tree with just the root node which should be full
        doLoadXml(false, "org/simpledbm/rss/impl/im/btree/data4nul.xml");
        // Following should split the root node
        doSingleInsert(
                false,
                true,
                "da",
                "8",
                "org/simpledbm/rss/impl/im/btree/testInsertSplitRootAbort_1.xml",
                null);
        // Following should cause tree height increase
        doSingleInsert(
                false,
                false,
                "b1",
                "9",
                "org/simpledbm/rss/impl/im/btree/testInsertSplitRootAbort_2.xml",
                "org/simpledbm/rss/impl/im/btree/testInsertSplitRootAbort_3.xml");
    }

    public void testInsertSplitRootCommit() throws Exception {
        doInitContainer();
        // Generate a tree with just the root node which should be full
        doLoadXml(false, "org/simpledbm/rss/impl/im/btree/data4nul.xml");
        // Following should split the root node
        doSingleInsert(
                false,
                true,
                "da",
                "8",
                "org/simpledbm/rss/impl/im/btree/testInsertSplitRootAbort_1.xml",
                "org/simpledbm/rss/impl/im/btree/testInsertSplitRootAbort_1.xml");
        // Following should cause tree height increase
        doSingleInsert(
                false,
                true,
                "b1",
                "9",
                "org/simpledbm/rss/impl/im/btree/testInsertSplitRootAbort_2.xml",
                "org/simpledbm/rss/impl/im/btree/testInsertSplitRootAbort_2.xml");
    }

    public void testInsertSplitRootAbortLogical() throws Exception {
        doInitContainer();
        // Generate a tree with just the root node which should be full
        doLoadXml(false, "org/simpledbm/rss/impl/im/btree/data5nul.xml");
        // This should trigger logical undo as page will be split by
        // second insert
        doDoubleInsert(
                false,
                false,
                "g",
                "7",
                true,
                "da",
                "8",
                "org/simpledbm/rss/impl/im/btree/testInsertSplitRootAbortLogical_1.xml",
                "org/simpledbm/rss/impl/im/btree/testInsertSplitRootAbortLogical_2.xml",
                "org/simpledbm/rss/impl/im/btree/testInsertSplitRootAbortLogical_3.xml");
    }

    public void testInsertUnderflowFig13() throws Exception {
        doInitContainer();
        doLoadXml(false, "org/simpledbm/rss/impl/im/btree/data6nul.xml");
        doSingleInsert(false, true, "a0", "1");
        doValidateTree("org/simpledbm/rss/impl/im/btree/testInsertUnderflowFig13.xml");
    }

    public void testInsertUnderflowFig14() throws Exception {
        doInitContainer();
        doLoadXml(false, "org/simpledbm/rss/impl/im/btree/data6nul.xml");
        doSingleInsert(false, true, "c19", "1");
        doValidateTree("org/simpledbm/rss/impl/im/btree/testInsertUnderflowFig14.xml");
    }

    public void testInsertUnderflowFig5() throws Exception {
        doInitContainer();
        doLoadXml(false, "org/simpledbm/rss/impl/im/btree/data7nul.xml");
        doSingleInsert(false, true, "k3", "1");
        doValidateTree("org/simpledbm/rss/impl/im/btree/testInsertUnderflowFig5.xml");
    }

    public void testInsertUnderflowFig19() throws Exception {
        doInitContainer();
        doLoadXml(false, "org/simpledbm/rss/impl/im/btree/data6nul.xml");
        doSingleInsert(false, true, "k3", "1");
        doValidateTree("org/simpledbm/rss/impl/im/btree/testInsertUnderflowFig19.xml");
    }

    public void testInsertUnderflowFig15() throws Exception {
        doInitContainer();
        doLoadXml(false, "org/simpledbm/rss/impl/im/btree/data6nul.xml");
        doSingleInsert(false, true, "g19", "1");
        doValidateTree("org/simpledbm/rss/impl/im/btree/testInsertUnderflowFig15.xml");
    }

    // TODO test next key loc across a page
    public void testInsertNextKeyInNextPage() throws Exception {
        doInitContainer();
        doLoadXml(false, "org/simpledbm/rss/impl/im/btree/data7nul.xml");
        doSingleInsert(false, true, "b4", "1");
        doValidateTree("org/simpledbm/rss/impl/im/btree/testInsertNextKeyInNextPage.xml");
    }

    public void testInsertUnderflowFig17() throws Exception {
        doInitContainer();
        doLoadXml(false, "org/simpledbm/rss/impl/im/btree/data8nul.xml");
        doSingleInsert(false, true, "c0", "1");
        doValidateTree("org/simpledbm/rss/impl/im/btree/testInsertUnderflowFig17.xml");
    }

    public void testDelete1() throws Exception {
        doInitContainer();
        doLoadXml(false, "org/simpledbm/rss/impl/im/btree/data6nul.xml");
        doSingleDelete(false, true, "a1", "10");
        doValidateTree("org/simpledbm/rss/impl/im/btree/testDelete1.xml");
    }

    public void testDeleteInsert1() throws Exception {
        doInitContainer();
        doLoadXml(false, "org/simpledbm/rss/impl/im/btree/data6nul.xml");
        doDeleteInsertThreads(false, true, "a1", "10",
                "org/simpledbm/rss/impl/im/btree/testDeleteInsert1_1.xml",
                "org/simpledbm/rss/impl/im/btree/testDeleteInsert1_2.xml");
    }

    public void testDeleteInsert2() throws Exception {
        doInitContainer();
        doLoadXml(false, "org/simpledbm/rss/impl/im/btree/data6nul.xml");
        doDeleteInsertThreads(false, false, "a1", "10",
                "org/simpledbm/rss/impl/im/btree/testDeleteInsert1_1.xml", null);
    }

    public void testIssue71() throws Exception {
        doInitContainer();
        doLoadXml(false, "org/simpledbm/rss/impl/im/btree/issue71.xml");
        doFindSingleValue("b4", "24", "c1", "31");
    }

    public void testIssue71_Insert() throws Exception {
        doInitContainer();
        doLoadXml(false, "org/simpledbm/rss/impl/im/btree/issue71_insert.xml");
        doSingleInsert(false, true, "a3", "10");
        doValidateTree("org/simpledbm/rss/impl/im/btree/testIssue71_insert.xml");
    }

    /**
     * Scans the tree from a starting key to the eof.
     */
    void doFindSingleValue(String k, String l, String expectedKey,
            String expectedLoc) throws Exception {
        final BTreeDB db = new BTreeDB(platform, false);
        try {
            IndexContainer index = db.btreeMgr.getIndex(1);

            IndexKeyFactory keyFactory = (IndexKeyFactory) db.objectFactory
                    .getSingleton(TYPE_STRINGKEYFACTORY);
            LocationFactory locationFactory = (LocationFactory) db.objectFactory
                    .getSingleton(TYPE_ROWLOCATIONFACTORY);

            Transaction trx = db.trxmgr.begin(IsolationMode.READ_COMMITTED);
            try {
                IndexKey key = keyFactory.parseIndexKey(1, k);
                Location location = locationFactory.newLocation(l);

                IndexScan scan = index.openScan(trx, key, location, false);
                if (scan.fetchNext()) {
                    if (!(scan.getCurrentKey().toString().equals(expectedKey) && scan
                            .getCurrentLocation().toString()
                            .equals(expectedLoc))) {
                        fail("Found (" + scan.getCurrentKey().toString() + ", "
                                + scan.getCurrentLocation().toString()
                                + ") instead of (" + expectedKey + ","
                                + expectedLoc + ")");
                    }
                    scan.fetchCompleted(true);
                }
                scan.close();
            } finally {
                trx.abort();
            }
        } finally {
            db.shutdown();
        }
    }

    public void testScan1() throws Exception {
        doInitContainer();
        doLoadXml(false, "org/simpledbm/rss/impl/im/btree/data6nul.xml");
        ScanResult[] scanResults = new ScanResult[] {
                new ScanResult("a1", "10"), new ScanResult("a2", "11"),
                new ScanResult("b1", "21"), new ScanResult("b2", "22"),
                new ScanResult("b3", "23"), new ScanResult("b4", "24"),
                new ScanResult("c1", "31"), new ScanResult("c2", "32"),
                new ScanResult("d1", "41"), new ScanResult("d2", "42"),
                new ScanResult("d3", "43"), new ScanResult("d4", "44"),
                new ScanResult("e1", "51"), new ScanResult("e2", "52"),
                new ScanResult("e3", "53"), new ScanResult("e4", "54"),
                new ScanResult("f1", "61"), new ScanResult("f2", "62"),
                new ScanResult("f3", "63"), new ScanResult("f4", "64"),
                new ScanResult("g1", "71"), new ScanResult("g2", "72"),
                new ScanResult("h1", "81"), new ScanResult("h2", "82"),
                new ScanResult("h3", "83"), new ScanResult("h4", "84"),
                new ScanResult("i1", "91"), new ScanResult("i2", "92"),
                new ScanResult("j1", "101"), new ScanResult("j2", "102"),
                new ScanResult("j3", "103"), new ScanResult("j4", "104"),
                new ScanResult("k1", "111"), new ScanResult("k2", "112"),
                new ScanResult("<INFINITY>", "999") };
        doScanTree(false, false, "a1", "10", scanResults);
    }

    public void testScan2() throws Exception {
        doInitContainer();
        doLoadXml(false, "org/simpledbm/rss/impl/im/btree/data6nul.xml");
        ScanResult[] scanResults = new ScanResult[] {
                new ScanResult("a1", "10"), new ScanResult("a2", "11"),
                new ScanResult("b1", "21"), new ScanResult("b2", "22"),
                new ScanResult("b3", "23"), new ScanResult("b4", "24"),
                new ScanResult("c1", "31"), new ScanResult("c2", "32"),
                new ScanResult("d1", "41"), new ScanResult("d2", "42"),
                new ScanResult("d3", "43"), new ScanResult("d4", "44"),
                new ScanResult("e1", "51"), new ScanResult("e2", "52"),
                new ScanResult("e3", "53"), new ScanResult("e4", "54"),
                new ScanResult("f1", "61"), new ScanResult("f2", "62"),
                new ScanResult("f3", "63"), new ScanResult("f4", "64"),
                new ScanResult("g1", "71"), new ScanResult("g2", "72"),
                new ScanResult("h1", "81"), new ScanResult("h2", "82"),
                new ScanResult("h3", "83"), new ScanResult("h4", "84"),
                new ScanResult("i1", "91"), new ScanResult("i2", "92"),
                new ScanResult("j1", "101"), new ScanResult("j2", "102"),
                new ScanResult("j3", "103"), new ScanResult("j4", "104"),
                new ScanResult("k1", "111"), new ScanResult("k2", "112"),
                new ScanResult("<INFINITY>", "999") };
        ScanResult[] scanResults2 = new ScanResult[] {
                new ScanResult("a1", "10"), new ScanResult("a2", "11"),
                new ScanResult("b1", "21"), new ScanResult("b2", "22"),
                new ScanResult("b3", "23"), new ScanResult("b4", "24"),
                new ScanResult("c1", "31"), new ScanResult("c2", "32"),
                new ScanResult("d1", "41"), new ScanResult("d2", "42"),
                new ScanResult("d3", "43"), new ScanResult("d4", "44"),
                new ScanResult("e1", "51"), new ScanResult("e2", "52"),
                new ScanResult("e3", "53"), new ScanResult("e4", "54"),
                new ScanResult("f1", "61"), new ScanResult("f2", "62"),
                new ScanResult("f4", "64"), new ScanResult("g1", "71"),
                new ScanResult("g2", "72"), new ScanResult("h1", "81"),
                new ScanResult("h2", "82"), new ScanResult("h3", "83"),
                new ScanResult("h4", "84"), new ScanResult("i1", "91"),
                new ScanResult("i2", "92"), new ScanResult("j1", "101"),
                new ScanResult("j2", "102"), new ScanResult("j3", "103"),
                new ScanResult("j4", "104"), new ScanResult("k1", "111"),
                new ScanResult("k2", "112"),
                new ScanResult("<INFINITY>", "999") };
        doScanAndDelete(false, false, "a1", "10");
        doScanTree(false, false, "a1", "10", scanResults);
        doDeleteAndScanThreads(false, true, "f3", "63", scanResults2);
    }

    public void testScan3() throws Exception {
        ScanResult[] scanResults = new ScanResult[] {
                new ScanResult("a1", "10"), new ScanResult("a2", "11"),
                new ScanResult("b1", "21"), new ScanResult("b2", "22"),
                new ScanResult("b3", "23"), new ScanResult("b4", "24"),
                new ScanResult("c1", "31"), new ScanResult("c2", "32"),
                new ScanResult("d1", "41"), new ScanResult("d2", "42"),
                new ScanResult("d3", "43"), new ScanResult("d4", "44"),
                new ScanResult("e1", "51"), new ScanResult("e2", "52"),
                new ScanResult("e3", "53"), new ScanResult("e4", "54"),
                new ScanResult("f1", "61"), new ScanResult("f2", "62"),
                new ScanResult("f3", "63"), new ScanResult("f4", "64"),
                new ScanResult("g1", "71"), new ScanResult("g2", "72"),
                new ScanResult("h1", "81"), new ScanResult("h2", "82"),
                new ScanResult("h3", "83"), new ScanResult("h4", "84"),
                new ScanResult("i1", "91"), new ScanResult("i2", "92"),
                new ScanResult("j1", "101"), new ScanResult("j2", "102"),
                new ScanResult("j3", "103"), new ScanResult("j4", "104"),
                new ScanResult("k1", "111"), new ScanResult("k2", "112"),
                new ScanResult("<INFINITY>", "999") };
        doInitContainer();
        doLoadXml(false, "org/simpledbm/rss/impl/im/btree/data6nul.xml");
        doDeleteAndScanThreads(false, false, "f3", "63", scanResults);
    }

    public void testScan4() throws Exception {
        ScanResult[] scanResults = new ScanResult[] {
                new ScanResult("a1", "10"), new ScanResult("a2", "11"),
                new ScanResult("b1", "21"), new ScanResult("b2", "22"),
                new ScanResult("b3", "23"), new ScanResult("b4", "24"),
                new ScanResult("c1", "31"), new ScanResult("c2", "32"),
                new ScanResult("d1", "41"), new ScanResult("d2", "42"),
                new ScanResult("d3", "43"), new ScanResult("d4", "44"),
                new ScanResult("e1", "51"), new ScanResult("e2", "52"),
                new ScanResult("e3", "53"), new ScanResult("e4", "54"),
                new ScanResult("f1", "61"), new ScanResult("f2", "62"),
                new ScanResult("f3", "63"), new ScanResult("f4", "64"),
                new ScanResult("g1", "71"), new ScanResult("g2", "72"),
                new ScanResult("h1", "81"), new ScanResult("h2", "82"),
                new ScanResult("h3", "83"), new ScanResult("h4", "84"),
                new ScanResult("i1", "91"), new ScanResult("i2", "92"),
                new ScanResult("j1", "101"), new ScanResult("j2", "102"),
                new ScanResult("j3", "103"), new ScanResult("j4", "104"),
                new ScanResult("k1", "111"), new ScanResult("k2", "112"),
                new ScanResult("<INFINITY>", "999") };
        doInitContainer();
        doLoadXml(false, "org/simpledbm/rss/impl/im/btree/data6nul.xml");
        doScanAndDeleteThreads(false, false, "f3", "63", scanResults);
    }

    public void testCursorStateAfterRollback() throws Exception {
        doInitContainer();
        doLoadXml(false, "org/simpledbm/rss/impl/im/btree/data6nul.xml");
        doTestCursorStateAfterRollbackToSavepoint(false, false, "a1", "10");
        doTestCursorStateAfterRollbackToSavepoint2(false, false, "a1", "10");
    }

    /**
     * This test scans and deletes all keys from the BTree as a single
     * transaction. It completes without committing or aborting the transaction.
     * At next restart, the expected behaviour is that the tree will be restored
     * because the delete transaction will be rolled back.
     */
    public void testScanDeleteCrash() throws Exception {
        doInitContainer();
        doLoadXml(false, "org/simpledbm/rss/impl/im/btree/data6nul.xml");
        doScanAndDelete(false, false, "a1", "10");
        ScanResult[] scanResults = new ScanResult[] {
                new ScanResult("a1", "10"), new ScanResult("a2", "11"),
                new ScanResult("b1", "21"), new ScanResult("b2", "22"),
                new ScanResult("b3", "23"), new ScanResult("b4", "24"),
                new ScanResult("c1", "31"), new ScanResult("c2", "32"),
                new ScanResult("d1", "41"), new ScanResult("d2", "42"),
                new ScanResult("d3", "43"), new ScanResult("d4", "44"),
                new ScanResult("e1", "51"), new ScanResult("e2", "52"),
                new ScanResult("e3", "53"), new ScanResult("e4", "54"),
                new ScanResult("f1", "61"), new ScanResult("f2", "62"),
                new ScanResult("f3", "63"), new ScanResult("f4", "64"),
                new ScanResult("g1", "71"), new ScanResult("g2", "72"),
                new ScanResult("h1", "81"), new ScanResult("h2", "82"),
                new ScanResult("h3", "83"), new ScanResult("h4", "84"),
                new ScanResult("i1", "91"), new ScanResult("i2", "92"),
                new ScanResult("j1", "101"), new ScanResult("j2", "102"),
                new ScanResult("j3", "103"), new ScanResult("j4", "104"),
                new ScanResult("k1", "111"), new ScanResult("k2", "112"),
                new ScanResult("<INFINITY>", "999") };
        doScanTree(false, false, "a1", "10", scanResults);
    }

    /**
     * This test loads a set of sorted data, and then scans the tree to verify
     * that the tree contains the data in the same sort order.
     */
    public void testInsertInOrder() throws Exception {
        ScanResult[] inserts = new ScanResult[] { new ScanResult("a1", "10"),
                new ScanResult("a2", "11"), new ScanResult("b1", "21"),
                new ScanResult("b2", "22"), new ScanResult("b3", "23"),
                new ScanResult("b4", "24"), new ScanResult("c1", "31"),
                new ScanResult("c2", "32"), new ScanResult("d1", "41"),
                new ScanResult("d2", "42"), new ScanResult("d3", "43"),
                new ScanResult("d4", "44"), new ScanResult("e1", "51"),
                new ScanResult("e2", "52"), new ScanResult("e3", "53"),
                new ScanResult("e4", "54"), new ScanResult("f1", "61"),
                new ScanResult("f2", "62"), new ScanResult("f3", "63"),
                new ScanResult("f4", "64"), new ScanResult("g1", "71"),
                new ScanResult("g2", "72"), new ScanResult("h1", "81"),
                new ScanResult("h2", "82"), new ScanResult("h3", "83"),
                new ScanResult("h4", "84"), new ScanResult("i1", "91"),
                new ScanResult("i2", "92"), new ScanResult("j1", "101"),
                new ScanResult("j2", "102"), new ScanResult("j3", "103"),
                new ScanResult("j4", "104"), new ScanResult("k1", "111"),
                new ScanResult("k2", "112") };
        ScanResult[] scanResults = new ScanResult[] {
                new ScanResult("a1", "10"), new ScanResult("a2", "11"),
                new ScanResult("b1", "21"), new ScanResult("b2", "22"),
                new ScanResult("b3", "23"), new ScanResult("b4", "24"),
                new ScanResult("c1", "31"), new ScanResult("c2", "32"),
                new ScanResult("d1", "41"), new ScanResult("d2", "42"),
                new ScanResult("d3", "43"), new ScanResult("d4", "44"),
                new ScanResult("e1", "51"), new ScanResult("e2", "52"),
                new ScanResult("e3", "53"), new ScanResult("e4", "54"),
                new ScanResult("f1", "61"), new ScanResult("f2", "62"),
                new ScanResult("f3", "63"), new ScanResult("f4", "64"),
                new ScanResult("g1", "71"), new ScanResult("g2", "72"),
                new ScanResult("h1", "81"), new ScanResult("h2", "82"),
                new ScanResult("h3", "83"), new ScanResult("h4", "84"),
                new ScanResult("i1", "91"), new ScanResult("i2", "92"),
                new ScanResult("j1", "101"), new ScanResult("j2", "102"),
                new ScanResult("j3", "103"), new ScanResult("j4", "104"),
                new ScanResult("k1", "111"), new ScanResult("k2", "112"),
                new ScanResult("<INFINITY>", "0") };
        doInitContainer2();
        doLoadData(inserts);
        doScanTree(true, false, "a1", "10", scanResults);
    }

    /**
     * This test loads a set of sorted data from a file. Scans the tree and
     * verifies that the scan order matches the sort order in the file. It then
     * does a find for each key and verifies that all finds succeed. The data
     * set is large enough to cause the container to be extended.
     */
    public void testInsertInOrderFromFile() throws Exception {
        doInitContainer2();
        doLoadData("org/simpledbm/rss/impl/im/btree/data1.txt");
        doScanTree("org/simpledbm/rss/impl/im/btree/data1.txt");
        doFindInTree("org/simpledbm/rss/impl/im/btree/data1.txt");
    }

    /**
     * Tests the phantom record scenario as described in TPCT. Suppose that a
     * file has sorted list of records with key values w, y, z. There are 4
     * operations of interest:
     * <ol>
     * <li>Read unique. Read a unique record (say X), given its key.</li>
     * <li>Read next. Read the next record, Y, after the record W.</li>
     * <li>Insert. Insert record X between W and Y.</li>
     * <li>Delete. Delete record Y.</li>
     * </ol>
     * <p>
     * Phantom records with keys X and Y arise in the following cases.
     * </p>
     * <p>
     * If transaction T performs a read unique of record X, and it is not found,
     * T must prevent others from inserting phantom record X until T commits.
     * </p>
     * <p>
     * If T is at record W and does a read next to get record Y, then W and Y
     * cannot change; in addition, no one may insert a new record (phantom
     * record X) between W and Y, until T commits.
     * </p>
     * <p>
     * If T deletes record Y, no other transaction should insert a phantom Y,
     * until T commits. In addition no other transaction should notice that the
     * original Y is missing and that Z is now immediately after X, until T
     * commits.
     * </p>
     */
    public void testPhantomRecords1() throws Exception {
        doInitContainer2();
        doLoadData("org/simpledbm/rss/impl/im/btree/data2.txt");
        doReadUniqueX();
        ScanResult[] scanResults = new ScanResult[] { new ScanResult("w", "1"),
                new ScanResult("x", "2"), new ScanResult("y", "3"),
                new ScanResult("z", "4"), new ScanResult("<INFINITY>", "0") };
        doScanTree(true, false, "w", "1", scanResults);
    }

    public void testPhantomRecords2() throws Exception {
        doInitContainer2();
        doLoadData("org/simpledbm/rss/impl/im/btree/data2.txt");
        doReadUniqueX2();
        ScanResult[] scanResults = new ScanResult[] { new ScanResult("w", "1"),
                new ScanResult("x", "2"), new ScanResult("x1", "21"),
                new ScanResult("y", "3"), new ScanResult("z", "4"),
                new ScanResult("<INFINITY>", "0") };
        doScanTree(true, false, "w", "1", scanResults);
    }

    class DataLoaderThread implements Runnable {

        final String filename;

        final BTreeDB db;

        int count = 0;

        public DataLoaderThread(final BTreeDB db, String filename) {
            this.db = db;
            this.filename = filename;
        }

        void doLoadData() throws Exception {

            BufferedReader reader = new BufferedReader(new InputStreamReader(
                    Thread.currentThread().getContextClassLoader()
                            .getResourceAsStream(filename)));
            try {
                IndexContainer index = db.btreeMgr.getIndex(1);

                IndexKeyFactory keyFactory = (IndexKeyFactory) db.objectFactory
                        .getSingleton(TYPE_STRINGKEYFACTORY);
                LocationFactory locationFactory = (LocationFactory) db.objectFactory
                        .getSingleton(TYPE_ROWLOCATIONFACTORY);

                String line = reader.readLine();
                int i = 1;
                while (line != null) {
                    String k = line.trim();
                    IndexKey key = keyFactory.parseIndexKey(1, k);
                    RowLocation location = (RowLocation) locationFactory
                            .newLocation();
                    location.loc = i++;
                    while (true) {
                        Transaction trx = db.trxmgr
                                .begin(IsolationMode.SERIALIZABLE);
                        boolean okay = false;
                        try {
                            // System.out.println("Inserting (" + key + ", " +
                            // location
                            // + ")");
                            trx.acquireLock(location, LockMode.EXCLUSIVE,
                                    LockDuration.COMMIT_DURATION);
                            index.insert(trx, key, location);
                            // System.out.println(Thread.currentThread() + ":
                            // inserted " + k);
                            okay = true;
                        } catch (LockDeadlockException e) {
                            // assume deadlock
                            e.printStackTrace();
                        } catch (UniqueConstraintViolationException e) {
                            break;
                        } finally {
                            if (okay)
                                trx.commit();
                            else
                                trx.abort();
                        }
                        if (okay) {
                            break;
                        }
                    }
                    line = reader.readLine();
                }
                count = i - 1;
            } finally {
                reader.close();
            }
        }

        public void run() {
            try {
                doLoadData();
            } catch (Exception e) {
                e.printStackTrace();
                TestBTreeManager.this
                        .setThreadFailed(Thread.currentThread(), e);
            }
        }
    }

    class DataDeleterThread implements Runnable {

        final String filename;

        final BTreeDB db;

        int count = 0;

        boolean doCommit;

        public DataDeleterThread(final BTreeDB db, String filename,
                boolean doCommit) {
            this.db = db;
            this.filename = filename;
            this.doCommit = doCommit;
        }

        void doLoadData() throws Exception {

            BufferedReader reader = new BufferedReader(new InputStreamReader(
                    Thread.currentThread().getContextClassLoader()
                            .getResourceAsStream(filename)));
            try {
                IndexContainer index = db.btreeMgr.getIndex(1);

                IndexKeyFactory keyFactory = (IndexKeyFactory) db.objectFactory
                        .getSingleton(TYPE_STRINGKEYFACTORY);
                LocationFactory locationFactory = (LocationFactory) db.objectFactory
                        .getSingleton(TYPE_ROWLOCATIONFACTORY);

                String line = reader.readLine();
                int i = 1;
                while (line != null) {
                    String k = line.trim();
                    IndexKey key = keyFactory.parseIndexKey(1, k);
                    RowLocation location = (RowLocation) locationFactory
                            .newLocation();
                    location.loc = i++;
                    while (true) {
                        Transaction trx = db.trxmgr
                                .begin(IsolationMode.SERIALIZABLE);
                        boolean okay = false;
                        try {
                            // System.out.println("Inserting (" + key + ", " +
                            // location
                            // + ")");
                            trx.acquireLock(location, LockMode.EXCLUSIVE,
                                    LockDuration.COMMIT_DURATION);
                            index.delete(trx, key, location);
                            // System.out.println(Thread.currentThread() + ":
                            // inserted " + k);
                            okay = true;
                        } catch (LockDeadlockException e) {
                            // assume deadlock
                            e.printStackTrace();
                        } finally {
                            if (okay && doCommit) {
                                trx.commit();
                                count++;
                            } else
                                trx.abort();
                        }
                        if (okay) {
                            break;
                        }
                    }
                    line = reader.readLine();
                }
            } finally {
                reader.close();
            }
        }

        public void run() {
            try {
                doLoadData();
            } catch (Exception e) {
                e.printStackTrace();
                TestBTreeManager.this
                        .setThreadFailed(Thread.currentThread(), e);
            }
        }
    }

    int doConcurrentInserts(String file1, String file2) throws Exception {
        final BTreeDB db = new BTreeDB(platform, false);
        try {
            DataLoaderThread d1 = new DataLoaderThread(db, file1);
            DataLoaderThread d2 = new DataLoaderThread(db, file2);
            Thread t1 = new Thread(d1, "T1");
            Thread t2 = new Thread(d2, "T2");

            t1.start();
            t2.start();

            t1.join();
            t2.join();
            checkThreadFailures();
            System.out.println("Inserted " + (d1.count + d2.count) + " keys");
            return d1.count + d2.count;
        } finally {
            db.shutdown();
        }
    }

    int doConcurrentDeletes(String file1, String file2) throws Exception {
        final BTreeDB db = new BTreeDB(platform, false);
        try {
            DataDeleterThread d1 = new DataDeleterThread(db, file1, true);
            DataDeleterThread d2 = new DataDeleterThread(db, file2, false);
            Thread t1 = new Thread(d1, "T1");
            Thread t2 = new Thread(d2, "T2");

            t1.start();
            t2.start();

            t1.join();
            t2.join();
            checkThreadFailures();
            System.out.println("Deleted " + (d1.count + d2.count) + " keys");
            return d1.count + d2.count;
        } finally {
            db.shutdown();
        }
    }

    /**
     * Scans the tree from a starting key to the eof.
     */
    void doFindInTree2(String filename) throws Exception {
        BufferedReader reader = new BufferedReader(new InputStreamReader(Thread
                .currentThread().getContextClassLoader().getResourceAsStream(
                        filename)));
        final BTreeDB db = new BTreeDB(platform, false);
        try {
            IndexContainer index = db.btreeMgr.getIndex(1);

            IndexKeyFactory keyFactory = (IndexKeyFactory) db.objectFactory
                    .getSingleton(TYPE_STRINGKEYFACTORY);
            LocationFactory locationFactory = (LocationFactory) db.objectFactory
                    .getSingleton(TYPE_ROWLOCATIONFACTORY);

            String line = reader.readLine();
            Transaction trx = db.trxmgr.begin(IsolationMode.SERIALIZABLE);
            try {
                int i = 1;
                while (line != null) {
                    String k = line.trim();
                    IndexKey key = keyFactory.parseIndexKey(1, k);
                    RowLocation location = (RowLocation) locationFactory
                            .newLocation();
                    location.loc = i++;
                    IndexScan scan = index.openScan(trx, key, location, false);
                    if (scan.fetchNext()) {
                        // System.out.println("new FindResult(\"" +
                        // scan.getCurrentKey() + "\", \"" +
                        // scan.getCurrentLocation() + "\"),");
                        if (!(key.toString().equals(
                                scan.getCurrentKey().toString()) && location
                                .toString().equals(
                                        scan.getCurrentLocation().toString()))) {
                            fail("Find failed for (" + key + ", " + location
                                    + ")");
                        }
                        // assertEquals(key.toString(), scan
                        // .getCurrentKey()
                        // .toString());
                        // assertEquals(location.toString(), scan
                        // .getCurrentLocation()
                        // .toString());
                        scan.fetchCompleted(true);
                    } else {
                        fail("Find failed for (" + key + ", " + location + ")");
                    }
                    scan.close();
                    line = reader.readLine();
                }
            } finally {
                trx.abort();
            }
        } finally {
            reader.close();
            db.shutdown();
        }
    }

    /**
     * Scans the tree from a starting key to the eof. Verifies that the keys are
     * in sorted order.
     */
    int doDumpTree(String filename) throws Exception {
        // BufferedWriter writer = new BufferedWriter(new FileWriter(
        // filename));
        final BTreeDB db = new BTreeDB(platform, false);
        int count = 0;
        try {
            IndexContainer index = db.btreeMgr.getIndex(1);

            IndexKeyFactory keyFactory = (IndexKeyFactory) db.objectFactory
                    .getSingleton(TYPE_STRINGKEYFACTORY);
            LocationFactory locationFactory = (LocationFactory) db.objectFactory
                    .getSingleton(TYPE_ROWLOCATIONFACTORY);

            Transaction trx = db.trxmgr.begin(IsolationMode.READ_COMMITTED);
            try {
                IndexKey key = keyFactory.parseIndexKey(1, " ");
                RowLocation location = (RowLocation) locationFactory
                        .newLocation();
                location.loc = 1;
                IndexScan scan = index.openScan(trx, key, location, false);
                String prevKey = null;
                try {
                    while (scan.fetchNext()) {
                        if (scan.isEof()) {
                            break;
                        }
                        count++;
                        // writer.write(scan.getCurrentKey() + ","
                        // + scan.getCurrentLocation() + "\n");
                        if (prevKey != null
                                && !scan.getCurrentKey().toString().equals(
                                        StringKey.MAX_KEY)) {
                            assertTrue(scan.getCurrentKey().toString()
                                    .compareTo(prevKey) > 0);
                        }
                        prevKey = scan.getCurrentKey().toString();
                        scan.fetchCompleted(true);
                    }
                } finally {
                    scan.close();
                }
            } finally {
                trx.abort();
            }
        } finally {
            // writer.close();
            db.shutdown();
        }
        System.out.println("Number of keys found = " + count);
        return count;
    }

    void doIsolationTest_ReadCommitted() throws Exception {
        final BTreeDB db = new BTreeDB(platform, false);
        try {
            int containerId = 1;
            IndexContainer index = db.btreeMgr.getIndex(containerId);

            IndexKeyFactory keyFactory = (IndexKeyFactory) db.objectFactory
                    .getSingleton(TYPE_STRINGKEYFACTORY);
            LocationFactory locationFactory = (LocationFactory) db.objectFactory
                    .getSingleton(TYPE_ROWLOCATIONFACTORY);

            /*
             * Scan the tree with lock isolation mode of READ_COMMITTED and
             * verify locks.
             */
            Transaction trx = db.trxmgr.begin(IsolationMode.READ_COMMITTED);
            try {
                IndexKey key = keyFactory.parseIndexKey(containerId, " ");
                RowLocation location = (RowLocation) locationFactory
                        .newLocation();
                location.loc = 1;
                IndexScan scan = index.openScan(trx, key, location, false);
                Location prevLocation = null;
                try {
                    int i = 0;
                    while (scan.fetchNext()) {
                        if (scan.isEof()) {
                            break;
                        }
                        assertEquals(LockMode.SHARED, trx.hasLock(scan
                                .getCurrentLocation()));
                        if (prevLocation != null) {
                            assertEquals(LockMode.NONE, trx
                                    .hasLock(prevLocation));
                        }
                        prevLocation = scan.getCurrentLocation();
                        scan.fetchCompleted(true);
                        //						assertEquals(LockMode.NONE, trx.hasLock(prevLocation));
                        i++;
                        if (i == 10)
                            break;
                    }
                } finally {
                    scan.close();
                }
                int count = ((TransactionManagerImpl.TransactionImpl) trx)
                        .countLocks();
                assertEquals(0, count);
            } finally {
                trx.abort();
            }
        } finally {
            db.shutdown();
        }
    }

    void doIsolationTest_CursorStability() throws Exception {
        final BTreeDB db = new BTreeDB(platform, false);
        try {
            int containerId = 1;
            IndexContainer index = db.btreeMgr.getIndex(containerId);

            IndexKeyFactory keyFactory = (IndexKeyFactory) db.objectFactory
                    .getSingleton(TYPE_STRINGKEYFACTORY);
            LocationFactory locationFactory = (LocationFactory) db.objectFactory
                    .getSingleton(TYPE_ROWLOCATIONFACTORY);

            /*
             * Scan the tree with lock isolation mode of CURSOR_STABILITY and
             * verify locks.
             */
            Transaction trx = db.trxmgr.begin(IsolationMode.CURSOR_STABILITY);
            try {
                IndexKey key = keyFactory.parseIndexKey(containerId, " ");
                RowLocation location = (RowLocation) locationFactory
                        .newLocation();
                location.loc = 1;
                IndexScan scan = index.openScan(trx, key, location, false);
                Location prevLocation = null;
                try {
                    int i = 0;
                    while (scan.fetchNext()) {
                        if (scan.isEof()) {
                            break;
                        }
                        assertEquals(LockMode.SHARED, trx.hasLock(scan
                                .getCurrentLocation()));
                        if (prevLocation != null) {
                            assertEquals(LockMode.NONE, trx
                                    .hasLock(prevLocation));
                        }
                        prevLocation = scan.getCurrentLocation();
                        scan.fetchCompleted(true);
                        //						assertEquals(LockMode.SHARED, trx.hasLock(prevLocation));
                        i++;
                        if (i == 10)
                            break;
                    }
                } finally {
                    scan.close();
                }
                int count = ((TransactionManagerImpl.TransactionImpl) trx)
                        .countLocks();
                assertEquals(0, count);
            } finally {
                trx.abort();
            }
        } finally {
            db.shutdown();
        }
    }

    void doIsolationTest_RepeatableRead(boolean updateMode) throws Exception {
        final BTreeDB db = new BTreeDB(platform, false);
        try {
            int containerId = 1;
            IndexContainer index = db.btreeMgr.getIndex(containerId);

            IndexKeyFactory keyFactory = (IndexKeyFactory) db.objectFactory
                    .getSingleton(TYPE_STRINGKEYFACTORY);
            LocationFactory locationFactory = (LocationFactory) db.objectFactory
                    .getSingleton(TYPE_ROWLOCATIONFACTORY);

            /*
             * Scan the tree with lock isolation mode of CURSOR_STABILITY and
             * verify locks.
             */
            Transaction trx = db.trxmgr.begin(IsolationMode.REPEATABLE_READ);
            try {
                IndexKey key = keyFactory.parseIndexKey(containerId, " ");
                RowLocation location = (RowLocation) locationFactory
                        .newLocation();
                location.loc = 1;
                IndexScan scan = index.openScan(trx, key, location, updateMode);
                Location prevLocation = null;
                try {
                    int i = 0;
                    LockMode mode = LockMode.SHARED;
                    if (updateMode) {
                        mode = LockMode.UPDATE;
                    }
                    while (scan.fetchNext()) {
                        if (scan.isEof()) {
                            break;
                        }
                        assertEquals(mode, trx.hasLock(scan
                                .getCurrentLocation()));
                        if (prevLocation != null) {
                            assertEquals(LockMode.SHARED, trx
                                    .hasLock(prevLocation));
                        }
                        prevLocation = scan.getCurrentLocation();
                        scan.fetchCompleted(true);
                        //						assertEquals(mode, trx.hasLock(prevLocation));
                        i++;
                        if (i == 10)
                            break;
                    }
                } finally {
                    scan.close();
                    int count = ((TransactionManagerImpl.TransactionImpl) trx)
                            .countLocks();
                    assertEquals(10, count);
                }
            } finally {
                trx.abort();
            }
        } finally {
            db.shutdown();
        }
    }

    /**
     * Search for a specific key and return true if found.
     */
    boolean doFindKeyLockTest(IsolationMode isolationMode, String k, int loc,
            boolean forUpdate) throws Exception {
        final BTreeDB db = new BTreeDB(platform, false);
        try {
            BTreeImpl btree = (BTreeImpl) db.btreeMgr.getIndex(1);

            IndexKey key = btree.indexItemFactory.getNewIndexKey(1, k);
            RowLocation location = (RowLocation) btree.indexItemFactory
                    .getNewLocation();
            location.loc = loc;

            /*
             * Searches for a specified key and verifies lock mode in found and
             * not found situations.
             */
            Location currentLocation = null;
            Transaction trx = db.trxmgr.begin(isolationMode);
            boolean found = false;
            int eof = 0;
            try {
                IndexScan scan = btree.openScan(trx, key, location, forUpdate);
                try {
                    if (scan.fetchNext()) {
                        currentLocation = scan.getCurrentLocation();
                        if (key.toString().equals(
                                scan.getCurrentKey().toString())
                                && location.equals(scan.getCurrentLocation())) {
                            // found
                            if (forUpdate) {
                                assertEquals(LockMode.UPDATE, trx.hasLock(scan
                                        .getCurrentLocation()));
                            } else {
                                assertEquals(LockMode.SHARED, trx.hasLock(scan
                                        .getCurrentLocation()));
                            }
                            found = true;
                        } else {
                            // not found - but IndexScan has no concept of not
                            // found
                            // so lock should be held on next key - lock is
                            // released if necessary when the next row
                            // is fetched or the scan is closed
                            if (forUpdate) {
                                assertEquals(LockMode.UPDATE, trx.hasLock(scan
                                        .getCurrentLocation()));
                            } else {
                                assertEquals(LockMode.SHARED, trx.hasLock(scan
                                        .getCurrentLocation()));
                            }
                        }
                        // do another fetch to release the lock on current key
                        scan.fetchNext();
                        // System.err.println("FOUND = " + found);
                        // System.err.println("KEY = " +
                        // scan.getCurrentKey().toString());
                        // System.err.println("LOCATION = " +
                        // scan.getCurrentLocation().toString());
                        scan.fetchCompleted(found);
                        if (trx.getIsolationMode() == IsolationMode.READ_COMMITTED
                                || trx.getIsolationMode() == IsolationMode.CURSOR_STABILITY) {
                            /*
                             * Regardless of fetch result, lock on previous key
                             * should have been released after fetchNext().
                             */
                            assertEquals(LockMode.NONE, trx
                                    .hasLock(currentLocation));
                        } else if (trx.getIsolationMode() == IsolationMode.REPEATABLE_READ) {
                            /*
                             * Lock on previous key should be held
                             */
                            assertEquals(LockMode.SHARED, trx
                                    .hasLock(currentLocation));
                        } else if (trx.getIsolationMode() == IsolationMode.SERIALIZABLE) {
                            /*
                             * Lock on previous key should have been downgraded
                             */
                            assertEquals(LockMode.SHARED, trx
                                    .hasLock(currentLocation));
                        }
                        return found;
                    } else {
                        assertTrue(scan.isEof());
                        // System.err.println("EOF");
                        // System.err.println("KEY = " +
                        // scan.getCurrentKey().toString());
                        // System.err.println("LOCATION = " +
                        // scan.getCurrentLocation().toString());
                        eof = 1;
                        return false;
                    }
                } finally {
                    if (scan != null) {
                        scan.close();
                        if (isolationMode == IsolationMode.SERIALIZABLE) {
                            // if we did not hit eof, 2 rows would be left locked
                            // even if we did hit eof, at least the eof row will be left locked.
                            int count = ((TransactionManagerImpl.TransactionImpl) trx)
                                    .countLocks();
                            assertEquals(2 - eof, count);
                        } else if (isolationMode == IsolationMode.REPEATABLE_READ) {
                            int count = ((TransactionManagerImpl.TransactionImpl) trx)
                                    .countLocks();
                            // if we did not hit EOF, we should have 2 rows locked
                            // if we did hit EOF, none of the rows would be left locked
                            assertEquals(2 - (eof == 1 ? 2 : 0), count);
                        } else {
                            // in read committed or cursor stability mode, 
                            // none of the rows will be left locked
                            int count = ((TransactionManagerImpl.TransactionImpl) trx)
                                    .countLocks();
                            assertEquals(0, count);
                        }
                    }
                }
            } finally {
                trx.abort();
            }
        } finally {
            db.shutdown();
        }
    }

    void doTestMultiThreadedInserts(String file1, String file2)
            throws Exception {
        compressKeys = true;
        largeBM = true;
        doInitContainer2();
        System.out.println("Starting inserts");
        doConcurrentInserts(file1, file2);
        System.out.println("Dumping tree");
        doDumpTree("testdata/TestBTreeManager/dump.txt");
        // doFindRubens();
        System.out.println("Doing first set of finds");
        doFindInTree2(file1);
        System.out.println("Doing second set of finds");
        doFindInTree2(file2);
        System.out.println("Starting deletes");
        doConcurrentDeletes(file1, file2);
        System.out.println("Dumping tree again");
        doDumpTree("testdata/TestBTreeManager/dump2.txt");
        System.out.println("Validating second set of finds");
        doFindInTree2(file2);
        compressKeys = false;
        largeBM = false;
    }

    /**
     * Reproduce Issue-26 - the calculation of free space is wrong when the key
     * is of leaf type and the node is an index node.
     */
    public void testCanAccomodate() {
        compressKeys = true;
        Properties p = new Properties();
        p.setProperty("logging.properties.file",
                "classpath:simpledbm.logging.properties");
        p.setProperty("logging.properties.type", "log4j");
//        final Platform platform = new PlatformImpl(p);
        final PlatformObjects po = platform
                .getPlatformObjects(IndexManager.LOGGER_NAME);
        final ObjectRegistry objectFactory = new ObjectRegistryImpl(platform, p);
        final StorageManager storageManager = new StorageManagerImpl(platform,
                p);
        final LatchFactory latchFactory = new LatchFactoryImpl(platform, p);
        final PageManager pageFactory = new PageManagerImpl(platform,
                objectFactory, storageManager, latchFactory, p);
        final SlottedPageManager spmgr = new SlottedPageManagerImpl(platform,
                objectFactory, pageFactory, p);
        objectFactory.registerSingleton(TYPE_STRINGKEYFACTORY,
                new StringKeyFactory());
        objectFactory.registerSingleton(TYPE_ROWLOCATIONFACTORY,
                new RowLocationFactory());
        BTreeIndexManagerImpl.IndexItemFactory indexHelper = new BTreeIndexManagerImpl.IndexItemFactory(
                new StringKeyFactory(), new RowLocationFactory(), false);
        SlottedPageImpl page = (SlottedPageImpl) pageFactory.getInstance(spmgr
                .getPageType(), new PageId());
        page.latchExclusive();
        BTreeIndexManagerImpl.BTreeNode.formatPage(page, TYPE_STRINGKEYFACTORY,
                TYPE_ROWLOCATIONFACTORY, false, indexHelper.isUnique(), 0);
        BTreeNode node = new BTreeNode(po, indexHelper, page);
        for (int i = 1; i < 145; i++) {
            node.insert(i, generateKey(indexHelper,
                    "SimpleDBM needs to be totally bug free" + i, i, i, false));
        }
        // System.out.println(page);
        IndexItem key = generateKey(indexHelper, "012345678901234", 0, 0, true);
        int len = key.getStoredLength();
        // System.out.println("key requires " + len + " bytes");
        // it may seem we have space 
        assertTrue(page.getFreeSpace() - page.getSlotOverhead() > len);
        // but we cannot because no space for child pointer
        assertFalse(node.canAccomodate(key));
        page.unlatchExclusive();
        compressKeys = false;
    }

    /**
     * Test search operations within a node
     */
    public void testNodeSearch() {
        Properties p = new Properties();
        p.setProperty("logging.properties.file",
                "classpath:simpledbm.logging.properties");
        p.setProperty("logging.properties.type", "log4j");
//        final Platform platform = new PlatformImpl(p);
        final PlatformObjects po = platform
                .getPlatformObjects(IndexManager.LOGGER_NAME);
        final ObjectRegistry objectFactory = new ObjectRegistryImpl(platform, p);
        final StorageManager storageManager = new StorageManagerImpl(platform,
                p);
        final LatchFactory latchFactory = new LatchFactoryImpl(platform, p);
        final PageManager pageFactory = new PageManagerImpl(platform,
                objectFactory, storageManager, latchFactory, p);
        final SlottedPageManager spmgr = new SlottedPageManagerImpl(platform,
                objectFactory, pageFactory, p);
        objectFactory.registerSingleton(TYPE_STRINGKEYFACTORY,
                new StringKeyFactory());
        objectFactory.registerSingleton(TYPE_ROWLOCATIONFACTORY,
                new RowLocationFactory());
        BTreeIndexManagerImpl.IndexItemFactory indexHelper = new BTreeIndexManagerImpl.IndexItemFactory(
                new StringKeyFactory(), new RowLocationFactory(), false);
        SlottedPageImpl page = (SlottedPageImpl) pageFactory.getInstance(spmgr
                .getPageType(), new PageId());
        page.latchExclusive();
        try {
            BTreeNode.formatPage(page, TYPE_STRINGKEYFACTORY,
                    TYPE_ROWLOCATIONFACTORY, false, indexHelper.isUnique(), 0);
            BTreeNode node = new BTreeNode(po, indexHelper, page);
            // Equal keys with locations 2, 4 and 6 form ordered child links.
            for (int i = 1; i <= 3; i++) {
                node.insert(i, generateKey(indexHelper, "a", i * 2, i + 10, false));
            }
            node.header.keyCount = 3;
            node.updateHeader();
            for (int loc = 1; loc <= 6; loc++) {
                IndexItem key = generateKey(indexHelper, "a", loc, -1, true);
                SearchResult sr = node.search(key);
                int expected = (loc + 1) / 2;
                assertEquals(expected, sr.k);
                assertEquals(loc % 2 == 0, sr.exactMatch);
                assertEquals(expected + 10, node.findChildPage(key));
            }
            assertEquals(SearchResult.KEY_OUT_OF_BOUNDS,
                    node.search(generateKey(indexHelper, "a", 7, -1, true)).k);
        } finally {
            page.unlatchExclusive();
        }
    }

    void doKeyInsert(boolean testUnique, boolean commit, String k, String loc)
            throws Exception {
        final BTreeDB db = new BTreeDB(platform, false);
        try {
            final BTreeImpl btree = db.btreeMgr.getBTreeImpl(1,
                    TYPE_STRINGKEYFACTORY, TYPE_ROWLOCATIONFACTORY, testUnique);

            IndexKeyFactory keyFactory = (IndexKeyFactory) db.objectFactory
                    .getSingleton(TYPE_STRINGKEYFACTORY);
            LocationFactory locationFactory = (LocationFactory) db.objectFactory
                    .getSingleton(TYPE_ROWLOCATIONFACTORY);
            IndexKey key = keyFactory.parseIndexKey(1, k);
            Location location = locationFactory.newLocation(loc);
            Transaction trx = db.trxmgr.begin(IsolationMode.SERIALIZABLE);
            boolean okay = false;
            try {
                // System.out.println("--> INSERTING KEY");
                btree.insert(trx, key, location);
                okay = true;
            } finally {
                if (okay && commit) {
                    // System.out.println("--> COMMITTING INSERT");
                    trx.commit();
                } else {
                    // System.out.println("--> ABORTING INSERT");
                    trx.abort();
                }
            }
        } finally {
            db.shutdown();
        }
    }

    public void testUniqueConstraintViolation() throws Exception {
        doInitContainer2();
        doLoadData("org/simpledbm/rss/impl/im/btree/data1.txt");
        try {
            doKeyInsert(true, true, "ai", "10");
            fail("Unique constraint failed to work");
        } catch (UniqueConstraintViolationException e) {
            // okay
            e.printStackTrace();
        }
    }

    /**
     * Tests various concurrent activities.
     */
    public void testMultiThreadedInserts() throws Exception {
        doTestMultiThreadedInserts("org/simpledbm/rss/impl/im/btree/english.0",
                "org/simpledbm/rss/impl/im/btree/english.1");
    }

    public void testMultiThreadedInsertsRandom() throws Exception {
        doTestMultiThreadedInserts("org/simpledbm/rss/impl/im/btree/random.0",
                "org/simpledbm/rss/impl/im/btree/random.1");
    }

    public void testMultiThreadedInsertsDescending() throws Exception {
        doTestMultiThreadedInserts("org/simpledbm/rss/impl/im/btree/reverse.0",
                "org/simpledbm/rss/impl/im/btree/reverse.1");
    }

    public void testIsolation() throws Exception {
        ScanResult[] inserts = new ScanResult[] { new ScanResult("a1", "10"),
                new ScanResult("a2", "11"), new ScanResult("b1", "21"),
                new ScanResult("b2", "22"), new ScanResult("b3", "23"),
                new ScanResult("b4", "24"), new ScanResult("c1", "31"),
                new ScanResult("c2", "32"), new ScanResult("d1", "41"),
                new ScanResult("d2", "42"), new ScanResult("d3", "43"),
                new ScanResult("d4", "44"), new ScanResult("e1", "51"),
                new ScanResult("e2", "52"), new ScanResult("e3", "53"),
                new ScanResult("e4", "54"), new ScanResult("f1", "61"),
                new ScanResult("f2", "62"), new ScanResult("f3", "63"),
                new ScanResult("f4", "64"), new ScanResult("g1", "71"),
                new ScanResult("g2", "72"), new ScanResult("h1", "81"),
                new ScanResult("h2", "82"), new ScanResult("h3", "83"),
                new ScanResult("h4", "84"), new ScanResult("i1", "91"),
                new ScanResult("i2", "92"), new ScanResult("j1", "101"),
                new ScanResult("j2", "102"), new ScanResult("j3", "103"),
                new ScanResult("j4", "104"), new ScanResult("k1", "111"),
                new ScanResult("k2", "112") };
        doInitContainer2();
        doLoadData(inserts);

        // next key locking and lock release test for various isolation modes
        doIsolationTest_ReadCommitted();
        doIsolationTest_CursorStability();
        doIsolationTest_RepeatableRead(false);
        doIsolationTest_RepeatableRead(true);

        // not found scenario
        doFindKeyLockTest(IsolationMode.READ_COMMITTED, "b13", 21, false);
        doFindKeyLockTest(IsolationMode.READ_COMMITTED, "b13", 21, true);
        doFindKeyLockTest(IsolationMode.CURSOR_STABILITY, "b13", 21, false);
        doFindKeyLockTest(IsolationMode.CURSOR_STABILITY, "b13", 21, true);
        doFindKeyLockTest(IsolationMode.REPEATABLE_READ, "b13", 21, false);
        doFindKeyLockTest(IsolationMode.REPEATABLE_READ, "b13", 21, true);
        doFindKeyLockTest(IsolationMode.SERIALIZABLE, "b13", 21, false);
        doFindKeyLockTest(IsolationMode.SERIALIZABLE, "b13", 21, true);

        // found scenario
        doFindKeyLockTest(IsolationMode.READ_COMMITTED, "b1", 21, false);
        doFindKeyLockTest(IsolationMode.READ_COMMITTED, "b1", 21, true);
        doFindKeyLockTest(IsolationMode.CURSOR_STABILITY, "b1", 21, false);
        doFindKeyLockTest(IsolationMode.CURSOR_STABILITY, "b1", 21, true);
        doFindKeyLockTest(IsolationMode.REPEATABLE_READ, "b1", 21, false);
        doFindKeyLockTest(IsolationMode.REPEATABLE_READ, "b1", 21, true);
        doFindKeyLockTest(IsolationMode.SERIALIZABLE, "b1", 21, false);
        doFindKeyLockTest(IsolationMode.SERIALIZABLE, "b1", 21, true);

        // eof scenario
        doFindKeyLockTest(IsolationMode.READ_COMMITTED, "zz", 21, false);
        doFindKeyLockTest(IsolationMode.READ_COMMITTED, "zz", 21, true);
        doFindKeyLockTest(IsolationMode.CURSOR_STABILITY, "zz", 21, false);
        doFindKeyLockTest(IsolationMode.CURSOR_STABILITY, "zz", 21, true);
        doFindKeyLockTest(IsolationMode.REPEATABLE_READ, "zz", 21, false);
        doFindKeyLockTest(IsolationMode.REPEATABLE_READ, "zz", 21, true);
        doFindKeyLockTest(IsolationMode.SERIALIZABLE, "zz", 21, false);
        doFindKeyLockTest(IsolationMode.SERIALIZABLE, "zz", 21, true);
    }

    public static Test suite() {
        TestSuite suite = new TestSuite();
        suite.addTest(new TestBTreeManager("testNodeSearch"));
        suite.addTest(new TestBTreeManager("testSearchIssue64"));
        suite.addTest(new TestBTreeManager("testNewRedistribute1"));
        suite.addTest(new TestBTreeManager("testNewRedistribute2"));
        suite.addTest(new TestBTreeManager("testNewRedistribute3"));
        suite.addTest(new TestBTreeManager("testNewRedistribute4"));
        suite.addTest(new TestBTreeManager("testPageSplitLeafUnique"));
        suite.addTest(new TestBTreeManager("testPageSplitNonLeafUnique2"));
        suite.addTest(new TestBTreeManager("testPageSplitLeafUnique2"));
        suite.addTest(new TestBTreeManager("testRedistributeIssue28"));
        suite.addTest(new TestBTreeManager("testSimpleInsertAbort"));
        suite.addTest(new TestBTreeManager("testSimpleInsertCommit"));
        suite.addTest(new TestBTreeManager("testInsertSplitRootAbort"));
        suite.addTest(new TestBTreeManager("testInsertSplitRootCommit"));
        suite.addTest(new TestBTreeManager("testInsertSplitRootAbortLogical"));
        suite.addTest(new TestBTreeManager("testInsertUnderflowFig13"));
        suite.addTest(new TestBTreeManager("testInsertUnderflowFig14"));
        suite.addTest(new TestBTreeManager("testInsertUnderflowFig5"));
        suite.addTest(new TestBTreeManager("testInsertUnderflowFig19"));
        suite.addTest(new TestBTreeManager("testInsertUnderflowFig15"));
        suite.addTest(new TestBTreeManager("testInsertNextKeyInNextPage"));
        suite.addTest(new TestBTreeManager("testInsertUnderflowFig17"));
        suite.addTest(new TestBTreeManager("testIssue71"));
        suite.addTest(new TestBTreeManager("testIssue71_Insert"));
        suite.addTest(new TestBTreeManager("testDelete1"));
        suite.addTest(new TestBTreeManager("testDeleteInsert1"));
        suite.addTest(new TestBTreeManager("testDeleteInsert2"));
        suite.addTest(new TestBTreeManager("testScan1"));
        suite.addTest(new TestBTreeManager("testScan2"));
        suite.addTest(new TestBTreeManager("testScan3"));
        suite.addTest(new TestBTreeManager("testScan4"));
        suite.addTest(new TestBTreeManager("testCursorStateAfterRollback"));
        suite.addTest(new TestBTreeManager("testScanDeleteCrash", true));
        suite.addTest(new TestBTreeManager("testInsertInOrder"));
        suite.addTest(new TestBTreeManager("testInsertInOrderFromFile"));
        suite.addTest(new TestBTreeManager("testPhantomRecords1"));
        suite.addTest(new TestBTreeManager("testPhantomRecords2"));
        suite.addTest(new TestBTreeManager("testIsolation"));
        suite.addTest(new TestBTreeManager("testMultiThreadedInserts"));
        suite.addTest(new TestBTreeManager("testMultiThreadedInsertsRandom"));
        suite
                .addTest(new TestBTreeManager(
                        "testMultiThreadedInsertsDescending"));
        suite.addTest(new TestBTreeManager("testCanAccomodate"));
        suite.addTest(new TestBTreeManager("testUniqueConstraintViolation"));
        return suite;
    }

    public static class BTreeDB {
        final Platform platform;
        final LogFactoryImpl logFactory;
        final ObjectRegistry objectFactory;
        final StorageContainerFactory storageFactory;
        final StorageManager storageManager;
        final LatchFactory latchFactory;
        final PageManager pageFactory;
        final SlottedPageManager spmgr;
        final LockMgrFactory lockmgrFactory;
        final LockManagerImpl lockmgr;
        final LogManagerImpl logmgr;
        final BufferManagerImpl bufmgr;
        final LoggableFactory loggableFactory;
        final TransactionalModuleRegistry moduleRegistry;
        final TransactionManagerImpl trxmgr;
        final FreeSpaceManager spacemgr;
        final BTreeIndexManagerImpl btreeMgr;
        final TraceBuffer tracer;

        public BTreeDB(Platform platform, boolean create) throws Exception {
            this(platform, create, "testdata/TestBTreeManager");
        }

        BTreeDB(Platform platform, boolean create, String basePath) throws Exception {

            Properties properties = new Properties();
            properties.setProperty("log.ctl.1", "ctl.a");
            properties.setProperty("log.ctl.2", "ctl.b");
            properties.setProperty("log.groups.1.path", ".");
            properties.setProperty("log.archive.path", ".");
            properties.setProperty("log.group.files", "3");
            if (largeBM) {
                properties.setProperty("log.file.size", "5242880");
                properties.setProperty("log.buffer.size", "5242880");
                properties.setProperty("log.buffer.limit", "4");
                properties.setProperty("log.flush.interval", "30");
                properties.setProperty("log.disableFlushRequests", "true");
                properties.setProperty("bufferpool.numbuffers", "350");
                properties.setProperty("bufferpool.writerSleepInterval",
                        "60000");
                properties.setProperty("transaction.ckpt.interval", "60000");
                // properties.setProperty("storage.flushMode", "noforce");
            } else {
                properties.setProperty("log.file.size", "16384");
                properties.setProperty("log.buffer.size", "16384");
                properties.setProperty("log.buffer.limit", "4");
                properties.setProperty("log.flush.interval", "5");
                properties.setProperty("bufferpool.numbuffers", "20");
            }
            properties.setProperty("logging.properties.file",
                    "classpath:simpledbm.logging.properties");
            properties.setProperty("logging.properties.type", "log4j");
            properties.setProperty("storage.basePath", basePath);

//            platform = new PlatformImpl(properties);
            this.platform = platform;
            tracer = platform.getTraceBuffer();

            LockAdaptor lockAdaptor = new DefaultLockAdaptor(platform,
                    properties);
            objectFactory = new ObjectRegistryImpl(platform, properties);
            storageFactory = new FileStorageContainerFactory(platform,
                    properties);
            logFactory = new LogFactoryImpl(platform, storageFactory, properties);

            if (create) {
                logFactory.createLog();
            }

            storageManager = new StorageManagerImpl(platform, properties);
            latchFactory = new LatchFactoryImpl(platform, properties);
            pageFactory = new PageManagerImpl(platform, objectFactory,
                    storageManager, latchFactory, properties);
            spmgr = new SlottedPageManagerImpl(platform, objectFactory,
                    pageFactory, properties);
            lockmgrFactory = new LockManagerFactoryImpl(platform, properties);
            lockmgr = (LockManagerImpl) lockmgrFactory.create(latchFactory,
                    properties);
            logmgr = (LogManagerImpl) logFactory.getLog();
            bufmgr = new BufferManagerImpl(platform, logmgr, pageFactory,
                    properties);
            loggableFactory = new LoggableFactoryImpl(platform, objectFactory,
                    properties);
            moduleRegistry = new TransactionalModuleRegistryImpl(platform,
                    properties);
            trxmgr = new TransactionManagerImpl(platform, logmgr,
                    storageFactory, storageManager, bufmgr, lockmgr,
                    loggableFactory, latchFactory, objectFactory,
                    moduleRegistry, properties);
            spacemgr = new FreeSpaceManagerImpl(platform, objectFactory,
                    pageFactory, logmgr, bufmgr, storageManager,
                    storageFactory, loggableFactory, trxmgr, moduleRegistry,
                    properties);
            btreeMgr = new BTreeIndexManagerImpl(platform, objectFactory,
                    loggableFactory, spacemgr, bufmgr, spmgr, moduleRegistry,
                    lockAdaptor, properties);

            objectFactory.registerSingleton(TYPE_STRINGKEYFACTORY,
                    new StringKeyFactory());
            objectFactory.registerSingleton(TYPE_ROWLOCATIONFACTORY,
                    new RowLocationFactory());

            lockmgr.start();
            logmgr.start();
            bufmgr.start();

            if (create) {
                StorageContainer sc = storageFactory.create("dual");
                storageManager.register(0, sc);
                Page page = pageFactory.getInstance(pageFactory
                        .getRawPageType(), new PageId(0, 0));
                pageFactory.store(page);
            }
            trxmgr.start();
        }

        public void shutdown() {
            //			Trace.dump();

            trxmgr.shutdown();
            bufmgr.shutdown();
            logmgr.shutdown();
            storageManager.shutdown();
            lockmgr.shutdown();
        }
    }

}

/*
 * Write following tests:
 * 
 * 1) Thread 1 inserts a row. Thread 2 locks the row exclusively. Thread 3
 * inserts the same key as thread 1 and blocks. Thread 2 deletes the row and
 * commits. Verify that thread 3 proceeds with the insert and completes
 * successfully.
 * 
 * 2) Thread 1 inserts a row. Thread 2 locks row exclusively. Thread 3 inserts
 * same key as thread 1 and blocks. Thread 2 deletes key with old row, and
 * inserts same key with new row and commits. Verify that thread 3 releases lock
 * on old row and restarts insert. It should fail if index in unique.
 * 
 * 3) Insert an exsting key and verify that shared lock is held in case of RR or
 * CZ, but released in case of CS or RC.
 * 
 * 4) Start an index scan and position to a row. Create a savepoint. Scan a few
 * more rows. Rollback to savepoint. Test that the cursor is back on the same
 * row before the savepoint. Test that the cursor has reacquired lock in case of
 * CS. Test the situation where row has been deleted in the meantime. Cursor
 * should be positioned on next higher key which should be locked in case of CS.
 * 
 * 5) Run multithreaded test with random inserts/deletes. 6) Run multithreaded
 * test with reverse order inserts/deletes.
 */
