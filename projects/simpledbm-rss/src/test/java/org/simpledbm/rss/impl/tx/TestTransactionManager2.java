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
package org.simpledbm.rss.impl.tx;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;

import junit.framework.Test;
import junit.framework.TestSuite;
import org.simpledbm.common.api.info.LongStatistic;
import org.simpledbm.common.api.locking.LockMode;
import org.simpledbm.common.api.registry.ObjectFactory;
import org.simpledbm.common.api.registry.ObjectRegistry;
import org.simpledbm.common.api.tx.IsolationMode;
import org.simpledbm.common.impl.registry.ObjectRegistryImpl;
import org.simpledbm.common.util.ByteString;
import org.simpledbm.junit.BaseTestCase;
import org.simpledbm.rss.api.bm.BufferAccessBlock;
import org.simpledbm.rss.api.bm.BufferManager;
import org.simpledbm.rss.api.bm.BufferManagerException;
import org.simpledbm.rss.api.latch.LatchFactory;
import org.simpledbm.rss.api.locking.LockDuration;
import org.simpledbm.rss.api.locking.LockManager;
import org.simpledbm.rss.api.locking.LockMgrFactory;
import org.simpledbm.rss.api.pm.Page;
import org.simpledbm.rss.api.pm.PageException;
import org.simpledbm.rss.api.pm.PageFactory;
import org.simpledbm.rss.api.pm.PageId;
import org.simpledbm.rss.api.pm.PageManager;
import org.simpledbm.rss.api.st.StorageContainer;
import org.simpledbm.rss.api.st.StorageContainerFactory;
import org.simpledbm.rss.api.st.StorageException;
import org.simpledbm.rss.api.st.StorageManager;
import org.simpledbm.rss.api.tx.BaseLockable;
import org.simpledbm.rss.api.tx.BaseLoggable;
import org.simpledbm.rss.api.tx.BaseTransactionalModule;
import org.simpledbm.rss.api.tx.Compensation;
import org.simpledbm.rss.api.tx.ContainerDeleteOperation;
import org.simpledbm.rss.api.tx.ContainerOpenOperation;
import org.simpledbm.rss.api.tx.PostCommitAction;
import org.simpledbm.rss.api.tx.Loggable;
import org.simpledbm.rss.api.tx.LoggableFactory;
import org.simpledbm.rss.api.tx.NonTransactionRelatedOperation;
import org.simpledbm.rss.api.tx.PageFormatOperation;
import org.simpledbm.rss.api.tx.Redoable;
import org.simpledbm.rss.api.tx.Savepoint;
import org.simpledbm.rss.api.tx.Transaction;
import org.simpledbm.rss.api.tx.TransactionException;
import org.simpledbm.rss.api.tx.TransactionManager;
import org.simpledbm.rss.api.tx.TransactionalModuleRegistry;
import org.simpledbm.rss.api.tx.Undoable;
import org.simpledbm.rss.api.wal.LogManager;
import org.simpledbm.rss.api.wal.LogReader;
import org.simpledbm.rss.api.wal.Lsn;
import org.simpledbm.rss.impl.bm.BufferManagerImpl;
import org.simpledbm.rss.impl.latch.LatchFactoryImpl;
import org.simpledbm.rss.impl.locking.LockManagerFactoryImpl;
import org.simpledbm.rss.impl.locking.LockManagerImpl;
import org.simpledbm.rss.impl.pm.PageManagerImpl;
import org.simpledbm.rss.impl.st.FileStorageContainerFactory;
import org.simpledbm.rss.impl.st.StorageManagerImpl;
import org.simpledbm.rss.impl.wal.LogFactoryImpl;
import org.simpledbm.rss.impl.wal.TestWalCrash;

import static org.junit.Assert.assertThrows;

public class TestTransactionManager2 extends BaseTestCase {

    static final short TYPE_BITMGRPAGE = 25000;
    static final short TYPE_BITMGRLOGCREATECONTAINER = 25001;
    static final short TYPE_BITMGRLOGFORMATPAGE = 25002;
    static final short TYPE_BITMGRLOGREDOUNDO = 25003;
    static final short TYPE_BITMGRLOGCLR = 25004;
    static final short TYPE_BITMGRLOGOPENCONTAINER = 25005;

    public TestTransactionManager2(String arg0) {
        super(arg0);
    }

    void setupObjectFactory(ObjectRegistry objectFactory,
            PageManager pageFactory) {
        objectFactory.registerSingleton(TYPE_BITMGRPAGE,
                new BitMgrPage.BitMgrPageFactory(pageFactory));
        objectFactory.registerObjectFactory(TYPE_BITMGRLOGCREATECONTAINER,
                new BitMgrLogCreateContainer.BitMgrLogCreateContainerFactory());
        objectFactory.registerObjectFactory(TYPE_BITMGRLOGFORMATPAGE,
                new BitMgrLogFormatPage.BitMgrLogFormatPageFactory());
        objectFactory.registerObjectFactory(TYPE_BITMGRLOGREDOUNDO,
                new BitMgrLogRedoUndo.BitMgrLogRedoUndoFactory());
        objectFactory.registerObjectFactory(TYPE_BITMGRLOGCLR,
                new BitMgrLogCLR.BitMgrLogCLRFactory());
        objectFactory.registerObjectFactory(TYPE_BITMGRLOGOPENCONTAINER,
                new BitMgrLogOpenContainer.BitMgrLogOpenContainerFactory());
    }

    public void testTrxMgrStart() throws Exception {

        /* Create the write ahead log */
        Properties properties = new Properties();
        properties.setProperty("storage.basePath",
                "testdata/TestTransactionManager2");
        properties.setProperty("logging.properties.file",
                "classpath:simpledbm.logging.properties");
        properties.setProperty("logging.properties.type", "log4j");
//        final Platform platform = new PlatformImpl(properties);
        final StorageContainerFactory storageFactory = new FileStorageContainerFactory(
                platform, properties);
        final LogFactoryImpl logFactory = new LogFactoryImpl(platform, storageFactory,
                properties);

        logFactory.createLog();

        final ObjectRegistry objectFactory = new ObjectRegistryImpl(platform,
                properties);

        final StorageManager storageManager = new StorageManagerImpl(platform,
                properties);
        final LatchFactory latchFactory = new LatchFactoryImpl(platform,
                properties);
        final PageManager pageFactory = new PageManagerImpl(platform,
                objectFactory, storageManager, latchFactory, properties);
        setupObjectFactory(objectFactory, pageFactory);
        final LockMgrFactory lockmgrFactory = new LockManagerFactoryImpl(
                platform, properties);
        final LockManager lockmgr = lockmgrFactory.create(latchFactory,
                properties);
        final LogManager logmgr = logFactory.getLog();
        logmgr.start();
        final BufferManager bufmgr = new BufferManagerImpl(platform, logmgr,
                pageFactory, 3, 11);
        bufmgr.start();
        final LoggableFactory loggableFactory = new LoggableFactoryImpl(
                platform, objectFactory, properties);
        final TransactionalModuleRegistry moduleRegistry = new TransactionalModuleRegistryImpl(
                platform, properties);
        final TransactionManagerImpl trxmgr = new TransactionManagerImpl(
                platform, logmgr, storageFactory, storageManager, bufmgr,
                lockmgr, loggableFactory, latchFactory, objectFactory,
                moduleRegistry, properties);
        OneBitMgr bitmgr = new OneBitMgr(storageFactory, storageManager,
                pageFactory, bufmgr, loggableFactory, trxmgr, objectFactory);
        moduleRegistry.registerModule(OneBitMgr.moduleId, bitmgr);

        /* Now we are ready to start */
        try {
            trxmgr.start();
        } finally {
            trxmgr.shutdown();
            bufmgr.shutdown();
            logmgr.shutdown();
            storageManager.shutdown();
        }
    }

    public void testBitMgrCreateContainer() throws Exception {

        Properties properties = new Properties();
        properties.setProperty("storage.basePath",
                "testdata/TestTransactionManager2");
        properties.setProperty("logging.properties.file",
                "classpath:simpledbm.logging.properties");
        properties.setProperty("logging.properties.type", "log4j");
//        final Platform platform = new PlatformImpl(properties);
        final StorageContainerFactory storageFactory = new FileStorageContainerFactory(
                platform, properties);
        final LogFactoryImpl logFactory = new LogFactoryImpl(platform, storageFactory,
                properties);
        final ObjectRegistry objectFactory = new ObjectRegistryImpl(platform,
                properties);
        final StorageManager storageManager = new StorageManagerImpl(platform,
                properties);
        final LatchFactory latchFactory = new LatchFactoryImpl(platform,
                properties);
        final PageManager pageFactory = new PageManagerImpl(platform,
                objectFactory, storageManager, latchFactory, properties);
        setupObjectFactory(objectFactory, pageFactory);
        final LockMgrFactory lockmgrFactory = new LockManagerFactoryImpl(
                platform, properties);
        final LockManager lockmgr = lockmgrFactory.create(latchFactory,
                properties);
        final LogManager logmgr = logFactory.getLog();
        logmgr.start();
        final BufferManager bufmgr = new BufferManagerImpl(platform, logmgr,
                pageFactory, 3, 11);
        bufmgr.start();
        final LoggableFactory loggableFactory = new LoggableFactoryImpl(
                platform, objectFactory, properties);
        final TransactionalModuleRegistry moduleRegistry = new TransactionalModuleRegistryImpl(
                platform, properties);
        final TransactionManagerImpl trxmgr = new TransactionManagerImpl(
                platform, logmgr, storageFactory, storageManager, bufmgr,
                lockmgr, loggableFactory, latchFactory, objectFactory,
                moduleRegistry, properties);
        OneBitMgr bitmgr = new OneBitMgr(storageFactory, storageManager,
                pageFactory, bufmgr, loggableFactory, trxmgr, objectFactory);
        moduleRegistry.registerModule(OneBitMgr.moduleId, bitmgr);

        /* Now we are ready to start */
        try {
            StorageContainer sc = storageFactory.create("dual");
            storageManager.register(999, sc);
            Page page = pageFactory.getInstance(pageFactory.getRawPageType(),
                    new PageId(999, 0));
            pageFactory.store(page);
            trxmgr.start();
            bitmgr.create("bit.dat", 1, 0);
        } finally {
            trxmgr.shutdown();
            bufmgr.shutdown();
            logmgr.shutdown();
            storageManager.shutdown();
        }

    }

    void printBits(Transaction trx, OneBitMgr bitmgr, int start, int n,
            int[] values) throws Exception {
        Savepoint sp = trx.createSavepoint(false);
        try {
            for (int i = start; i < start + n; i++) {
                int bit = bitmgr.getBit(trx, i);
                System.out.println("Bit[" + i + "] = " + bit);
                if (bit != values[i]) {
                    throw new Exception("Bit[" + i + "] = " + bit
                            + ", expected value=" + values[i]);
                }
            }
        } finally {
            trx.rollback(sp);
        }
    }

    public void testBitMgrSingleThread() throws Exception {

        Properties properties = new Properties();
        properties.setProperty("storage.basePath",
                "testdata/TestTransactionManager2");
        properties.setProperty("logging.properties.file",
                "classpath:simpledbm.logging.properties");
        properties.setProperty("logging.properties.type", "log4j");
//        final Platform platform = new PlatformImpl(properties);
        final StorageContainerFactory storageFactory = new FileStorageContainerFactory(
                platform, properties);
        final LogFactoryImpl logFactory = new LogFactoryImpl(platform, storageFactory,
                properties);
        final ObjectRegistry objectFactory = new ObjectRegistryImpl(platform,
                properties);
        final StorageManager storageManager = new StorageManagerImpl(platform,
                properties);
        final LatchFactory latchFactory = new LatchFactoryImpl(platform,
                properties);
        final PageManager pageFactory = new PageManagerImpl(platform,
                objectFactory, storageManager, latchFactory, properties);
        setupObjectFactory(objectFactory, pageFactory);
        final LockMgrFactory lockmgrFactory = new LockManagerFactoryImpl(
                platform, properties);
        final LockManager lockmgr = lockmgrFactory.create(latchFactory,
                properties);
        final LogManager logmgr = logFactory.getLog();
        logmgr.start();
        final BufferManager bufmgr = new BufferManagerImpl(platform, logmgr,
                pageFactory, 3, 11);
        bufmgr.start();
        final LoggableFactory loggableFactory = new LoggableFactoryImpl(
                platform, objectFactory, properties);
        final TransactionalModuleRegistry moduleRegistry = new TransactionalModuleRegistryImpl(
                platform, properties);
        final TransactionManagerImpl trxmgr = new TransactionManagerImpl(
                platform, logmgr, storageFactory, storageManager, bufmgr,
                lockmgr, loggableFactory, latchFactory, objectFactory,
                moduleRegistry, properties);
        OneBitMgr bitmgr = new OneBitMgr(storageFactory, storageManager,
                pageFactory, bufmgr, loggableFactory, trxmgr, objectFactory);
        moduleRegistry.registerModule(OneBitMgr.moduleId, bitmgr);
        StorageContainer sc = storageFactory.open("dual");
        storageManager.register(999, sc);

        /* Now we are ready to start */
        try {
            boolean success = false;
            trxmgr.start();
            Transaction trx = trxmgr.begin(IsolationMode.SERIALIZABLE);
            try {
                System.out.println("After restart 0-7");
                printBits(trx, bitmgr, 0, 7, new int[] { 0, 0, 0, 0, 0, 0, 0 });
                bitmgr.changeBit(trx, 0, 10);
                bitmgr.changeBit(trx, 1, 15);
                bitmgr.changeBit(trx, 2, 20);
                bitmgr.changeBit(trx, 3, 25);
                bitmgr.changeBit(trx, 4, 30);
                bitmgr.changeBit(trx, 5, 35);
                bitmgr.changeBit(trx, 6, 40);
                success = true;
            } finally {
                if (success)
                    trx.commit();
                else
                    trx.abort();
            }
            trxmgr.checkpoint();

            trx = trxmgr.begin(IsolationMode.SERIALIZABLE);
            try {
                System.out.println("After commit 0-7");
                printBits(trx, bitmgr, 0, 7, new int[] { 10, 15, 20, 25, 30,
                        35, 40 });
                bitmgr.changeBit(trx, 0, 11);
                bitmgr.changeBit(trx, 1, 16);
                bitmgr.changeBit(trx, 2, 21);
                bitmgr.changeBit(trx, 3, 26);
                bitmgr.changeBit(trx, 4, 31);
                bitmgr.changeBit(trx, 5, 36);
                bitmgr.changeBit(trx, 6, 41);
                success = false;
            } finally {
                if (success)
                    trx.commit();
                else
                    trx.abort();
            }

            trx = trxmgr.begin(IsolationMode.SERIALIZABLE);
            try {
                System.out.println("After rollback 0-7");
                printBits(trx, bitmgr, 0, 7, new int[] { 10, 15, 20, 25, 30,
                        35, 40 });
                bitmgr.changeBit(trx, 3, 90);
                bitmgr.changeBit(trx, 4, 99);
                success = true;
            } finally {
                if (success)
                    trx.commit();
                else
                    trx.abort();
            }

            trx = trxmgr.begin(IsolationMode.SERIALIZABLE);
            try {
                System.out.println("After commit 3-4");
                printBits(trx, bitmgr, 0, 7, new int[] { 10, 15, 20, 90, 99,
                        35, 40 });
                bitmgr.changeBit(trx, 0, 11);
                bitmgr.changeBit(trx, 1, 16);
                bitmgr.changeBit(trx, 2, 21);
                Savepoint sp = trx.createSavepoint(false);
                bitmgr.changeBit(trx, 3, 26);
                bitmgr.changeBit(trx, 4, 31);
                trx.rollback(sp);
                bitmgr.changeBit(trx, 5, 36);
                bitmgr.changeBit(trx, 6, 41);
                System.out
                        .println("After commit 0-2, rollback sp(3-4), change 5-6");
                printBits(trx, bitmgr, 0, 7, new int[] { 11, 16, 21, 90, 99,
                        36, 41 });
                success = true;
            } catch (Exception e) {
                trx.abort();
            }
            // 
        } finally {
            trxmgr.shutdown();
            bufmgr.shutdown();
            logmgr.shutdown();
            storageManager.shutdown();
        }

    }

    public void testBitMgrSingleThreadRestart() throws Exception {

        Properties properties = new Properties();
        properties.setProperty("storage.basePath",
                "testdata/TestTransactionManager2");
        properties.setProperty("logging.properties.file",
                "classpath:simpledbm.logging.properties");
        properties.setProperty("logging.properties.type", "log4j");
//        final Platform platform = new PlatformImpl(properties);
        final StorageContainerFactory storageFactory = new FileStorageContainerFactory(
                platform, properties);
        final LogFactoryImpl logFactory = new LogFactoryImpl(platform, storageFactory,
                properties);
        final ObjectRegistry objectFactory = new ObjectRegistryImpl(platform,
                properties);
        final StorageManager storageManager = new StorageManagerImpl(platform,
                properties);
        final LatchFactory latchFactory = new LatchFactoryImpl(platform,
                properties);
        final PageManager pageFactory = new PageManagerImpl(platform,
                objectFactory, storageManager, latchFactory, properties);
        setupObjectFactory(objectFactory, pageFactory);
        final LockMgrFactory lockmgrFactory = new LockManagerFactoryImpl(
                platform, properties);
        final LockManager lockmgr = lockmgrFactory.create(latchFactory,
                properties);
        final LogManager logmgr = logFactory.getLog();
        logmgr.start();
        final BufferManager bufmgr = new BufferManagerImpl(platform, logmgr,
                pageFactory, 3, 11);
        bufmgr.start();
        final LoggableFactory loggableFactory = new LoggableFactoryImpl(
                platform, objectFactory, properties);
        final TransactionalModuleRegistry moduleRegistry = new TransactionalModuleRegistryImpl(
                platform, properties);
        final TransactionManagerImpl trxmgr = new TransactionManagerImpl(
                platform, logmgr, storageFactory, storageManager, bufmgr,
                lockmgr, loggableFactory, latchFactory, objectFactory,
                moduleRegistry, properties);
        OneBitMgr bitmgr = new OneBitMgr(storageFactory, storageManager,
                pageFactory, bufmgr, loggableFactory, trxmgr, objectFactory);
        moduleRegistry.registerModule(OneBitMgr.moduleId, bitmgr);
        StorageContainer sc = storageFactory.open("dual");
        storageManager.register(999, sc);
        // FIXME 
        sc = storageFactory.open("bit.dat");
        storageManager.register(1, sc);

        /* Now we are ready to start */
        try {
            boolean success = false;
            trxmgr.start();
            Transaction trx = trxmgr.begin(IsolationMode.SERIALIZABLE);
            try {
                System.out.println("After restart 0-7");
                printBits(trx, bitmgr, 0, 7, new int[] { 10, 15, 20, 90, 99,
                        35, 40 });
                success = true;
            } finally {
                if (success)
                    trx.commit();
                else
                    trx.abort();
            }
            trxmgr.checkpoint();
        } finally {
            trxmgr.shutdown();
            bufmgr.shutdown();
            logmgr.shutdown();
            storageManager.shutdown();
        }
    }

    public void testTrxLocking() throws Exception {

        Properties properties = new Properties();
        properties.setProperty("storage.basePath",
                "testdata/TestTransactionManager2");
        properties.setProperty("logging.properties.file",
                "classpath:simpledbm.logging.properties");
        properties.setProperty("logging.properties.type", "log4j");
//        final Platform platform = new PlatformImpl(properties);
        final StorageContainerFactory storageFactory = new FileStorageContainerFactory(
                platform, properties);
        final LogFactoryImpl logFactory = new LogFactoryImpl(platform, storageFactory,
                properties);
        final ObjectRegistry objectFactory = new ObjectRegistryImpl(platform,
                properties);
        final StorageManager storageManager = new StorageManagerImpl(platform,
                properties);
        final LatchFactory latchFactory = new LatchFactoryImpl(platform,
                properties);
        final PageManager pageFactory = new PageManagerImpl(platform,
                objectFactory, storageManager, latchFactory, properties);
        setupObjectFactory(objectFactory, pageFactory);
        final LockMgrFactory lockmgrFactory = new LockManagerFactoryImpl(
                platform, properties);
        final LockManager lockmgr = lockmgrFactory.create(latchFactory,
                properties);
        final LogManager logmgr = logFactory.getLog();
        logmgr.start();
        final BufferManager bufmgr = new BufferManagerImpl(platform, logmgr,
                pageFactory, 3, 11);
        bufmgr.start();
        final LoggableFactory loggableFactory = new LoggableFactoryImpl(
                platform, objectFactory, properties);
        final TransactionalModuleRegistry moduleRegistry = new TransactionalModuleRegistryImpl(
                platform, properties);
        final TransactionManagerImpl trxmgr = new TransactionManagerImpl(
                platform, logmgr, storageFactory, storageManager, bufmgr,
                lockmgr, loggableFactory, latchFactory, objectFactory,
                moduleRegistry, properties);
        OneBitMgr bitmgr = new OneBitMgr(storageFactory, storageManager,
                pageFactory, bufmgr, loggableFactory, trxmgr, objectFactory);
        moduleRegistry.registerModule(OneBitMgr.moduleId, bitmgr);
        StorageContainer sc = storageFactory.open("dual");
        storageManager.register(999, sc);
        // FIXME 
        sc = storageFactory.open("bit.dat");
        storageManager.register(1, sc);

        CountDownLatch waiting = new CountDownLatch(1);
        ((LockManagerImpl) lockmgr).addLockEventListener(
                (owner, resource, mode) -> waiting.countDown());
        FutureTask<Void> waiter = new FutureTask<>(() -> {
            Transaction other = trxmgr.begin(IsolationMode.SERIALIZABLE);
            try {
                ObjectLock key = new ObjectLock(1, 15);
                other.acquireLock(key, LockMode.UPDATE, LockDuration.MANUAL_DURATION);
                assertEquals(LockMode.UPDATE, other.hasLock(key));
                assertTrue(other.releaseLock(key));
                return null;
            } finally {
                other.commit();
            }
        });
        try {
            trxmgr.start();
            Transaction trx = trxmgr.begin(IsolationMode.SERIALIZABLE);
            try {
                ObjectLock ol = new ObjectLock(1, 15);
                trx.acquireLock(ol, LockMode.SHARED, LockDuration.MANUAL_DURATION);
                assertEquals(LockMode.SHARED, trx.hasLock(ol));
                trx.acquireLock(ol, LockMode.UPDATE, LockDuration.MANUAL_DURATION);
                assertEquals(LockMode.UPDATE, trx.hasLock(ol));
                // Two UPDATE locks conflict. Downgrading to SHARED admits the waiter.
                new Thread(waiter, "tx-lock-waiter").start();
                assertTrue(waiting.await(5, TimeUnit.SECONDS));
                trx.downgradeLock(ol, LockMode.SHARED);
                assertEquals(LockMode.SHARED, trx.hasLock(ol));
                waiter.get(5, TimeUnit.SECONDS);
                assertFalse(trx.releaseLock(ol));
                assertTrue(trx.releaseLock(new ObjectLock(1, 15)));
                Savepoint before = trx.createSavepoint(false);
                trx.acquireLock(ol, LockMode.SHARED, LockDuration.MANUAL_DURATION);
                assertEquals(1, ((TransactionManagerImpl.TransactionImpl) trx).countLocks());
                trx.rollback(before);
                assertEquals(LockMode.NONE, trx.hasLock(ol));
            } finally {
                trx.commit();
            }

            trx = trxmgr.begin(IsolationMode.SERIALIZABLE);
            ObjectLock lock1 = new ObjectLock(1, 15);
            ObjectLock lock2 = new ObjectLock(2, 16);
            try {
                trx.acquireLock(lock1, LockMode.SHARED,
                        LockDuration.COMMIT_DURATION);
                Savepoint savepoint = trx.createSavepoint(false);
                trx.acquireLock(lock2, LockMode.EXCLUSIVE,
                        LockDuration.COMMIT_DURATION);
                assertEquals(trx.hasLock(lock1), LockMode.SHARED);
                assertEquals(trx.hasLock(lock2), LockMode.EXCLUSIVE);
                trx.acquireLock(lock1, LockMode.UPDATE,
                        LockDuration.COMMIT_DURATION);
                assertEquals(trx.hasLock(lock1), LockMode.UPDATE);
                trx.rollback(savepoint);
                // System.err.println("Rolled back to savepoint");
                assertEquals(LockMode.UPDATE, trx.hasLock(lock1));
                assertEquals(LockMode.NONE, trx.hasLock(lock2));

                savepoint = trx.createSavepoint(false);
                trx.acquireLock(lock1, LockMode.EXCLUSIVE,
                        LockDuration.COMMIT_DURATION);
                trx.acquireLock(lock2, LockMode.EXCLUSIVE,
                        LockDuration.COMMIT_DURATION);
                assertEquals(trx.hasLock(lock1), LockMode.EXCLUSIVE);
                assertEquals(trx.hasLock(lock2), LockMode.EXCLUSIVE);
                trx.rollback(savepoint);
                // System.err.println("Rolled back to savepoint");
                assertEquals(LockMode.EXCLUSIVE, trx.hasLock(lock1));
                assertEquals(LockMode.NONE, trx.hasLock(lock2));
            } catch (Exception e) {
                e.printStackTrace();
                throw e;
            } finally {
                trx.commit();
                // System.err.println("After commit");
                assertEquals(LockMode.NONE, trx.hasLock(lock1));
                assertEquals(LockMode.NONE, trx.hasLock(lock2));
            }
        } finally {
            trxmgr.shutdown();
            bufmgr.shutdown();
            logmgr.shutdown();
            storageManager.shutdown();
        }
    }

    public static class ObjectLock extends BaseLockable {

        static final int CONTAINER = 1;
        static final int BIT = 2;

        final int value;

        public ObjectLock(int type, int value) {
            super((byte) type);
            this.value = value;
        }

        @Override
        public int hashCode() {
            final int PRIME = 31;
            int result = super.hashCode();
            result = PRIME * result + value;
            return result;
        }

        @Override
        public boolean equals(Object obj) {
            if (this == obj)
                return true;
            if (!super.equals(obj))
                return false;
            if (getClass() != obj.getClass())
                return false;
            final ObjectLock other = (ObjectLock) obj;
            if (value != other.value)
                return false;
            return true;
        }

        @Override
        public String toString() {
            return "ObjectLock(" + super.toString() + ", value = " + value
                    + ")";
        }

        public int getContainerId() {
            if (getNameSpace() == CONTAINER) {
                return value;
            }
            return 0;
        }
    }

    public static class BitMgrContainerOperation extends BaseLoggable {

        int containerId;
        ByteString name;

        public BitMgrContainerOperation(int moduleId, int typeCode) {
            super(moduleId, typeCode);
            containerId = -1;
            name = new ByteString("");
        }

        public BitMgrContainerOperation(ByteBuffer bb) {
            super(bb);
            containerId = bb.getInt();
            name = new ByteString(bb);
        }

        public final int getContainerId() {
            return containerId;
        }

        public final void setContainerId(int containerId) {
            this.containerId = containerId;
        }

        public final String getName() {
            return name.toString();
        }

        public final void setName(String name) {
            this.name = new ByteString(name);
        }

        @Override
        public int getStoredLength() {
            return super.getStoredLength() + (Integer.SIZE / Byte.SIZE)
                    + name.getStoredLength();
        }

        @Override
        public void store(ByteBuffer bb) {
            super.store(bb);
            bb.putInt(containerId);
            name.store(bb);
        }
    }

    public static class BitMgrLogCreateContainer extends
            BitMgrContainerOperation implements Redoable {

        public BitMgrLogCreateContainer(int moduleId, int typeCode) {
            super(moduleId, typeCode);
        }

        public BitMgrLogCreateContainer(ByteBuffer bb) {
            super(bb);
        }

        static final class BitMgrLogCreateContainerFactory implements
                ObjectFactory {
            public Class<?> getType() {
                return BitMgrLogCreateContainer.class;
            }

            public Object newInstance(ByteBuffer buf) {
                return new BitMgrLogCreateContainer(buf);
            }

        }

    }

    public static class BitMgrLogOpenContainer extends BitMgrContainerOperation
            implements NonTransactionRelatedOperation, ContainerOpenOperation {

        public BitMgrLogOpenContainer(int moduleId, int typeCode) {
            super(moduleId, typeCode);
        }

        public BitMgrLogOpenContainer(ByteBuffer bb) {
            super(bb);
        }

        static final class BitMgrLogOpenContainerFactory implements
                ObjectFactory {
            public Class<?> getType() {
                return BitMgrLogOpenContainer.class;
            }

            //			public Object newInstance() {
            //				return new BitMgrLogOpenContainer();
            //			}

            public Object newInstance(ByteBuffer buf) {
                return new BitMgrLogOpenContainer(buf);
            }
        }
    }

    public static class BitMgrLogFormatPage extends BaseLoggable implements
            Redoable, PageFormatOperation {

        public BitMgrLogFormatPage(int moduleId, int typeCode) {
            super(moduleId, typeCode);
        }

        public BitMgrLogFormatPage(ByteBuffer bb) {
            super(bb);
        }

        static final class BitMgrLogFormatPageFactory implements ObjectFactory {
            public Class<?> getType() {
                return BitMgrLogFormatPage.class;
            }

            public Object newInstance(ByteBuffer buf) {
                return new BitMgrLogFormatPage(buf);
            }

        }

    }

    public static class BitMgrLogRedoUndo extends BaseLoggable implements
            Undoable {

        int index;
        int newValue;
        int oldValue;

        static final int SIZE = BaseLoggable.SIZE + (Integer.SIZE / Byte.SIZE)
                * 3;

        public BitMgrLogRedoUndo(int moduleId, int typeCode) {
            super(moduleId, typeCode);
        }

        public BitMgrLogRedoUndo(ByteBuffer bb) {
            super(bb);
            index = bb.getInt();
            newValue = bb.getInt();
            oldValue = bb.getInt();
        }

        //		@Override
        //        public void init() {
        //        }

        public final int getIndex() {
            return index;
        }

        public final void setIndex(int index) {
            this.index = index;
        }

        public final int getNewValue() {
            return newValue;
        }

        public final void setNewValue(int newValue) {
            this.newValue = newValue;
        }

        public final int getOldValue() {
            return oldValue;
        }

        public final void setOldValue(int oldValue) {
            this.oldValue = oldValue;
        }

        @Override
        public int getStoredLength() {
            return SIZE;
        }

        @Override
        public void store(ByteBuffer bb) {
            super.store(bb);
            bb.putInt(index);
            bb.putInt(newValue);
            bb.putInt(oldValue);
        }

        static final class BitMgrLogRedoUndoFactory implements ObjectFactory {
            public Class<?> getType() {
                return BitMgrLogRedoUndo.class;
            }

            public Object newInstance(ByteBuffer buf) {
                return new BitMgrLogRedoUndo(buf);
            }
        }
    }

    public static class BitMgrLogCLR extends BaseLoggable implements
            Compensation {

        int index;
        int newValue;

        static final int SIZE = BaseLoggable.SIZE + (Integer.SIZE / Byte.SIZE)
                * 2;

        public BitMgrLogCLR(int moduleId, int typeCode) {
            super(moduleId, typeCode);
        }

        public BitMgrLogCLR(ByteBuffer bb) {
            super(bb);
            index = bb.getInt();
            newValue = bb.getInt();
        }

        public final int getIndex() {
            return index;
        }

        public final void setIndex(int index) {
            this.index = index;
        }

        public final int getNewValue() {
            return newValue;
        }

        public final void setNewValue(int newValue) {
            this.newValue = newValue;
        }

        @Override
        public int getStoredLength() {
            return SIZE;
        }

        @Override
        public void store(ByteBuffer bb) {
            super.store(bb);
            bb.putInt(index);
            bb.putInt(newValue);
        }

        static final class BitMgrLogCLRFactory implements ObjectFactory {
            public Class<?> getType() {
                return BitMgrLogCLR.class;
            }

            //			public Object newInstance() {
            //				return new BitMgrLogCLR();
            //			}

            public Object newInstance(ByteBuffer buf) {
                return new BitMgrLogCLR(buf);
            }
        }
    }

    public static class BitMgrPage extends Page {

        byte[] bits;

        BitMgrPage(PageManager pageFactory, int type, PageId pageId) {
            super(pageFactory, type, pageId);
            //            int n_bits = super.getStoredLength() - Page.SIZE;
            int n_bits = getAvailableLength();
            bits = new byte[n_bits];
        }

        BitMgrPage(PageManager pageFactory, PageId pageId, ByteBuffer bb) {
            super(pageFactory, pageId, bb);
            //            int n_bits = super.getStoredLength() - Page.SIZE;
            int n_bits = getAvailableLength();
            bits = new byte[n_bits];
            bb.get(bits);
        }

        @Override
        public void store(ByteBuffer bb) {
            super.store(bb);
            bb.put(bits);
        }

        public void setBit(int offset, byte value) {
            bits[offset] = value;
        }

        public int getBit(int offset) {
            return bits[offset];
        }

        static final class BitMgrPageFactory implements PageFactory {
            private final PageManager pageManager;

            BitMgrPageFactory(PageManager pageManager) {
                this.pageManager = pageManager;
            }

            public Page getInstance(int type, PageId pageId) {
                return new BitMgrPage(pageManager, type, pageId);
            }

            public Page getInstance(PageId pageId, ByteBuffer bb) {
                return new BitMgrPage(pageManager, pageId, bb);
            }

            public int getPageType() {
                return TYPE_BITMGRPAGE;
            }
        }
    }

    public static class OneBitMgr extends BaseTransactionalModule {

        static final short moduleId = 10;

        BufferManager bufmgr;

        LogManager logmgr;

        LoggableFactory loggableFactory;

        PageId pageId = new PageId(1, 0);

        StorageContainerFactory storageFactory;

        StorageManager storageManager;

        TransactionManager trxmgr;

        PageManager pageFactory;

        ObjectRegistry objectFactory;

        public OneBitMgr(StorageContainerFactory storageFactory,
                StorageManager storageManager, PageManager pageFactory,
                BufferManager bufmgr, LoggableFactory loggableFactory,
                TransactionManager trxmgr, ObjectRegistry objectFactory) {
            this.storageFactory = storageFactory;
            this.storageManager = storageManager;
            this.pageFactory = pageFactory;
            this.bufmgr = bufmgr;
            this.loggableFactory = loggableFactory;
            this.objectFactory = objectFactory;
            this.trxmgr = trxmgr;
        }

        @Override
        public Compensation generateCompensation(Undoable undoable) {
            if (undoable instanceof BitMgrLogRedoUndo) {
                BitMgrLogRedoUndo logrec = (BitMgrLogRedoUndo) undoable;

                BitMgrLogCLR clr = new BitMgrLogCLR(OneBitMgr.moduleId,
                        TestTransactionManager2.TYPE_BITMGRLOGCLR);
                clr.index = logrec.index;
                clr.newValue = logrec.oldValue;
                System.out.println("UNDO: Setting bit[" + clr.index + "] to "
                        + clr.newValue);
                return clr;
            }
            return null;
        }

        @Override
        public void redo(Loggable loggable) throws StorageException {
            if (loggable instanceof BitMgrLogOpenContainer) {
                BitMgrLogOpenContainer logrec = (BitMgrLogOpenContainer) loggable;
                StorageContainer sc = storageManager.getInstance(logrec
                        .getContainerId());
                if (sc == null) {
                    sc = storageFactory.open(logrec.getName());
                    storageManager.register(logrec.getContainerId(), sc);
                }
            }
        }

        @Override
        public void redo(Page page, Redoable loggable) throws StorageException,
                PageException {
            if (loggable instanceof BitMgrLogCreateContainer) {
                BitMgrLogCreateContainer logrec = (BitMgrLogCreateContainer) loggable;
                StorageContainer sc = storageFactory.create(logrec.getName());
                storageManager.register(logrec.getContainerId(), sc);
            } else if (loggable instanceof BitMgrLogRedoUndo) {
                BitMgrLogRedoUndo logrec = (BitMgrLogRedoUndo) loggable;
                System.out.println("REDO: Setting bit[" + logrec.index
                        + "] to " + logrec.newValue);
                BitMgrPage bpage = (BitMgrPage) page;
                bpage.setBit(logrec.index, (byte) logrec.newValue);
            } else if (loggable instanceof BitMgrLogFormatPage) {
                page.setPageLsn(loggable.getLsn());
                pageFactory.store(page);
            } else if (loggable instanceof BitMgrLogCLR) {
                BitMgrLogCLR logrec = (BitMgrLogCLR) loggable;
                System.out.println("REDO (CLR): Setting bit[" + logrec.index
                        + "] to " + logrec.newValue);
                BitMgrPage bpage = (BitMgrPage) page;
                bpage.setBit(logrec.index, (byte) logrec.newValue);
            }
        }

        public void changeBit(Transaction trx, int index, int newValue)
                throws BufferManagerException, TransactionException {
            trx.acquireLock(new ObjectLock(ObjectLock.CONTAINER, pageId
                    .getContainerId()), LockMode.SHARED,
                    LockDuration.MANUAL_DURATION);
            trx.acquireLock(new ObjectLock(ObjectLock.BIT, index),
                    LockMode.EXCLUSIVE, LockDuration.COMMIT_DURATION);
            BitMgrLogRedoUndo logrec = new BitMgrLogRedoUndo(
                    OneBitMgr.moduleId,
                    TestTransactionManager2.TYPE_BITMGRLOGREDOUNDO);
            BufferAccessBlock bab = bufmgr.fixExclusive(pageId, false,
                    TestTransactionManager2.TYPE_BITMGRPAGE, 0);
            try {
                BitMgrPage page = (BitMgrPage) bab.getPage();

                logrec.index = index;
                logrec.newValue = newValue;
                logrec.oldValue = page.getBit(index);
                System.out.println("DO: Setting bit[" + logrec.index + "] to "
                        + logrec.newValue);

                // logrec.setPageId(objectFactory.getTypeCode("bitmgrpage"), pageId);
                Lsn lsn = trx.logInsert(page, logrec);
                page.setBit(logrec.index, (byte) logrec.newValue);
                bab.setDirty(lsn);
            } finally {
                bab.unfix();
            }
        }

        public int getBit(Transaction trx, int index)
                throws BufferManagerException, TransactionException {
            trx.acquireLock(new ObjectLock(ObjectLock.CONTAINER, pageId
                    .getContainerId()), LockMode.SHARED,
                    LockDuration.MANUAL_DURATION);
            trx.acquireLock(new ObjectLock(ObjectLock.BIT, index),
                    LockMode.SHARED, LockDuration.MANUAL_DURATION);
            BufferAccessBlock bab = bufmgr.fixShared(pageId, 0);
            int value = -1;
            try {
                BitMgrPage page = (BitMgrPage) bab.getPage();
                value = page.getBit(index);
            } finally {
                bab.unfix();
            }
            return value;
        }

        public int getBitForUpdate(Transaction trx, int index)
                throws BufferManagerException, TransactionException {
            trx.acquireLock(new ObjectLock(ObjectLock.CONTAINER, pageId
                    .getContainerId()), LockMode.SHARED,
                    LockDuration.MANUAL_DURATION);
            trx.acquireLock(new ObjectLock(ObjectLock.BIT, index),
                    LockMode.UPDATE, LockDuration.MANUAL_DURATION);
            BufferAccessBlock bab = bufmgr.fixShared(pageId, 0);
            int value = -1;
            try {
                BitMgrPage page = (BitMgrPage) bab.getPage();
                value = page.getBit(index);
            } finally {
                bab.unfix();
            }
            return value;
        }

        public void create(String name, int containerId, int pageNumber)
                throws StorageException, BufferManagerException,
                TransactionException, PageException {

            Transaction trx = trxmgr.begin(IsolationMode.SERIALIZABLE);
            boolean success = false;
            try {
                BitMgrLogCreateContainer logcreate = new BitMgrLogCreateContainer(
                        OneBitMgr.moduleId,
                        TestTransactionManager2.TYPE_BITMGRLOGCREATECONTAINER);
                BitMgrLogOpenContainer logopen = new BitMgrLogOpenContainer(
                        OneBitMgr.moduleId,
                        TestTransactionManager2.TYPE_BITMGRLOGOPENCONTAINER);
                BitMgrLogFormatPage formatpage = new BitMgrLogFormatPage(
                        OneBitMgr.moduleId,
                        TestTransactionManager2.TYPE_BITMGRLOGFORMATPAGE);

                trx.acquireLock(new ObjectLock(ObjectLock.CONTAINER,
                        containerId), LockMode.EXCLUSIVE,
                        LockDuration.COMMIT_DURATION);
                /* check if the container already exists */
                StorageContainer sc = storageManager.getInstance(containerId);
                if (sc != null) {
                    throw new IllegalStateException(); // TODO change exception type
                }

                BufferAccessBlock bab1 = bufmgr.fixExclusive(
                        new PageId(999, 0), true, pageFactory.getRawPageType(),
                        0);
                try {
                    Page page1 = bab1.getPage();
                    logcreate.setContainerId(containerId);
                    logcreate.setName(name);
                    Lsn mylsn = trx.logInsert(page1, logcreate);
                    logcreate.setLsn(mylsn);
                    redo(page1, logcreate);

                    logopen.setContainerId(containerId);
                    logopen.setName(name);
                    trxmgr.logNonTransactionRelatedOperation(logopen);

                    PageId pageId = new PageId(containerId, pageNumber);
                    formatpage.setPageId(TYPE_BITMGRPAGE, pageId);
                    BufferAccessBlock bab = bufmgr.fixExclusive(pageId, true,
                            TestTransactionManager2.TYPE_BITMGRPAGE, 0);
                    try {
                        Page page = bab.getPage();
                        mylsn = trx.logInsert(page, formatpage);
                        formatpage.setLsn(mylsn);
                        redo(page, formatpage);
                        bab.setDirty(mylsn);
                    } finally {
                        bab.unfix();
                    }
                } finally {
                    bab1.unfix();
                }
            } finally {
                /*
                 * To test we deliberately do not set success to true, causing the
                 * transaction to rollback. 
                 */
                if (success) {
                    trx.commit();
                } else {
                    trx.abort();
                }
            }
        }

    }

    // Use a real WAL and fresh managers on every restart. No background
    // buffer writer runs, so only explicit writes reach the page files.
    private final class RestartStore implements AutoCloseable {
        final StorageContainerFactory files;
        final StorageManager storage;
        final LogManager wal;
        final LoggableFactory records;
        final BufferManager buffers;
        final TransactionManagerImpl manager;
        final OneBitMgr bits;
        final List<Integer> actions = new ArrayList<>();
        int interruptAt;

        RestartStore(Properties p, boolean create) {
            this(p, create, null);
        }

        RestartStore(Properties p, boolean create, Class<?> stopAfter) {
            files = new FileStorageContainerFactory(platform, p);
            LogFactoryImpl logs = new LogFactoryImpl(platform, files, p);
            if (create) {
                logs.createLog();
            }
            storage = new StorageManagerImpl(platform, p);
            ObjectRegistry objects = new ObjectRegistryImpl(platform, p);
            LatchFactory latches = new LatchFactoryImpl(platform, p);
            PageManager pages = new PageManagerImpl(platform, objects, storage, latches, p);
            setupObjectFactory(objects, pages);
            objects.registerObjectFactory(TestAction.TYPE, new ObjectFactory() {
                public Class<?> getType() { return TestAction.class; }
                public Object newInstance(ByteBuffer bb) { return new TestAction(bb); }
            });
            records = new LoggableFactoryImpl(platform, objects, p);
            LogManager real = logs.getLog();
            wal = stopAfter == null ? real : interruptAfter(real, records, stopAfter);
            buffers = new BufferManagerImpl(platform, wal, pages, 3, 11);
            TransactionalModuleRegistry modules = new TransactionalModuleRegistryImpl(platform, p);
            LockManager locks = new LockManagerFactoryImpl(platform, p).create(latches, p);
            manager = new TransactionManagerImpl(platform, wal, files, storage,
                    buffers, locks, records, latches, objects, modules, p);
            bits = new OneBitMgr(files, storage, pages, buffers, records, manager, objects) {
                @Override
                public void redo(Loggable record) {
                    if (record instanceof TestAction action) {
                        if (action.getActionId() == interruptAt) {
                            throw new InterruptedAction();
                        }
                        actions.add(action.getContainerId());
                        storage.remove(action.getContainerId());
                    } else {
                        super.redo(record);
                    }
                }
            };
            modules.registerModule(OneBitMgr.moduleId, bits);
            wal.start();
            try {
                manager.setCheckpointInterval(Integer.MAX_VALUE);
                manager.start();
                manager.checkpointWriter.cancel(false);
                if (create) {
                    storage.register(1, files.create("bits"));
                    pages.store(pages.getInstance(TYPE_BITMGRPAGE, bits.pageId));
                    manager.checkpoint();
                }
            } catch (RuntimeException | Error e) {
                close();
                throw e;
            }
        }

        Transaction begin() {
            return manager.begin(IsolationMode.SERIALIZABLE);
        }

        public void close() {
            // Keep the durable log, discard the cache without a final checkpoint.
            try {
                wal.shutdown();
            } finally {
                storage.shutdown();
            }
        }
    }

    // Interrupt the caller immediately after a real force, before it can
    // append another record. For the CLR cut, force the inserted record
    // before undo can apply it to the cached page.
    private static LogManager interruptAfter(LogManager real, LoggableFactory records,
            Class<?> stopAfter) {
        return (LogManager) Proxy.newProxyInstance(LogManager.class.getClassLoader(),
                new Class<?>[] { LogManager.class }, (proxy, method, args) -> {
                    Object result;
                    try {
                        result = method.invoke(real, args);
                    } catch (InvocationTargetException e) {
                        throw e.getCause();
                    }
                    if (method.getName().equals("insert") && stopAfter == Compensation.class
                            && records.getInstance(real.read((Lsn) result)) instanceof Compensation) {
                        real.flush((Lsn) result);
                        throw new InterruptedAction();
                    }
                    if (method.getName().equals("flush") && args != null && args[0] instanceof Lsn lsn
                            && stopAfter.isInstance(records.getInstance(real.read(lsn)))) {
                        assertEquals(lsn, real.getDurableLsn());
                        throw new InterruptedAction();
                    }
                    return result;
                });
    }

    private static final class InterruptedAction extends RuntimeException {
        private static final long serialVersionUID = 1L;
    }

    private static final class TestAction extends BitMgrContainerOperation
            implements PostCommitAction, ContainerDeleteOperation {
        static final short TYPE = 25006;
        private int id;

        TestAction(int container) {
            super(OneBitMgr.moduleId, TYPE);
            setContainerId(container);
        }

        TestAction(ByteBuffer bb) {
            super(bb);
            id = bb.getInt();
        }

        public int getActionId() { return id; }
        public void setActionId(int id) { this.id = id; }
        public int getStoredLength() { return super.getStoredLength() + Integer.BYTES; }
        public void store(ByteBuffer bb) {
            super.store(bb);
            bb.putInt(id);
        }
    }

    private Properties restartProperties() throws Exception {
        Properties p = new Properties();
        p.setProperty("storage.basePath", Files.createTempDirectory("rss-tx-").toString());
        return p;
    }

    public void testRedoIncludesInitialRecoveryLsn() throws Exception {
        Properties p = restartProperties();
        try {
            try (RestartStore db = new RestartStore(p, true)) {
                Transaction trx = db.begin();
                db.bits.changeBit(trx, 0, 17);
                trx.commit();
                // The only update is exactly the recovery LSN from analysis.
                // Discard the dirty page so this record must be replayed.
            }
            try (RestartStore db = new RestartStore(p, false)) {
                Transaction reader = db.begin();
                assertEquals(17, db.bits.getBit(reader, 0));
                reader.commit();
            }
        } finally {
            new FileStorageContainerFactory(platform, p).drop();
        }
    }

    public void testRedoSkipsThroughStoredPageLsn() throws Exception {
        Properties p = restartProperties();
        // Only one framed bit update fits per file.
        p.setProperty("log.file.size", "192");
        p.setProperty("log.flush.interval", "3600");
        try {
            Lsn stored;
            try (RestartStore db = new RestartStore(p, true)) {
                Transaction trx = db.begin();
                // Analysis starts at the first update. The page on disk
                // already includes the intermediate update and the third.
                db.bits.changeBit(trx, 0, 11);
                db.bits.changeBit(trx, 1, 22);
                db.bits.changeBit(trx, 2, 33);
                stored = trx.getLastLsn();
                db.buffers.writeBuffers();
                db.bits.changeBit(trx, 3, 44);
                assertTrue(trx.getLastLsn().getIndex() > stored.getIndex());
                trx.commit();
            }

            LongStatistic fixes = (LongStatistic) platform.getPlatformObjects(BufferManager.LOGGER_NAME)
                    .getInformationManager().getStatistic("bufmgr.fixCount");
            long before = fixes.get();
            try (RestartStore db = new RestartStore(p, false)) {
                // ARIES figure 11. Fix once to discover the stored page LSN,
                // skip both intervening and equal records, then fix for redo.
                assertEquals(2L, fixes.get() - before);
                assertEquals(stored, db.wal.getOldestInterestingLsn());
                assertEquals(stored, db.wal.read(stored).getLsn());
            }
            // Restart from the recovery checkpoint without writing the
            // redone page. Its scan must start at a real record address.
            try (RestartStore db = new RestartStore(p, false)) {
                Transaction reader = db.begin();
                for (int i = 0; i < 4; i++) {
                    assertEquals((i + 1) * 11, db.bits.getBit(reader, i));
                }
                reader.commit();
            }
        } finally {
            new FileStorageContainerFactory(platform, p).drop();
        }
    }

    public void testRestartPinnedPage() throws Exception {
        checkPinnedPageRestart(false);
    }

    public void testRestartBeforeSetDirty() throws Exception {
        checkPinnedPageRestart(true);
    }

    private void checkPinnedPageRestart(boolean checkpointBeforeUpdate) throws Exception {
        Properties p = restartProperties();
        try {
            try (RestartStore db = new RestartStore(p, true)) {
                Transaction loser = db.begin();
                db.bits.changeBit(loser, 1, 42);
                db.buffers.writeBuffers();
                Transaction winner = db.begin();
                BufferAccessBlock pin = db.buffers.fixExclusive(db.bits.pageId, false,
                        TYPE_BITMGRPAGE, 0);
                try {
                    BitMgrLogRedoUndo update = new BitMgrLogRedoUndo(
                            OneBitMgr.moduleId, TYPE_BITMGRLOGREDOUNDO);
                    update.index = 0;
                    update.newValue = 17;
                    Lsn lsn = winner.logInsert(pin.getPage(), update);
                    if (checkpointBeforeUpdate) {
                        db.manager.checkpoint();
                    }
                    db.bits.redo(pin.getPage(), update);
                    pin.setDirty(lsn);
                    if (!checkpointBeforeUpdate) {
                        db.manager.checkpoint();
                    }
                } finally {
                    pin.unfix();
                }
                winner.commit();
            }
            for (int restart = 1; restart <= 2; restart++) {
                try (RestartStore db = new RestartStore(p, false)) {
                    Transaction reader = db.begin();
                    assertEquals("winner on restart " + restart, 17, db.bits.getBit(reader, 0));
                    assertEquals("loser on restart " + restart, 0, db.bits.getBit(reader, 1));
                    reader.commit();
                }
            }
        } finally {
            new FileStorageContainerFactory(platform, p).drop();
        }
    }

    private void checkpointPast(RestartStore db, int file) {
        for (int n = 0; n < 10; n++) {
            db.manager.checkpoint();
            if (db.wal.getCheckpointLsn().getIndex() > file) {
                return;
            }
        }
        fail("Checkpoint did not advance past file " + file);
    }

    public void testRestartAfterArchiveCleanup() throws Exception {
        Properties p = restartProperties();
        p.setProperty("log.file.size", "512");
        p.setProperty("log.group.files", "1");
        p.setProperty("log.flush.interval", "3600");
        try {
            try (RestartStore db = new RestartStore(p, true)) {
                // One slot guarantees each predecessor is archived before reuse.
                checkpointPast(db, 1);
                Transaction loser = db.begin();
                db.bits.changeBit(loser, 0, 17);
                Lsn first = loser.getLastLsn();
                db.buffers.writeBuffers();
                Transaction winner = db.begin();
                db.bits.changeBit(winner, 2, 23);
                winner.commit();
                checkpointPast(db, first.getIndex());
                assertEquals(first, db.wal.getOldestInterestingLsn());
                assertTrue(db.files.exists("./1.log"));
                TestWalCrash.runArchiveCleaner(db.wal);
                assertFalse(db.files.exists("./1.log"));
                assertTrue(db.files.exists("./" + first.getIndex() + ".log"));
                db.bits.changeBit(loser, 1, 42);
                Loggable last = db.records.getInstance(db.wal.read(loser.getLastLsn()));
                assertEquals(first, last.getPrevTrxLsn());
            }
            for (int pass = 1; pass <= 2; pass++) {
                try (RestartStore db = new RestartStore(p, false)) {
                    Transaction reader = db.begin();
                    assertEquals(0, db.bits.getBit(reader, 0));
                    assertEquals(0, db.bits.getBit(reader, 1));
                    assertEquals(23, db.bits.getBit(reader, 2));
                    reader.commit();
                }
            }
        } finally {
            new FileStorageContainerFactory(platform, p).drop();
        }
    }

    public void testRestartAfterLocalPrepare() throws Exception {
        checkLocalPrepare(true, null);
    }

    public void testRestartDuringPreparedUndo() throws Exception {
        checkLocalPrepare(true, Compensation.class);
    }

    public void testRestartAfterPreparedAbortEnd() throws Exception {
        checkLocalPrepare(false, TransactionManagerImpl.TrxEnd.class);
    }

    private void checkLocalPrepare(boolean updates, Class<?> recoveryCut) throws Exception {
        Properties p = restartProperties();
        p.setProperty("log.flush.interval", "3600");
        Lsn prepare;
        Lsn first = new Lsn();
        try {
            try (RestartStore db = new RestartStore(p, true, TransactionManagerImpl.TrxPrepare.class)) {
                db.storage.register(2, db.files.create("second"));
                Transaction trx = db.begin();
                if (updates) {
                    db.bits.changeBit(trx, 0, 17);
                    first = trx.getLastLsn();
                    db.buffers.writeBuffers();
                }
                db.manager.checkpoint();
                if (updates) {
                    db.bits.changeBit(trx, 1, 42);
                }
                trx.schedulePostCommitAction(new TestAction(2));
                assertThrows(InterruptedAction.class, trx::commit);
                prepare = db.wal.getDurableLsn();
                assertEquals(prepare, db.wal.getMaxLsn());
                assertTrue(db.actions.isEmpty());
            }
            if (recoveryCut != null) {
                assertThrows(InterruptedAction.class, () -> {
                    try (RestartStore ignored = new RestartStore(p, false, recoveryCut)) {
                        fail("Recovery did not reach " + recoveryCut);
                    }
                });
            }
            for (int pass = 1; pass <= 2; pass++) {
                try (RestartStore db = new RestartStore(p, false)) {
                    assertTrue(db.actions.isEmpty());
                    assertNotNull(db.storage.getInstance(2));
                    checkAbortChain(db, prepare, first);
                    Transaction reader = db.begin();
                    assertEquals("pre-checkpoint update", 0, db.bits.getBit(reader, 0));
                    assertEquals("post-checkpoint update", 0, db.bits.getBit(reader, 1));
                    reader.commit();
                }
            }
        } finally {
            new FileStorageContainerFactory(platform, p).drop();
        }
    }

    private void checkAbortChain(RestartStore db, Lsn prepare, Lsn first) {
        LogReader reader = db.wal.getForwardScanningReader(prepare);
        try {
            Loggable previous = db.records.getInstance(reader.getNext());
            assertTrue(previous instanceof TransactionManagerImpl.TrxPrepare);
            Loggable abort = db.records.getInstance(reader.getNext());
            assertTrue(abort instanceof TransactionManagerImpl.TrxAbort);
            assertEquals(prepare, abort.getPrevTrxLsn());
            previous = abort;
            if (!first.isNull()) {
                // Restart after the first CLR must resume at the earlier
                // update, without compensating the later update twice.
                for (int index = 1; index >= 0; index--) {
                    BitMgrLogCLR clr = (BitMgrLogCLR) db.records.getInstance(reader.getNext());
                    assertEquals(index, clr.getIndex());
                    assertEquals(previous.getLsn(), clr.getPrevTrxLsn());
                    assertEquals(index == 1 ? first : new Lsn(), clr.getUndoNextLsn());
                    previous = clr;
                }
            }
            Loggable end = db.records.getInstance(reader.getNext());
            assertTrue(end instanceof TransactionManagerImpl.TrxEnd);
            assertEquals(previous.getLsn(), end.getPrevTrxLsn());
        } finally {
            reader.close();
        }
    }

    public void testRestartAfterCommitEndAcrossSwitch() throws Exception {
        Properties p = restartProperties();
        // Prepare plus its action fits, but the following End needs a new file.
        p.setProperty("log.file.size", "224");
        p.setProperty("log.group.files", "1");
        try {
            try (RestartStore db = new RestartStore(p, true, TransactionManagerImpl.TrxEnd.class)) {
                db.storage.register(2, db.files.create("second"));
                db.manager.checkpoint();
                Transaction trx = db.begin();
                db.bits.changeBit(trx, 0, 17);
                trx.schedulePostCommitAction(new TestAction(2));
                assertThrows(InterruptedAction.class, trx::commit);
                Lsn end = db.wal.getDurableLsn();
                Loggable record = db.records.getInstance(db.wal.read(end));
                assertTrue(record instanceof TransactionManagerImpl.TrxEnd);
                assertEquals(end.getIndex() - 1, record.getPrevTrxLsn().getIndex());
                assertTrue(db.actions.isEmpty());
            }
            for (int pass = 1; pass <= 2; pass++) {
                try (RestartStore db = new RestartStore(p, false)) {
                    assertEquals(pass == 1 ? List.of(2) : List.of(), db.actions);
                    assertNull(db.storage.getInstance(2));
                    Transaction reader = db.begin();
                    assertEquals(17, db.bits.getBit(reader, 0));
                    reader.commit();
                }
            }
        } finally {
            new FileStorageContainerFactory(platform, p).drop();
        }
    }

    public void testRestartPostCommitActions() throws Exception {
        Properties p = restartProperties();
        try {
            try (RestartStore db = new RestartStore(p, true)) {
                db.storage.register(2, db.files.create("second"));
                db.manager.checkpoint();
                Transaction trx = db.begin();
                trx.schedulePostCommitAction(new TestAction(1));
                trx.schedulePostCommitAction(new TestAction(2));
                trx.schedulePostCommitAction(new TestAction(3));
                db.interruptAt = 3;
                try {
                    trx.commit();
                    fail("Expected interruption after durable transaction end");
                } catch (InterruptedAction expected) {
                    assertEquals(List.of(1, 2), db.actions);
                }
            }
            try (RestartStore db = new RestartStore(p, false)) {
                assertEquals(List.of(3), db.actions);
                assertNull(db.storage.getInstance(1));
                assertNull(db.storage.getInstance(2));
            }
            try (RestartStore db = new RestartStore(p, false)) {
                assertTrue(db.actions.isEmpty());
            }
        } finally {
            new FileStorageContainerFactory(platform, p).drop();
        }
    }

    public void testContainerOpenExcludesCheckpoint() throws Exception {
        Properties p = restartProperties();
        try (RestartStore db = new RestartStore(p, true)) {
            CountDownLatch serializing = new CountDownLatch(1);
            CountDownLatch resume = new CountDownLatch(1);
            BitMgrLogOpenContainer open = new BitMgrLogOpenContainer(
                    OneBitMgr.moduleId, TYPE_BITMGRLOGOPENCONTAINER) {
                @Override
                public void store(ByteBuffer bb) {
                    super.store(bb);
                    serializing.countDown();
                    try {
                        assertTrue(resume.await(5, TimeUnit.SECONDS));
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new AssertionError(e);
                    }
                }
            };
            open.setContainerId(2);
            open.setName("second");
            FutureTask<Lsn> insert = new FutureTask<>(
                    () -> db.manager.logNonTransactionRelatedOperation(open));
            Thread worker = Thread.ofPlatform().start(insert);
            try {
                assertTrue(serializing.await(5, TimeUnit.SECONDS));
                if (db.manager.latch.tryExclusiveLock()) {
                    db.manager.latch.unlockExclusive();
                    fail("Checkpoint could overlap container-open logging");
                }
            } finally {
                resume.countDown();
                worker.join(5000);
            }
            assertEquals(insert.get(5, TimeUnit.SECONDS), db.wal.getMaxLsn());
            db.manager.checkpoint();
        } finally {
            new FileStorageContainerFactory(platform, p).drop();
        }
    }

    public void testRestartOpenBeforePageUpdate() throws Exception {
        Properties p = restartProperties();
        try {
            try (RestartStore db = new RestartStore(p, true)) {
                db.storage.register(2, db.files.create("second"));
                BitMgrLogOpenContainer open = new BitMgrLogOpenContainer(
                        OneBitMgr.moduleId, TYPE_BITMGRLOGOPENCONTAINER);
                open.setContainerId(2);
                open.setName("second");
                db.manager.logNonTransactionRelatedOperation(open);
                Transaction trx = db.begin();
                db.bits.changeBit(trx, 0, 23);
                trx.commit();
            }
            try (RestartStore db = new RestartStore(p, false)) {
                assertNotNull(db.storage.getInstance(2));
            }
        } finally {
            new FileStorageContainerFactory(platform, p).drop();
        }
    }

    public static Test suite() {
        TestSuite suite = new TestSuite();
        suite.addTest(new TestTransactionManager2("testTrxMgrStart"));
        suite.addTest(new TestTransactionManager2("testBitMgrCreateContainer"));
        suite.addTest(new TestTransactionManager2("testBitMgrSingleThread"));
        suite.addTest(new TestTransactionManager2("testBitMgrSingleThreadRestart"));
        suite.addTest(new TestTransactionManager2("testTrxLocking"));
        suite.addTest(new TestTransactionManager2("testRedoIncludesInitialRecoveryLsn"));
        suite.addTest(new TestTransactionManager2("testRedoSkipsThroughStoredPageLsn"));
        suite.addTest(new TestTransactionManager2("testRestartPinnedPage"));
        suite.addTest(new TestTransactionManager2("testRestartAfterArchiveCleanup"));
        suite.addTest(new TestTransactionManager2("testRestartAfterLocalPrepare"));
        suite.addTest(new TestTransactionManager2("testRestartDuringPreparedUndo"));
        suite.addTest(new TestTransactionManager2("testRestartAfterPreparedAbortEnd"));
        suite.addTest(new TestTransactionManager2("testRestartAfterCommitEndAcrossSwitch"));
        suite.addTest(new TestTransactionManager2("testRestartPostCommitActions"));
        suite.addTest(new TestTransactionManager2("testContainerOpenExcludesCheckpoint"));
        suite.addTest(new TestTransactionManager2("testRestartOpenBeforePageUpdate"));
        suite.addTest(new TestTransactionManager2("testRestartBeforeSetDirty"));
        return suite;
    }



}
