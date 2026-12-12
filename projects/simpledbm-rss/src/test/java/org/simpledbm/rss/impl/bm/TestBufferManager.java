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

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import junit.framework.Test;
import junit.framework.TestSuite;
import org.simpledbm.common.api.registry.ObjectRegistry;
import org.simpledbm.common.impl.registry.ObjectRegistryImpl;
import org.simpledbm.junit.BaseTestCase;
import org.simpledbm.rss.api.bm.BufferAccessBlock;
import org.simpledbm.rss.api.bm.BufferManager;
import org.simpledbm.rss.api.latch.LatchFactory;
import org.simpledbm.rss.api.pm.Page;
import org.simpledbm.rss.api.pm.PageFactory;
import org.simpledbm.rss.api.pm.PageId;
import org.simpledbm.rss.api.pm.PageManager;
import org.simpledbm.rss.api.st.StorageContainer;
import org.simpledbm.rss.api.st.StorageContainerFactory;
import org.simpledbm.rss.api.st.StorageManager;
import org.simpledbm.rss.api.wal.Lsn;
import org.simpledbm.rss.impl.latch.LatchFactoryImpl;
import org.simpledbm.rss.impl.pm.PageManagerImpl;
import org.simpledbm.rss.impl.st.FileStorageContainerFactory;
import org.simpledbm.rss.impl.st.StorageManagerImpl;

/**
 * Contains test cases for Buffer Manager module.
 * 
 * <p>
 * TODO: Test accessing page from non-existent container.
 * <p>
 * TODO: Test case when page is written to non-existent container. First fix a
 * new page. And then attempt to write it.
 * <p>
 * TODO: Test interaction between read/write access to pages.
 * <p>
 * TODO: Test that read access is possible while buffer write is going on, but
 * not write access.
 * 
 * @author Dibyendu Majumdar
 * @since 18-Aug-2005
 */
public class TestBufferManager extends BaseTestCase {

    static final short TYPE_MYPAGE = 25000;

    public TestBufferManager(String arg0) {
        super(arg0);
    }

    static public class MyPage extends Page {

        int i = 0;

        boolean tryUpgrade() {
            return lock.tryUpgradeUpdateLock();
        }

        boolean tryUpdate() {
            return lock.tryUpdateLock();
        }

        boolean tryExclusive() {
            return lock.tryExclusiveLock();
        }

        MyPage(PageManager pageFactory, int type, PageId pageId) {
            super(pageFactory, type, pageId);
        }

        MyPage(PageManager pageFactory, PageId pageId, ByteBuffer bb) {
            super(pageFactory, pageId, bb);
            i = bb.getInt();
        }

        /**
         * @see org.simpledbm.rss.api.pm.Page#store(java.nio.ByteBuffer)
         */
        @Override
        public void store(ByteBuffer bb) {
            super.store(bb);
            bb.putInt(i);
        }

        static class MyPageFactory implements PageFactory {

            final PageManager pageManager;

            public MyPageFactory(PageManager pageManager) {
                this.pageManager = pageManager;
            }

            public Page getInstance(int type, PageId pageId) {
                return new MyPage(pageManager, type, pageId);
            }

            public Page getInstance(PageId pageId, ByteBuffer bb) {
                return new MyPage(pageManager, pageId, bb);
            }

            public int getPageType() {
                return TYPE_MYPAGE;
            }

        }
    }

    public void testCase1() throws Exception {
        Properties properties = new Properties();
        properties
                .setProperty("storage.basePath", "testdata/TestBufferManager");
        properties.setProperty("logging.properties.file",
                "classpath:simpledbm.logging.properties");
        properties.setProperty("logging.properties.type", "log4j");
//        final Platform platform = new PlatformImpl(properties);
        final StorageContainerFactory storageFactory = new FileStorageContainerFactory(
                platform, properties);
        ObjectRegistry objectFactory = new ObjectRegistryImpl(platform,
                properties);
        StorageManager storageManager = new StorageManagerImpl(platform,
                properties);
        LatchFactory latchFactory = new LatchFactoryImpl(platform, properties);
        PageManager pageFactory = new PageManagerImpl(platform, objectFactory,
                storageManager, latchFactory, properties);
        BufferManagerImpl bufmgr = new BufferManagerImpl(platform, null,
                pageFactory, 3, 11);

        String name = "testfile.dat";

        StorageContainer sc = storageFactory.create(name);
        storageManager.register(1, sc);
        objectFactory.registerSingleton(TYPE_MYPAGE, new MyPage.MyPageFactory(
                pageFactory));

        bufmgr.start();

        BufferAccessBlock bab = bufmgr.fixExclusive(new PageId(1, 0), true,
                TYPE_MYPAGE, 0);
        MyPage page = (MyPage) bab.getPage();
        page.i = 534;
        bab.setDirty(new Lsn(97, 45));
        bab.unfix();
        bufmgr.writeBuffers();
        bab = bufmgr.fixShared(new PageId(1, 0), 0);
        page = (MyPage) bab.getPage();
        // System.out.println("Retrieved page contents = " + page);
        assertEquals(page.i, 534);
        assertEquals(page.getPageLsn(), new Lsn(97, 45));
        assertEquals(page.getPageId(), new PageId(1, 0));
        assertEquals(page.getType(), TYPE_MYPAGE);
        bab.unfix();
        bufmgr.shutdown();
        storageManager.shutdown();

        sc = storageFactory.open(name);
        storageManager.register(1, sc);
        bufmgr = new BufferManagerImpl(platform, null, pageFactory, 3, 11);
        bufmgr.start();
        bab = bufmgr.fixShared(new PageId(1, 0), 0);
        page = (MyPage) bab.getPage();
        // System.out.println("Retrieved page contents = " + page);
        assertEquals(page.i, 534);
        assertEquals(page.getPageLsn(), new Lsn(97, 45));
        assertEquals(page.getPageId(), new PageId(1, 0));
        assertEquals(page.getType(), TYPE_MYPAGE);
        bab.unfix();
        bufmgr.shutdown();
        storageManager.shutdown();
        storageFactory.delete("testfile.dat");
    }

    public void testCase2() throws Exception {
        Properties properties = new Properties();
        properties
                .setProperty("storage.basePath", "testdata/TestBufferManager");
        properties.setProperty("logging.properties.file",
                "classpath:simpledbm.logging.properties");
        properties.setProperty("logging.properties.type", "log4j");
//        final Platform platform = new PlatformImpl(properties);
        final StorageContainerFactory storageFactory = new FileStorageContainerFactory(
                platform, properties);
        final ObjectRegistry objectFactory = new ObjectRegistryImpl(platform,
                properties);
        final StorageManager storageManager = new StorageManagerImpl(platform,
                properties);
        final LatchFactory latchFactory = new LatchFactoryImpl(platform,
                properties);
        final PageManager pageFactory = new PageManagerImpl(platform,
                objectFactory, storageManager, latchFactory, properties);
        final BufferManager bufmgr = new BufferManagerImpl(platform, null,
                pageFactory, 3, 11);
        String name = "testfile.dat";
        storageManager.register(1, storageFactory.create(name));
        objectFactory.registerSingleton(TYPE_MYPAGE, new MyPage.MyPageFactory(pageFactory));
        bufmgr.start();
        try {
            PageId id = new PageId(1, 1);
            BufferAccessBlock first = bufmgr.fixExclusive(id, true, TYPE_MYPAGE, 0);
            MyPage page = (MyPage) first.getPage();
            CountDownLatch attempted = new CountDownLatch(2);
            var writers = new ArrayList<FutureTask<Void>>();
            try {
                for (int i = 0; i < 2; i++) {
                    FutureTask<Void> writer = new FutureTask<>(() -> {
                        assertFalse(page.tryExclusive());
                        attempted.countDown();
                        BufferAccessBlock handle = bufmgr.fixExclusive(id, false, TYPE_MYPAGE, 0);
                        try {
                            assertSame(page, handle.getPage());
                            page.i++;
                            handle.setDirty(new Lsn());
                        } finally {
                            handle.unfix();
                        }
                        return null;
                    });
                    writers.add(writer);
                    Thread.ofPlatform().daemon().start(writer);
                }
                assertTrue(attempted.await(5, TimeUnit.SECONDS));
                page.i++;
                first.setDirty(new Lsn());
            } finally {
                first.unfix();
            }
            for (FutureTask<Void> writer : writers) {
                writer.get(5, TimeUnit.SECONDS);
            }
            BufferAccessBlock result = bufmgr.fixShared(id, 0);
            try {
                assertEquals(3, ((MyPage) result.getPage()).i);
            } finally {
                result.unfix();
            }
        } finally {
            bufmgr.shutdown();
            storageManager.shutdown();
            storageFactory.delete(name);
        }
    }

    /**
     * Multiple thread concurrent read/write test, supporting 3 different
     * scenarios:
     * <p>
     * <ul>
     * <li>
     * If (scenario == 3), 3 threads update the same page.</li>
     * <li>
     * If (scenario == 2), 3 threads update 5 pages.</li>
     * <li>
     * If (scenario == 1), 3 threads update 2 pages.</li>
     * </ul>
     * <p>
     * BufMgr can only have 3 pages in memory, therefore scenario == 2 results
     * in IO.
     */
    public void runtests(int scenario) throws Exception {

        Properties properties = new Properties();
        properties
                .setProperty("storage.basePath", "testdata/TestBufferManager");
        properties.setProperty("logging.properties.file",
                "classpath:simpledbm.logging.properties");
        properties.setProperty("logging.properties.type", "log4j");
//        final Platform platform = new PlatformImpl(properties);
        final StorageContainerFactory storageFactory = new FileStorageContainerFactory(
                platform, properties);
        final ObjectRegistry objectFactory = new ObjectRegistryImpl(platform,
                properties);
        final StorageManager storageManager = new StorageManagerImpl(platform,
                properties);
        final LatchFactory latchFactory = new LatchFactoryImpl(platform,
                properties);
        final PageManager pageFactory = new PageManagerImpl(platform,
                objectFactory, storageManager, latchFactory, properties);
        final BufferManager bufmgr = new BufferManagerImpl(platform, null,
                pageFactory, 3, 11);
        final AtomicInteger errCount = new AtomicInteger(0);
        final int testing = scenario;
        final int ITERATIONS = 10;
        final int UPDATES_PER_ITERATION = 100;
        final int UPDATES_PER_THREAD = ITERATIONS * UPDATES_PER_ITERATION;
        final int NUM_THREADS = 3;
        final int TOTAL_UPDATES = UPDATES_PER_THREAD * NUM_THREADS;
        final int page_count[] = new int[] { 0, 2, 5, 1 };
        final int expected_values[] = new int[] { 0,
                TOTAL_UPDATES / page_count[1], TOTAL_UPDATES / page_count[2],
                TOTAL_UPDATES / page_count[3] };

        final AtomicInteger calculated_values[] = new AtomicInteger[6];

        for (int i = 0; i < calculated_values.length; i++) {
            calculated_values[i] = new AtomicInteger(0);
        }

        String name = "testfile.dat";
        StorageContainer sc = storageFactory.create(name);
        storageManager.register(1, sc);
        objectFactory.registerSingleton(TYPE_MYPAGE, new MyPage.MyPageFactory(
                pageFactory));

        bufmgr.start();

        Runnable r3 = new Runnable() {
            public void run() {
                int pageno = 1;
                try {
                    for (int y = 1; y <= ITERATIONS; y++) {
                        for (int z = 1; z <= UPDATES_PER_ITERATION; z++) {
                            PageId pageId = new PageId(1, pageno);
                            BufferAccessBlock bab = null;
                            bab = bufmgr.fixExclusive(pageId, false,
                                    TYPE_MYPAGE, 0);
                            MyPage page = (MyPage) bab.getPage();
                            int i = page.i;
                            i = i + 1;
                            page.i = i;
                            //                            System.err.println(Thread.currentThread().getName()
                            //                                    + ": Value of i in page " + pageId
                            //                                    + " has been set to " + i);
                            bab.setDirty(new Lsn());
                            bab.unfix();
                            calculated_values[pageno].incrementAndGet();
                            pageno++;
                            if (pageno > page_count[testing]) {
                                pageno = 1;
                            }
                        }
                    }
                } catch (Exception e) {
                    e.printStackTrace();
                    errCount.incrementAndGet();
                }
            }
        };

        /* Initialize the pages */
        BufferAccessBlock bufab;
        for (int y = 1; y <= page_count[testing]; y++) {
            bufab = bufmgr.fixExclusive(new PageId(1, y), true, TYPE_MYPAGE, 0);
            bufab.setDirty(new Lsn());
            bufab.unfix();
        }

        /* Run the test scenario */
        Thread threads[] = new Thread[NUM_THREADS];
        for (int i = 0; i < threads.length; i++) {
            threads[i] = new Thread(r3, "Thread " + i);
        }
        for (int i = 0; i < threads.length; i++) {
            threads[i].start();
        }
        for (int i = 0; i < threads.length; i++) {
            threads[i].join(30000);
            assertFalse("Buffer worker failed to finish", threads[i].isAlive());
        }
        assertEquals(0, errCount.get());
        /* Verify that the test was successful */
        for (int z = 1; z <= page_count[testing]; z++) {
            PageId pageId = new PageId(1, z);
            BufferAccessBlock bab = bufmgr.fixShared(pageId, 0);
            MyPage page = (MyPage) bab.getPage();
            int i = page.i;
            bab.unfix();
            //            System.err.println("Expected value = " + expected_values[testing]);
            //            System.err.println("Calculated value = " + calculated_values[z]);
            assertEquals(expected_values[testing], i);
            System.err.println(Thread.currentThread().getName()
                    + ": Validated that value of i in page " + pageId + " is "
                    + expected_values[testing]);
        }

        bufmgr.shutdown();
        storageManager.shutdown();
        storageFactory.delete("testfile.dat");
    }

    public void testCase3() throws Exception {
        runtests(1);
    }

    public void testCase4() throws Exception {
        runtests(2);
    }

    public void testCase5() throws Exception {
        runtests(3);
    }

    public void testCase6() throws Exception {
        checkUpdateAndReader(true);
    }

    public void testCase7() throws Exception {
        checkUpdateAndReader(false);
    }

    private void checkUpdateAndReader(boolean updateFirst) throws Exception {
        Properties properties = new Properties();
        properties
                .setProperty("storage.basePath", "testdata/TestBufferManager");
        properties.setProperty("logging.properties.file",
                "classpath:simpledbm.logging.properties");
        properties.setProperty("logging.properties.type", "log4j");
//        final Platform platform = new PlatformImpl(properties);
        final StorageContainerFactory storageFactory = new FileStorageContainerFactory(
                platform, properties);
        final ObjectRegistry objectFactory = new ObjectRegistryImpl(platform,
                properties);
        final StorageManager storageManager = new StorageManagerImpl(platform,
                properties);
        final LatchFactory latchFactory = new LatchFactoryImpl(platform,
                properties);
        final PageManager pageFactory = new PageManagerImpl(platform,
                objectFactory, storageManager, latchFactory, properties);
        final BufferManager bufmgr = new BufferManagerImpl(platform, null,
                pageFactory, 3, 11);
        String name = "testfile.dat";
        storageManager.register(1, storageFactory.create(name));
        objectFactory.registerSingleton(TYPE_MYPAGE, new MyPage.MyPageFactory(pageFactory));
        bufmgr.start();
        try {
            PageId id = new PageId(1, 0);
            BufferAccessBlock initial = bufmgr.fixExclusive(id, true, TYPE_MYPAGE, 0);
            initial.setDirty(new Lsn());
            initial.unfix();
            CountDownLatch acquired = new CountDownLatch(1);
            CountDownLatch release = new CountDownLatch(1);
            FutureTask<Void> worker = new FutureTask<>(() -> {
                BufferAccessBlock other = updateFirst ? bufmgr.fixShared(id, 0)
                        : bufmgr.fixForUpdate(id, 0);
                try {
                    assertTrue(updateFirst ? other.isLatchedShared() : other.isLatchedForUpdate());
                    acquired.countDown();
                    assertTrue(release.await(10, TimeUnit.SECONDS));
                } finally {
                    other.unfix();
                }
                return null;
            });
            BufferAccessBlock first = updateFirst ? bufmgr.fixForUpdate(id, 0)
                    : bufmgr.fixShared(id, 0);
            try {
                MyPage page = (MyPage) first.getPage();
                Thread.ofPlatform().daemon().start(worker);
                assertTrue(acquired.await(5, TimeUnit.SECONDS));
                if (updateFirst) {
                    assertFalse(page.tryUpgrade());
                    release.countDown();
                    first.upgradeUpdateLatch();
                    assertTrue(first.isLatchedExclusively());
                    first.downgradeExclusiveLatch();
                    assertTrue(first.isLatchedForUpdate());
                } else {
                    assertFalse(page.tryUpdate());
                    first.unfix();
                    first = null;
                    release.countDown();
                    first = bufmgr.fixForUpdate(id, 0);
                    assertTrue(first.isLatchedForUpdate());
                }
            } finally {
                release.countDown();
                if (first != null) {
                    first.unfix();
                }
            }
            worker.get(5, TimeUnit.SECONDS);
        } finally {
            bufmgr.shutdown();
            storageManager.shutdown();
            storageFactory.delete(name);
        }
    }

    public static Test suite() {
        TestSuite suite = new TestSuite();
        suite.addTest(new TestBufferManager("testCase1"));
        suite.addTest(new TestBufferManager("testCase2"));
        suite.addTest(new TestBufferManager("testCase3"));
        suite.addTest(new TestBufferManager("testCase4"));
        suite.addTest(new TestBufferManager("testCase5"));
        suite.addTest(new TestBufferManager("testCase6"));
        suite.addTest(new TestBufferManager("testCase7"));
        return suite;
    }


}
