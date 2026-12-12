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
package org.simpledbm.rss.impl.st;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Properties;

import junit.framework.Test;
import junit.framework.TestSuite;
import org.simpledbm.junit.BaseTestCase;
import org.simpledbm.rss.api.st.StorageContainer;
import org.simpledbm.rss.api.st.StorageContainerFactory;
import org.simpledbm.rss.api.st.StorageContainerInfo;
import org.simpledbm.rss.api.st.StorageException;
import org.simpledbm.rss.api.st.StorageManager;

/**
 * Test cases for Storage Container (IO) module.
 * 
 * @author Dibyendu Majumdar
 * @since 21-Aug-2005
 */
public class TestStorageContainer extends BaseTestCase {

    public TestStorageContainer(String arg0) {
        super(arg0);
    }

    public void testCreate() throws Exception {
        String name = "testfile";
        File file = new File("testdata/TestStorageContainer/" + name);
        file.delete();
        assertTrue(!file.exists());
        Properties properties = new Properties();
        properties.setProperty("storage.basePath",
                "testdata/TestStorageContainer");
        final StorageContainerFactory factory = new FileStorageContainerFactory(
                platform, properties);
        StorageContainer sc = factory.create(name);
        sc.write(0, new byte[10], 0, 10);
        sc.flush();
        assertTrue(file.exists());
        assertTrue(file.length() == 10);
        sc.close();
        assertTrue(file.exists());
        assertTrue(file.length() == 10);
        sc = factory.open(name);
        sc.close();
        assertTrue(file.exists());
        assertTrue(file.length() == 10);
        try {
            sc = factory.createIfNotExisting(name);
            fail("Error: should fail to create a container if it already exists");
        } catch (StorageException e) {
            assertTrue(e.getErrorCode() == 17);
        }
        assertTrue(file.exists());
        assertTrue(file.length() == 10);
        file.delete();
        try {
            sc = factory.open(name);
            fail("Error: should fail as the container has been deleted");
        } catch (Exception e) {
        }
    }

    public void testCase2() throws Exception {
        Properties properties = new Properties();
        properties.setProperty("storage.basePath",
                "testdata/TestStorageContainer");
        final StorageContainerFactory factory = new FileStorageContainerFactory(
                platform, properties);
        StorageManager storageManager = new StorageManagerImpl(platform,
                properties);
        String name = "testfile";
        File file = new File("testdata/TestStorageContainer/" + name);
        file.delete();
        assertTrue(!file.exists());
        StorageContainerInfo[] activeContainers = storageManager
                .getActiveContainers();
        assertEquals(activeContainers.length, 0);
        StorageContainer sc = factory.create(name);
        storageManager.register(1, sc);
        activeContainers = storageManager.getActiveContainers();
        assertEquals(activeContainers.length, 1);
        assertEquals(activeContainers[0].getContainerId(), 1);
        assertEquals(activeContainers[0].getName(), "testfile");
        storageManager.shutdown();
        activeContainers = storageManager.getActiveContainers();
        assertEquals(activeContainers.length, 0);
        assertTrue(file.exists());
        factory.delete("testfile");
        assertFalse(file.exists());
    }

    public void testCase3() throws Exception {
        Properties properties = new Properties();
        properties.setProperty("storage.basePath",
                "testdata/TestStorageContainer");
        final StorageContainerFactory factory = new FileStorageContainerFactory(
                platform, properties);
        factory.create("testfile1").close();
        factory.create("./testfile2").close();
        factory.create("./mypath/testfile2").close();
        factory.delete("./mypath/testfile2");
        factory.delete("./testfile2");
        factory.delete("testfile1");
    }

    private Properties storageProperties(File directory) {
        Properties properties = new Properties();
        properties.setProperty("storage.basePath", directory.getPath());
        return properties;
    }

    public void testDropTargetValidation() throws Exception {
        Path cwd = new File(".").toPath().toRealPath();
        for (Path dir = cwd; dir != null; dir = dir.getParent()) {
            try {
                FileStorageContainerFactory.validateDropTarget(dir);
                fail("Unsafe drop target accepted " + dir);
            } catch (IOException expected) {
                // Test validation alone so a regression cannot delete the working tree.
            }
        }
    }

    public void testDropLeavesLinkTargetIntact() throws Exception {
        Path storage = Files.createTempDirectory("st-drop");
        Path outside = Files.createTempDirectory("st-outside");
        Path marker = Files.createFile(outside.resolve("marker"));
        Path link = storage.resolve("link");
        try {
            try {
                Files.createSymbolicLink(link, outside);
            } catch (UnsupportedOperationException | IOException e) {
                System.out.println("Skipping symbolic link test: " + e);
                return;
            }
            StorageContainerFactory factory = new FileStorageContainerFactory(
                    platform, storageProperties(storage.toFile()));
            factory.drop();
            assertFalse(Files.exists(storage));
            assertTrue(Files.exists(marker));
        } finally {
            Files.deleteIfExists(link);
            Files.deleteIfExists(storage);
            Files.deleteIfExists(marker);
            Files.deleteIfExists(outside);
        }
    }

    public void testPositionedRead() throws Exception {
        File dir = Files.createTempDirectory("st-read").toFile();
        StorageContainerFactory factory = new FileStorageContainerFactory(
                platform, storageProperties(dir));
        StorageContainer sc = factory.create("data");
        try {
            sc.write(0, new byte[] { 1, 2, 3, 4 }, 1, 3);
            byte[] data = new byte[5];
            assertEquals(2, sc.read(1, data, 1, 4));
            assertEquals(0, data[0]);
            assertEquals(3, data[1]);
            assertEquals(4, data[2]);
            assertEquals(0, data[3]);
            assertEquals(-1, sc.read(3, data, 0, 1));
        } finally {
            sc.close();
            factory.drop();
        }
    }

    public void testInvalidModes() {
        for (String key : new String[] { "storage.createMode", "storage.openMode",
                "storage.flushMode" }) {
            Properties properties = new Properties();
            properties.setProperty(key, "invalid");
            try {
                new FileStorageContainerFactory(platform, properties);
                fail("Accepted invalid " + key);
            } catch (StorageException e) {
                assertEquals(25, e.getErrorCode());
            }
        }
    }

    public void testReinitializeAfterDrop() throws Exception {
        File dir = Files.createTempDirectory("st-init").toFile();
        StorageContainerFactory factory = new FileStorageContainerFactory(
                platform, storageProperties(dir));
        factory.init();
        factory.drop();
        assertFalse(dir.exists());
        factory.init();
        try {
            assertTrue(dir.isDirectory());
        } finally {
            dir.delete();
        }
    }

    public void testDirectoryIsNotContainer() throws Exception {
        File dir = Files.createTempDirectory("st-dir").toFile();
        StorageContainerFactory factory = new FileStorageContainerFactory(
                platform, storageProperties(dir));
        try {
            factory.create("nested/data").close();
            assertTrue(factory.exists("nested/data"));
            assertFalse(factory.exists("nested"));
        } finally {
            factory.drop();
        }
    }

    public void testReplacementClosesPreviousContainer() throws Exception {
        File dir = Files.createTempDirectory("st-register").toFile();
        Properties properties = storageProperties(dir);
        StorageContainerFactory factory = new FileStorageContainerFactory(platform, properties);
        StorageManager manager = new StorageManagerImpl(platform, properties);
        StorageContainer first = factory.create("first");
        try {
            manager.register(1, first);
            manager.register(1, first);
            first.flush();
            StorageContainer second = factory.create("second");
            manager.register(1, second);
            assertSame(second, manager.getInstance(1));
            try {
                first.flush();
                first.close();
                fail("Replaced container still open");
            } catch (StorageException e) {
                assertEquals(1, e.getErrorCode());
            }
            second.flush();
            manager.remove(1);
            assertNull(manager.getInstance(1));
        } finally {
            manager.shutdown();
            factory.drop();
        }
    }

    public void testReadOnlyLock() throws Exception {
        File dir = Files.createTempDirectory("st-readonly").toFile();
        Properties properties = storageProperties(dir);
        properties.setProperty("storage.openMode", "r");
        StorageContainerFactory factory = new FileStorageContainerFactory(platform, properties);
        factory.create("data").close();
        StorageContainer sc = factory.open("data");
        try {
            sc.lock();
            fail("Exclusive lock acquired on read-only file");
        } catch (StorageException e) {
            assertEquals(8, e.getErrorCode());
        } finally {
            sc.close();
            factory.drop();
        }
    }

    public void testExclusiveLock() throws Exception {
        File dir = Files.createTempDirectory("st-lock").toFile();
        StorageContainerFactory factory = new FileStorageContainerFactory(
                platform, storageProperties(dir));
        StorageContainer first = factory.create("lockfile");
        try {
            StorageContainer second = factory.open("lockfile");
            try {
                first.lock();
                try {
                    second.lock();
                    fail("Second handle acquired an exclusive lock");
                } catch (StorageException e) {
                    assertEquals(8, e.getErrorCode());
                }
                first.unlock();
                second.lock();
                second.unlock();
            } finally {
                second.close();
            }
        } finally {
            first.close();
            factory.drop();
        }
    }

    public static Test suite() {
        TestSuite suite = new TestSuite();
        suite.addTest(new TestStorageContainer("testCreate"));
        suite.addTest(new TestStorageContainer("testCase2"));
        suite.addTest(new TestStorageContainer("testCase3"));
        suite.addTest(new TestStorageContainer("testInvalidModes"));
        suite.addTest(new TestStorageContainer("testReinitializeAfterDrop"));
        suite.addTest(new TestStorageContainer("testDirectoryIsNotContainer"));
        suite.addTest(new TestStorageContainer("testReplacementClosesPreviousContainer"));
        suite.addTest(new TestStorageContainer("testExclusiveLock"));
        suite.addTest(new TestStorageContainer("testReadOnlyLock"));
        suite.addTest(new TestStorageContainer("testPositionedRead"));
        suite.addTest(new TestStorageContainer("testDropTargetValidation"));
        suite.addTest(new TestStorageContainer("testDropLeavesLinkTargetIntact"));
        return suite;
    }


}
