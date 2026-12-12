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
package org.simpledbm.rss.impl.sp;

import java.nio.ByteBuffer;
import java.util.Properties;

import org.simpledbm.common.api.registry.ObjectRegistry;
import org.simpledbm.common.api.registry.Storable;
import org.simpledbm.common.api.registry.StorableFactory;
import org.simpledbm.common.impl.registry.ObjectRegistryImpl;
import org.simpledbm.common.util.ByteString;
import org.simpledbm.junit.BaseTestCase;
import org.simpledbm.rss.api.latch.LatchFactory;
import org.simpledbm.rss.api.pm.PageException;
import org.simpledbm.rss.api.pm.PageId;
import org.simpledbm.rss.api.pm.PageManager;
import org.simpledbm.rss.api.sp.SlottedPageManager;
import org.simpledbm.rss.api.st.StorageManager;
import org.simpledbm.rss.impl.latch.LatchFactoryImpl;
import org.simpledbm.rss.impl.pm.PageManagerImpl;
import org.simpledbm.rss.impl.st.StorageManagerImpl;

public class TestSlottedPage extends BaseTestCase {

    public TestSlottedPage(String arg0) {
        super(arg0);
    }

    public static class StringItem implements Storable {

        private final ByteString string;

        public StringItem(ByteBuffer buf) {
            string = new ByteString(buf);
        }

        public StringItem(String s) {
            string = new ByteString(s);
        }

        @Override
        public String toString() {
            return string.toString();
        }

        public int getStoredLength() {
            return string.getStoredLength();
        }

        public void store(ByteBuffer bb) {
            string.store(bb);
        }
    }

    static class StringItemFactory implements StorableFactory {
        public Storable getStorable(ByteBuffer buf) {
            return new StringItem(buf);
        }
    }

    static StringItemFactory stringItemFactory = new StringItemFactory();

    void printItems(SlottedPageImpl page) {
        page.dump();
        for (int i = 0; i < page.getNumberOfSlots(); i++) {
            if (!page.isSlotDeleted(i)) {
                //                System.err.println("Item=[" + i + "]={"
                //                        + page.get(i, new StringItem()) + "}");
                System.err.println("Item=[" + i + "]={"
                        + page.get(i, stringItemFactory) + "}");
            } else {
                System.err.println("Item=[" + i + "]=*deleted*");
            }
        }
    }

    private SlottedPageImpl page;
    private PageManager pageFactory;
    private StorageManager storageManager;

    @Override
    protected void setUp() throws Exception {
        super.setUp();
        Properties properties = new Properties();
        final ObjectRegistry objectFactory = new ObjectRegistryImpl(platform,
                properties);
        storageManager = new StorageManagerImpl(platform,
                properties);
        final LatchFactory latchFactory = new LatchFactoryImpl(platform,
                properties);
        // Leave 200 bytes for the directory and records without changing global state.
        pageFactory = new PageManagerImpl(platform, 236,
                objectFactory, storageManager, latchFactory, properties);
        final SlottedPageManager spmgr = new SlottedPageManagerImpl(platform,
                objectFactory, pageFactory, properties);
        page = (SlottedPageImpl) pageFactory.getInstance(spmgr
                .getPageType(), new PageId());
        page.latchExclusive();
    }

    @Override
    protected void tearDown() throws Exception {
        try {
            page.unlatchExclusive();
            storageManager.shutdown();
        } finally {
            super.tearDown();
        }
    }

    public void testInsertItems() throws Exception {
        StringItem item = new StringItem(
                "Dibyendu Majumdar, This is pretty cool");
        assertEquals(page.getFreeSpace(), page.getSpace());
        page.insert(item);
        assertEquals(page.getFreeSpace(), page.getSpace()
                - (item.getStoredLength() + SlottedPageImpl.Slot.SIZE));
        assertEquals(page.getNumberOfSlots(), 1);
        assertEquals(page.getDeletedSlots(), 0);
        printItems(page);
        //        StringItem item2 = new StringItem();
        //        item2.setString("Dibyendu Majumdar, This is pretty foolish");
        StringItem item2 = new StringItem(
                "Dibyendu Majumdar, This is pretty foolish");
        page.insertAt(1, item2, false);
        assertEquals(
                page.getFreeSpace(),
                page.getSpace()
                        - (item.getStoredLength() + item2.getStoredLength() + SlottedPageImpl.Slot.SIZE * 2));
        assertEquals(page.getNumberOfSlots(), 2);
        assertEquals(page.getDeletedSlots(), 0);
        printItems(page);
        page.delete(0);
        assertEquals(page.getFreeSpace(), page.getSpace()
                - (item2.getStoredLength() + SlottedPageImpl.Slot.SIZE * 2));
        assertEquals(page.getNumberOfSlots(), 2);
        assertEquals(page.getDeletedSlots(), 1);
        printItems(page);
        StringItem item3 = new StringItem(
                "Dibyendu Majumdar, SimpleDBM will succeed");
        page.insertAt(2, item3, false);
        assertEquals(
                page.getFreeSpace(),
                page.getSpace()
                        - (item2.getStoredLength() + item3.getStoredLength() + SlottedPageImpl.Slot.SIZE * 3));
        assertEquals(page.getNumberOfSlots(), 3);
        assertEquals(page.getDeletedSlots(), 1);
        printItems(page);
        StringItem item4 = new StringItem(
                "This is a long item, and should force the page to be compacted - by removing holes");
        page.insertAt(3, item4, false);
        assertEquals(
                page.getFreeSpace(),
                page.getSpace()
                        - (item2.getStoredLength() + item3.getStoredLength()
                                + item4.getStoredLength() + SlottedPageImpl.Slot.SIZE * 4));
        assertEquals(page.getNumberOfSlots(), 4);
        assertEquals(page.getDeletedSlots(), 1);
        printItems(page);
        page.purge(0);
        assertEquals(
                page.getFreeSpace(),
                page.getSpace()
                        - (item2.getStoredLength() + item3.getStoredLength()
                                + item4.getStoredLength() + SlottedPageImpl.Slot.SIZE * 3));
        assertEquals(page.getNumberOfSlots(), 3);
        assertEquals(page.getDeletedSlots(), 0);
        printItems(page);
        page.setFlags(2, (short) 6);
        page.insertAt(2, item4, true);
        assertEquals(
                page.getFreeSpace(),
                page.getSpace()
                        - (item2.getStoredLength() + item3.getStoredLength()
                                + item4.getStoredLength() + SlottedPageImpl.Slot.SIZE * 3));
        assertEquals(page.getNumberOfSlots(), 3);
        assertEquals(page.getDeletedSlots(), 0);
        assertEquals(page.getFlags(2), 6);
        printItems(page);
        System.out.println(page.toString());
    }

    public void testReuseFirstDeletedSlot() {
        page.insert(new StringItem("first"));
        page.insert(new StringItem("middle"));
        page.insert(new StringItem("last"));
        page.delete(2);
        page.delete(0);
        page.delete(0);
        int free = page.getFreeSpace();
        StringItem replacement = new StringItem("new");
        page.insert(replacement);
        assertEquals(free - replacement.getStoredLength(), page.getFreeSpace());
        assertEquals(3, page.getNumberOfSlots());
        assertEquals(1, page.getDeletedSlots());
        assertEquals("new", page.get(0, stringItemFactory).toString());
        assertEquals("middle", page.get(1, stringItemFactory).toString());
        assertTrue(page.isSlotDeleted(2));
    }

    private StringItem sized(int length) {
        return new StringItem("x".repeat(length - new StringItem("").getStoredLength()));
    }

    public void testExactFitAndReload() {
        page.insert(sized(70));
        page.insertAt(0, new StringItem("keep"), false);
        page.setFlags(0, (short) 7);
        page.setSpaceMapPageNumber(42);
        page.delete(1);
        int free = page.getFreeSpace();
        assertThrowsPageError(2, () -> page.insertAt(1, sized(free + 1), true));
        page.insertAt(1, sized(free), false);
        assertEquals(0, page.getFreeSpace());
        page.insertAt(0, new StringItem("same"), true);
        SlottedPageImpl copy = reload(image());
        assertEquals(0, copy.getFreeSpace());
        assertEquals(2 * page.getSlotOverhead(), copy.getHighWaterMark());
        assertEquals(42, copy.getSpaceMapPageNumber());
        assertEquals(7, copy.getFlags(0));
        assertEquals("same", copy.get(0, stringItemFactory).toString());
        assertEquals(sized(free).toString(), copy.get(1, stringItemFactory).toString());
    }

    private void assertThrowsPageError(int code, Runnable action) {
        try {
            action.run();
            fail("Expected page error " + code);
        } catch (PageException e) {
            assertEquals(code, e.getErrorCode());
        }
    }

    public void testInvalidLengths() {
        for (int length : new int[] {0, -1, Integer.MAX_VALUE}) {
            Storable invalid = new StringItem("") {
                public int getStoredLength() { return length; }
                public void store(ByteBuffer bb) { fail("Invalid length accepted"); }
            };
            assertThrowsPageError(1, () -> page.insert(invalid));
            assertThrowsPageError(2, () -> page.insertAt(0, invalid, false));
            assertEquals(0, page.getNumberOfSlots());
            assertEquals(page.getSpace(), page.getFreeSpace());
        }
    }

    public void testFailedReplacement() {
        StringItem original = sized(page.getSpace() - page.getSlotOverhead());
        page.insert(original);
        page.setFlags(0, (short) 5);
        Storable broken = new StringItem("bad") {
            public void store(ByteBuffer bb) {
                bb.put((byte) 1);
                throw new IllegalStateException("Injected failure");
            }
        };
        try {
            page.insertAt(0, broken, true);
            fail("Expected serializer failure");
        } catch (IllegalStateException expected) {
            assertEquals("Injected failure", expected.getMessage());
        }
        assertEquals(0, page.getFreeSpace());
        assertEquals(5, page.getFlags(0));
        assertEquals(original.toString(), page.get(0, stringItemFactory).toString());
    }

    public void testFailedInsertAndSlotBounds() {
        page.insert(new StringItem("keep"));
        int free = page.getFreeSpace();
        StringItem broken = new StringItem("bad") {
            public void store(ByteBuffer bb) {
                bb.clear();
                bb.put(getStoredLength(), (byte) 1);
            }
        };
        try {
            page.insertAt(0, broken, false);
            fail("Write beyond the slot should have failed");
        } catch (IndexOutOfBoundsException expected) {
            assertEquals(free, page.getFreeSpace());
            assertEquals(1, page.getNumberOfSlots());
        }
        page.get(0, bb -> {
            assertTrue(bb.isReadOnly());
            assertEquals(0, bb.position());
            assertEquals(page.getDataLength(0), bb.capacity());
            return new StringItem(bb);
        });
        assertEquals("keep", page.get(0, stringItemFactory).toString());
    }

    public void testPurgeAndReuseAfterReload() {
        page.insert(new StringItem("a"));
        page.insert(new StringItem("b"));
        page.insert(new StringItem("c"));
        page.delete(1);
        page.purge(0);
        SlottedPageImpl copy = reload(image());
        copy.latchExclusive();
        try {
            copy.insert(new StringItem("d"));
            assertEquals(0, copy.getDeletedSlots());
            assertEquals("d", copy.get(0, stringItemFactory).toString());
            assertEquals("c", copy.get(1, stringItemFactory).toString());
            assertEquals(copy.getSpace(), copy.getFreeSpace()
                    + copy.getSlotLength(0) + copy.getSlotLength(1));
        } finally {
            copy.unlatchExclusive();
        }
    }

    private ByteBuffer image() {
        ByteBuffer bytes = ByteBuffer.allocate(pageFactory.getUsablePageSize());
        page.store(bytes);
        return bytes.flip();
    }

    private SlottedPageImpl reload(ByteBuffer bytes) {
        return new SlottedPageImpl(platform.getPlatformObjects(SlottedPageManager.LOGGER_NAME),
                pageFactory, page.getPageId(), bytes);
    }

    public void testInvalidDirectory() {
        page.insert(new StringItem("one"));
        page.insert(new StringItem("two"));
        // Offsets exclude the page manager's eight-byte checksum.
        assertThrowsPageError(5, () -> reload(image().putShort(14, (short) 1)));
        assertThrowsPageError(5, () -> reload(image().putInt(20, 0)));
        assertThrowsPageError(5, () -> reload(image().putShort(28, (short) 1)));
        ByteBuffer overlapping = image();
        overlapping.putShort(34, overlapping.getShort(28));
        assertThrowsPageError(5, () -> reload(overlapping));
        assertThrowsPageError(5, () -> reload(image().putShort(12, Short.MAX_VALUE)));
    }
}
