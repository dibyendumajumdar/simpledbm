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

import java.nio.ByteBuffer;
import java.util.Properties;

import org.simpledbm.common.api.locking.LockMode;
import org.simpledbm.junit.BaseTestCase;
import org.simpledbm.rss.api.loc.Location;
import org.simpledbm.rss.api.loc.LocationFactory;
import org.simpledbm.rss.api.locking.LockDuration;
import org.simpledbm.rss.api.locking.LockManager;
import org.simpledbm.rss.api.pm.PageId;
import org.simpledbm.rss.impl.im.btree.BTreeIndexManagerImpl.IndexItem;
import org.simpledbm.rss.impl.im.btree.TestBTreeManager.RowLocationFactory;
import org.simpledbm.rss.impl.im.btree.TestBTreeManager.StringKey;
import org.simpledbm.rss.impl.im.btree.TestBTreeManager.StringKeyFactory;
import org.simpledbm.rss.impl.latch.LatchFactoryImpl;
import org.simpledbm.rss.impl.locking.LockManagerFactoryImpl;

public class TestLocation extends BaseTestCase {
    private final TupleIdFactory factory = new TupleIdFactory();

    private static void assertSameLocation(Location original, Location decoded) {
        assertEquals(original, decoded);
        assertEquals(original.hashCode(), decoded.hashCode());
        assertEquals(0, original.compareTo(decoded));
        assertEquals(0, decoded.compareTo(original));
    }

    public void testBinaryLayout() {
        TupleId id = factory.newTupleId(new PageId(0x01020304, 0x05060708), 0x090a);
        assertEquals(10, id.getStoredLength());
        ByteBuffer bytes = ByteBuffer.allocate(12);
        bytes.put((byte) 0);
        id.store(bytes);
        assertEquals(11, bytes.position());
        bytes.put((byte) 11);
        assertArrayEquals(new byte[] {0,1,2,3,4,5,6,7,8,9,10,11}, bytes.array());
        bytes.position(1);
        Location decoded = factory.newLocation(bytes);
        assertEquals(11, bytes.position());
        assertEquals(11, bytes.get());
        bytes.putInt(1, 0);
        assertSameLocation(id, decoded);
        assertEquals(0x01020304, decoded.getContainerId());
        assertEquals(0x05060708, decoded.getX());
        assertEquals(0x090a, decoded.getY());
    }

    public void testSlotBounds() {
        PageId page = new PageId(7, 8);
        assertThrows(IllegalArgumentException.class, () -> factory.newTupleId(page, 65536));
        assertThrows(IllegalArgumentException.class, () -> new TupleId(page, 32768));
        assertThrows(IllegalArgumentException.class, () -> new TupleId(page, -2));
        assertThrows(NullPointerException.class, () -> new TupleId(null, 0));
        ByteBuffer invalid = ByteBuffer.allocate(10);
        page.store(invalid);
        invalid.putShort((short) -2).flip();
        assertThrows(IllegalArgumentException.class, () -> factory.newLocation(invalid));
    }

    public void testTupleOrderAndSentinel() {
        TupleId empty = (TupleId) factory.newLocation();
        assertTrue(empty.isNull());
        TupleId[] ids = {empty, new TupleId(new PageId(1, 0), 0),
                new TupleId(new PageId(1, 0), Short.MAX_VALUE),
                new TupleId(new PageId(1, Integer.MAX_VALUE), 0),
                new TupleId(new PageId(2, 0), 0)};
        for (int i = 0; i < ids.length; i++) {
            ByteBuffer bytes = ByteBuffer.allocate(ids[i].getStoredLength());
            ids[i].store(bytes);
            assertSameLocation(ids[i], factory.newLocation(bytes.flip()));
            for (int j = 0; j < ids.length; j++) {
                assertEquals(Integer.compare(i, j), Integer.signum(ids[i].compareTo(ids[j])));
                assertEquals(i == j, ids[i].equals(ids[j]));
            }
        }
    }

    public void testTextRoundTrip() {
        for (Location id : new Location[] {factory.newLocation(),
                new TupleId(new PageId(1, 2), 0),
                new TupleId(new PageId(Integer.MAX_VALUE, 99), Short.MAX_VALUE)}) {
            assertSameLocation(id, factory.newLocation(id.toString()));
        }
        String text = new TupleId(new PageId(1, 2), 3).toString();
        assertEquals("TupleId(ns=84, pageId=PageId(1,2), slot=3)", text);
        assertThrows(IllegalArgumentException.class, () -> factory.newLocation(text + "x"));
        assertThrows(IllegalArgumentException.class,
                () -> factory.newLocation(text.replace("ns=84", "ns=82")));
        assertThrows(IllegalArgumentException.class,
                () -> factory.newLocation(text.replace("slot=3", "slot=65536")));
    }

    public void testDecodedLockKey() {
        Properties p = new Properties();
        LockManager locks = new LockManagerFactoryImpl(platform, p)
                .create(new LatchFactoryImpl(platform, p), p);
        Object owner = new Object();
        Location original = new TupleId(new PageId(1, 2), 3);
        ByteBuffer bytes = ByteBuffer.allocate(original.getStoredLength());
        original.store(bytes);
        Location decoded = factory.newLocation(bytes.flip());
        locks.acquire(owner, original, LockMode.EXCLUSIVE, LockDuration.MANUAL_DURATION, 0);
        try {
            assertEquals(LockMode.EXCLUSIVE, locks.findLock(owner, decoded));
            assertEquals(LockMode.NONE, locks.findLock(owner, new TupleId(new PageId(2, 2), 3)));
        } finally {
            assertTrue(locks.release(owner, decoded, false));
        }
        assertEquals(LockMode.NONE, locks.findLock(owner, original));
    }

    public void testDuplicateKeyOrdering() {
        StringKey key = new StringKey("same");
        PageId page = new PageId(1, 7);
        IndexItem first = new IndexItem(key, new TupleId(page, 1), -1, true, false);
        IndexItem second = new IndexItem(key, new TupleId(page, 2), -1, true, false);
        ByteBuffer bytes = ByteBuffer.allocate(second.getStoredLength());
        second.store(bytes);
        IndexItem decoded = new IndexItem(true, false, 1, new StringKeyFactory(),
                factory, bytes.flip());
        assertFalse(bytes.hasRemaining());
        assertTrue(first.compareTo(decoded) < 0);
        assertSameLocation(second.getLocation(), decoded.getLocation());
    }

    public void testBTreeFixtureOrder() {
        LocationFactory rows = new RowLocationFactory();
        Location low = rows.newLocation(Integer.toString(Integer.MIN_VALUE));
        Location high = rows.newLocation(Integer.toString(Integer.MAX_VALUE));
        assertTrue(low.compareTo(high) < 0);
        assertTrue(high.compareTo(low) > 0);
        assertFalse(low.equals(null));
        assertFalse(low.equals(factory.newLocation()));
        assertSameLocation(low, rows.newLocation(low.toString()));
    }
}
