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
package org.simpledbm.rss.impl.wal;

import java.nio.file.Files;
import java.util.Arrays;
import java.util.Properties;

import org.simpledbm.junit.BaseTestCase;
import org.simpledbm.rss.api.st.StorageContainerFactory;
import org.simpledbm.rss.api.wal.LogFactory;
import org.simpledbm.rss.api.wal.LogManager;
import org.simpledbm.rss.api.wal.LogReader;
import org.simpledbm.rss.api.wal.LogRecord;
import org.simpledbm.rss.api.wal.Lsn;
import org.simpledbm.rss.impl.st.FileStorageContainerFactory;

import static org.junit.Assert.assertArrayEquals;

/** Observable WAL behaviour shared by the current and future implementations. */
public class TestWalContract extends BaseTestCase {
    private StorageContainerFactory storage;
    private LogFactory factory;
    private LogManager log;

    @Override
    protected void setUp() throws Exception {
        super.setUp();
        Properties properties = new Properties();
        properties.setProperty("storage.basePath", Files.createTempDirectory("wal-contract").toString());
        properties.setProperty("log.file.size", "2048");
        properties.setProperty("log.buffer.size", "2048");
        storage = new FileStorageContainerFactory(platform, properties);
        factory = new LogFactoryImpl(platform, storage, properties);
        factory.createLog();
        log = factory.getLog();
        log.start();
    }

    @Override
    protected void tearDown() throws Exception {
        try {
            log.shutdown();
        } finally {
            try {
                storage.drop();
            } finally {
                super.tearDown();
            }
        }
    }

    public void testReadBeforeExplicitFlush() {
        byte[] source = {1, 2, 3, 4};
        Lsn first = log.insert(source, 3);
        Arrays.fill(source, (byte) 9);
        Lsn second = log.insert(source, source.length);
        assertTrue(first.compareTo(second) < 0);
        assertEquals(second, log.getMaxLsn());
        assertRecord(log.read(first), first, new byte[] {1, 2, 3});
        assertRecord(log.read(second), second, source);
    }

    public void testFlushThroughRecord() {
        Lsn first = log.insert(new byte[] {1}, 1);
        Lsn second = log.insert(new byte[] {2}, 1);
        log.flush(first);
        // Group commit may have made more than the requested prefix durable.
        Lsn durable = log.getDurableLsn();
        assertTrue(durable.compareTo(first) >= 0);
        assertTrue(durable.compareTo(second) <= 0);
        log.flush(second);
        assertEquals(second, log.getDurableLsn());
        log.flush(first);
        assertEquals(second, log.getDurableLsn());
    }

    public void testScansAcrossRolloverAfterRestart() {
        byte[][] records = new byte[6][];
        Lsn[] positions = new Lsn[records.length];
        for (int i = 0; i < records.length; i++) {
            records[i] = new byte[600 + i];
            Arrays.fill(records[i], (byte) (i + 1));
            positions[i] = log.insert(records[i], records[i].length);
        }
        int last = records.length - 1;
        assertTrue(positions[0].getIndex() < positions[last].getIndex());
        log.flush(positions[last]);
        log.shutdown();
        log = factory.getLog();
        log.start();
        assertEquals(positions[last], log.getDurableLsn());
        assertRecord(log.read(positions[0]), positions[0], records[0]);
        LogReader forward = log.getForwardScanningReader(positions[1]);
        try {
            for (int i = 1; i <= last; i++) {
                assertRecord(forward.getNext(), positions[i], records[i]);
            }
            assertNull(forward.getNext());
        } finally {
            forward.close();
        }
        LogReader backward = log.getBackwardScanningReader(positions[last]);
        try {
            for (int i = last; i >= 0; i--) {
                assertRecord(backward.getNext(), positions[i], records[i]);
            }
            assertNull(backward.getNext());
        } finally {
            backward.close();
        }
    }

    private static void assertRecord(LogRecord record, Lsn position, byte[] data) {
        assertNotNull(record);
        assertEquals(position, record.getLsn());
        assertEquals(data.length, record.getDataLength());
        assertArrayEquals(data, record.getData());
    }
}
