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

import java.util.Arrays;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import org.simpledbm.junit.BaseTestCase;
import org.simpledbm.rss.api.st.StorageContainer;
import org.simpledbm.rss.api.wal.LogException;
import org.simpledbm.rss.api.wal.LogManager;
import org.simpledbm.rss.api.wal.Lsn;
import org.simpledbm.rss.impl.wal.CrashStorage.Mode;
import org.simpledbm.rss.impl.wal.CrashStorage.Operation;

import static org.junit.Assert.assertArrayEquals;

public class TestWalCrash extends BaseTestCase {
    private final Properties properties = new Properties();

    private CrashStorage formattedLog(Mode mode) {
        properties.setProperty("log.file.size", "2048");
        properties.setProperty("log.buffer.size", "2048");
        properties.setProperty("log.buffer.limit", "3");
        properties.setProperty("log.group.files", "4");
        // Start with a known durable database, independently of the
        // persistence of control files during creation.
        CrashStorage initial = new CrashStorage(Mode.SYNCHRONOUS);
        new LogFactoryImpl(platform, initial, properties).createLog();
        return initial.crashImage(mode);
    }

    private LogManager open(CrashStorage storage) {
        LogManager log = new LogFactoryImpl(platform, storage, properties).getLog();
        log.start();
        return log;
    }

    public void testCrashImageDropsUnforcedWrites() {
        CrashStorage storage = new CrashStorage(Mode.BUFFERED);
        StorageContainer file = storage.create("data");
        file.write(0, new byte[] {1}, 0, 1);
        file.flush();
        file.write(0, new byte[] {2}, 0, 1);
        CrashStorage image = storage.crashImage(Mode.BUFFERED);
        file.flush();
        file.close();
        StorageContainer recovered = image.open("data");
        byte[] bytes = new byte[1];
        assertEquals(1, recovered.read(0, bytes, 0, 1));
        assertEquals(1, bytes[0]);
        recovered.close();
    }

    public void testAcknowledgedRecordSurvivesCrash() {
        checkAcknowledgedRecord(Mode.SYNCHRONOUS);
        checkAcknowledgedRecord(Mode.BUFFERED);
    }

    private void checkAcknowledgedRecord(Mode mode) {
        CrashStorage storage = formattedLog(mode);
        LogManager log = open(storage);
        Lsn position;
        CrashStorage image;
        byte[] payload = {3, 1, 4};
        try {
            position = log.insert(payload, payload.length);
            log.flush(position);
            assertEquals(position, log.getDurableLsn());
            image = storage.crashImage(mode);
        } finally {
            log.shutdown();
        }
        LogManager recovered = open(image);
        try {
            assertEquals(mode.toString(), position, recovered.getDurableLsn());
            assertArrayEquals(payload, recovered.read(position).getData());
        } finally {
            recovered.shutdown();
        }
    }

    public void testBufferedCreationAndCheckpoint() {
        CrashStorage initial = new CrashStorage(Mode.BUFFERED);
        new LogFactoryImpl(platform, initial, properties).createLog();
        CrashStorage storage = initial.crashImage(Mode.BUFFERED);
        LogManager log = open(storage);
        Lsn begin;
        Lsn end;
        CrashStorage image;
        try {
            begin = log.insert(new byte[] {1}, 1);
            end = log.insert(new byte[] {2}, 1);
            log.flush(end);
            log.setCheckpointLsn(begin, begin);
            // The records are already durable. Both control copies still
            // need forcing and a failed control update must remain pending.
            failForce(storage, log, end, "ctl.1");
            int beforeRetry = storage.history().size();
            log.flush(end);
            // No crash point between writing the checksum and its body.
            // Both copies must be retried, including the failed second one.
            var history = storage.history();
            assertEquals(beforeRetry + 4, history.size());
            for (int i = 0; i < 2; i++) {
                var write = history.get(beforeRetry + 2 * i);
                var force = history.get(beforeRetry + 2 * i + 1);
                assertEquals("ctl." + i, write.name());
                assertEquals(Operation.WRITE, write.operation());
                assertEquals(0L, write.offset());
                assertEquals(write.name(), force.name());
                assertEquals(Operation.FORCE, force.operation());
            }
            image = storage.crashImage(Mode.BUFFERED);
        } finally {
            log.shutdown();
        }
        LogManager recovered = open(image);
        try {
            assertEquals(begin, recovered.getCheckpointLsn());
            assertEquals(end, recovered.getDurableLsn());
        } finally {
            recovered.shutdown();
        }
    }

    private static void failForce(CrashStorage storage, LogManager log, Lsn target, String file) {
        RuntimeException failure = new IllegalStateException("Injected force failure on " + file);
        long caller = Thread.currentThread().threadId();
        storage.before = event -> {
            if (event.thread() == caller && event.operation() == Operation.FORCE
                    && file.equals(event.name())) {
                throw failure;
            }
        };
        try {
            log.flush(target);
            fail("Flush succeeded without forcing " + file);
        } catch (RuntimeException e) {
            assertSame(failure, e);
        } finally {
            storage.before = event -> {};
        }
    }

    public void testFailedSwitchControlForceStopsFurtherFlushes() {
        CrashStorage storage = formattedLog(Mode.BUFFERED);
        LogManager log = open(storage);
        try {
            Lsn first = append(log, 1);
            Lsn second = append(log, 2);
            failForce(storage, log, second, "ctl.0");
            try {
                log.flush(second);
                fail("Retried a switch with an incomplete mapping");
            } catch (LogException expected) {
                assertEquals(first, log.getDurableLsn());
            }
        } finally {
            log.shutdown();
        }
    }

    public void testFailureInSecondGroupPreservesDurablePrefix() {
        properties.setProperty("log.groups.1.path", "one");
        properties.setProperty("log.groups.2.path", "two");
        CrashStorage storage = formattedLog(Mode.BUFFERED);
        LogManager log = open(storage);
        try {
            Lsn first = log.insert(new byte[] {1}, 1);
            log.flush(first);
            Lsn second = log.insert(new byte[] {2}, 1);
            failForce(storage, log, second, "two/b.0");
            assertEquals(first, log.getDurableLsn());
            assertArrayEquals(new byte[] {2}, log.read(second).getData());
            log.flush(second);
            assertEquals(second, log.getDurableLsn());
        } finally {
            log.shutdown();
        }
    }

    public void testRetryAfterSuccessorForceFailsInSameBuffer() {
        CrashStorage storage = formattedLog(Mode.BUFFERED);
        LogManager log = open(storage);
        CrashStorage image;
        Lsn first;
        Lsn second;
        byte[] bytes = new byte[980];
        try {
            // Two 1,008-byte records and a 28-byte marker fit in a
            // 2,048-byte buffer but not a file with a 17-byte header.
            first = log.insert(bytes, bytes.length);
            bytes[0] = 1;
            second = log.insert(bytes, bytes.length);
            assertEquals(2, second.getIndex());
            failForce(storage, log, second, "./a.1");
            assertEquals(first, log.getDurableLsn());
            log.flush(second);
            image = storage.crashImage(Mode.BUFFERED);
        } finally {
            log.shutdown();
        }
        LogManager recovered = open(image);
        try {
            assertEquals(second, recovered.getDurableLsn());
            assertArrayEquals(new byte[980], recovered.read(first).getData());
            assertArrayEquals(bytes, recovered.read(second).getData());
        } finally {
            recovered.shutdown();
        }
    }

    private static byte[] record(int index) {
        // Exactly one such record fits in each file and each buffer.
        byte[] bytes = new byte[1300];
        Arrays.fill(bytes, (byte) index);
        return bytes;
    }

    private static Lsn append(LogManager log, int index) {
        byte[] bytes = record(index);
        Lsn position = log.insert(bytes, bytes.length);
        assertEquals(new Lsn(index, 17), position);
        assertArrayEquals(bytes, log.read(position).getData());
        return position;
    }

    public void testFailedSwitchForceDoesNotAcknowledgeSuccessor() {
        CrashStorage storage = formattedLog(Mode.SYNCHRONOUS);
        LogManager log = open(storage);
        try {
            append(log, 1);
            Lsn second = append(log, 2);
            failForce(storage, log, second, "./a.0");
            assertTrue(log.getDurableLsn().compareTo(second) < 0);
            log.flush(second);
            assertEquals(second, log.getDurableLsn());
            assertArrayEquals(record(2), log.read(second).getData());
        } finally {
            log.shutdown();
        }
    }

    public void testAppendDuringPhysicalSwitch() throws Exception {
        CrashStorage storage = formattedLog(Mode.SYNCHRONOUS);
        LogManager log = open(storage);
        CountDownLatch switching = new CountDownLatch(1);
        CountDownLatch resume = new CountDownLatch(1);
        CrashStorage duringSwitch;
        CrashStorage afterFlush;
        try (var workers = Executors.newFixedThreadPool(2)) {
            log.flush(append(log, 1));
            Lsn second = append(log, 2);
            // Pause resetLogFiles at the first successor header. Archive
            // I/O can proceed independently, so track only the inserter.
            storage.before = event -> {
                if (event.operation() == Operation.WRITE && event.offset() == 0
                        && event.length() == 17 && switching.getCount() != 0) {
                    switching.countDown();
                    try {
                        assertTrue("Switch never released", resume.await(15, TimeUnit.SECONDS));
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new AssertionError(e);
                    }
                }
            };
            var flush = workers.submit(() -> log.flush(second));
            Lsn last;
            try {
                assertTrue("Switch never started", switching.await(5, TimeUnit.SECONDS));
                var inserts = workers.submit(() -> {
                    long thread = Thread.currentThread().threadId();
                    append(log, 3);
                    Lsn fourth = append(log, 4);
                    for (var event : storage.history()) {
                        assertFalse(event.toString(), event.thread() == thread);
                    }
                    return fourth;
                });
                last = inserts.get(5, TimeUnit.SECONDS);
                assertEquals(last, log.getMaxLsn());
                assertEquals(new Lsn(1, 17), log.getDurableLsn());
                assertFalse(flush.isDone());
                duringSwitch = storage.crashImage(Mode.SYNCHRONOUS);
            } finally {
                resume.countDown();
            }
            flush.get(5, TimeUnit.SECONDS);
            log.flush(last);
            assertEquals(last, log.getDurableLsn());
            afterFlush = storage.crashImage(Mode.SYNCHRONOUS);
        } finally {
            log.shutdown();
        }
        LogManager restarted = open(afterFlush);
        try {
            assertEquals(new Lsn(4, 17), restarted.getDurableLsn());
            for (int i = 1; i <= 4; i++) {
                assertArrayEquals(record(i), restarted.read(new Lsn(i, 17)).getData());
            }
        } finally {
            restarted.shutdown();
        }
        // WAL-001 reproducer. The first record was acknowledged before
        // the switch. No part of the successor was acknowledged.
        if (Boolean.getBoolean("wal.test.crashProbes")) {
            LogManager recovered = open(duringSwitch);
            try {
                assertArrayEquals(record(1), recovered.read(new Lsn(1, 17)).getData());
            } finally {
                recovered.shutdown();
            }
        }
    }
}
