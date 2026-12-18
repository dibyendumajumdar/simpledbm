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

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.FutureTask;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;

import org.simpledbm.common.api.thread.Scheduler;
import org.simpledbm.common.impl.platform.PlatformImpl;
import org.simpledbm.common.impl.registry.ObjectRegistryImpl;
import org.simpledbm.common.impl.thread.SimpleScheduler;
import org.simpledbm.junit.BaseTestCase;
import org.simpledbm.rss.api.pm.PageId;
import org.simpledbm.rss.api.st.StorageContainer;
import org.simpledbm.rss.api.wal.LogException;
import org.simpledbm.rss.api.wal.LogManager;
import org.simpledbm.rss.api.wal.LogReader;
import org.simpledbm.rss.api.wal.Lsn;
import org.simpledbm.rss.impl.bm.BufferManagerImpl;
import org.simpledbm.rss.impl.latch.LatchFactoryImpl;
import org.simpledbm.rss.impl.pm.PageManagerImpl;
import org.simpledbm.rss.impl.st.StorageManagerImpl;
import org.simpledbm.rss.impl.wal.CrashStorage.Mode;
import org.simpledbm.rss.impl.wal.CrashStorage.Operation;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertThrows;

public class TestWalCrash extends BaseTestCase {
    /** Run a real cleaner pass at a deterministic point in a recovery test. */
    public static void runArchiveCleaner(LogManager log) {
        new LogManagerImpl.ArchiveCleaner((LogManagerImpl) log).run();
    }

    private final Properties properties = new Properties();

    public void testDefaultFlushSchedule() {
        checkSchedule(6);
    }

    public void testExplicitFlushSchedule() {
        properties.setProperty("log.flush.interval", "37");
        checkSchedule(37);
    }

    private void checkSchedule(int seconds) {
        record Schedule(Runnable task, long initial, long delay, TimeUnit unit) {}
        var schedules = new ArrayList<Schedule>();
        var recorder = new SimpleScheduler(properties) {
            @Override
            public ScheduledFuture<?> scheduleWithFixedDelay(Priority priority,
                    Runnable command, long initial, long delay, TimeUnit unit) {
                schedules.add(new Schedule(command, initial, delay, unit));
                // Keep the tasks dormant until the test runs the writer.
                return super.scheduleWithFixedDelay(priority, command, 1, 1, TimeUnit.DAYS);
            }
        };
        var owner = new PlatformImpl(properties) {
            @Override
            public Scheduler getScheduler() {
                return recorder;
            }
        };
        try {
            var factory = new LogFactoryImpl(owner, new CrashStorage(Mode.BUFFERED), properties);
            factory.createLog();
            LogManager log = factory.getLog();
            log.start();
            try {
                assertEquals(2, schedules.size());
                assertTrue(schedules.get(0).task() instanceof LogManagerImpl.LogWriter);
                assertTrue(schedules.get(1).task() instanceof LogManagerImpl.ArchiveCleaner);
                for (Schedule schedule : schedules) {
                    assertEquals(TimeUnit.SECONDS, schedule.unit());
                    assertEquals(seconds, schedule.initial());
                    assertEquals(seconds, schedule.delay());
                }
                Lsn target = log.insert(new byte[] {1}, 1);
                schedules.get(0).task().run();
                assertEquals(target, log.getDurableLsn());
            } finally {
                log.shutdown();
            }
        } finally {
            recorder.shutdown();
            owner.shutdown();
        }
    }

    public void testDefaultBufferThreshold() {
        checkBufferThreshold(20);
    }

    public void testBufferThresholdOnReopen() {
        properties.setProperty("log.group.files", "3");
        properties.setProperty("log.groups.1.path", "first");
        properties.setProperty("log.groups.2.path", "mirror");
        checkBufferThreshold(30);
    }

    public void testExplicitBufferThreshold() {
        properties.setProperty("log.group.files", "3");
        properties.setProperty("log.buffer.limit", "2");
        checkBufferThreshold(2);
    }

    public void testZeroBufferThreshold() {
        properties.setProperty("log.buffer.limit", "0");
        checkBufferThreshold(0);
    }

    private LogManagerImpl smallBuffers(CrashStorage storage, int threshold) {
        properties.setProperty("log.buffer.size", "64");
        properties.setProperty("log.buffer.limit", Integer.toString(threshold));
        properties.setProperty("log.flush.interval", "3600");
        return (LogManagerImpl) open(storage);
    }

    public void testConcurrentPressureRechecksCapacity() throws Exception {
        checkConcurrentPressure(1);
    }

    public void testConcurrentZeroThreshold() throws Exception {
        checkConcurrentPressure(0);
    }

    private void checkConcurrentPressure(int threshold) throws Exception {
        CrashStorage storage = formattedLog(Mode.BUFFERED);
        LogManagerImpl log = smallBuffers(storage, threshold);
        var forcing = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        byte[] data = new byte[36]; // One exact-fit record per buffer.
        try {
            log.insert(data, data.length);
            if (threshold > 0) {
                log.insert(data, data.length);
            }
            storage.before = event -> {
                if (event.operation() == Operation.FORCE) {
                    forcing.countDown();
                    awaitRelease(release);
                }
            };
            var writer = new FutureTask<Void>(log::flush, null);
            Thread.ofPlatform().start(writer);
            assertTrue(forcing.await(5, TimeUnit.SECONDS));
            var workers = new ArrayList<FutureTask<Lsn>>();
            for (int i = 0; i < 16; i++) {
                var worker = new FutureTask<>(() -> log.insert(data, data.length));
                workers.add(worker);
                awaitParked(Thread.ofPlatform().start(worker));
            }
            assertEquals(threshold + 1, log.getLogBufferCount());
            release.countDown();
            writer.get(5, TimeUnit.SECONDS);
            var positions = new java.util.TreeSet<Lsn>();
            for (var worker : workers) {
                assertTrue(positions.add(worker.get(5, TimeUnit.SECONDS)));
                assertTrue("Overcommitted exact-fit buffers", log.getLogBufferCount() <= 2);
            }
            assertEquals(positions.last(), log.getMaxLsn());
            if (threshold == 0) {
                assertEquals(positions.lower(positions.last()), log.getDurableLsn());
            }
            log.flush();
            assertEquals(1, log.getLogBufferCount());
            var recovered = open(storage.crashImage(Mode.BUFFERED));
            try {
                for (Lsn lsn : positions) {
                    assertArrayEquals(data, recovered.read(lsn).getData());
                }
            } finally {
                recovered.shutdown();
            }
        } finally {
            release.countDown();
            log.shutdown();
        }
    }

    public void testReleasedBufferAllowsAppendDuringPressureFlush() throws Exception {
        CrashStorage storage = formattedLog(Mode.BUFFERED);
        LogManagerImpl log = smallBuffers(storage, 1);
        var paused = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        byte[] data = new byte[36];
        try {
            Lsn first = log.insert(data, data.length);
            Lsn second = log.insert(data, data.length);
            storage.before = event -> {
                if (event.operation() == Operation.FORCE && first.equals(log.getDurableLsn())) {
                    // The first buffer has retired. The second is still in flight.
                    paused.countDown();
                    awaitRelease(release);
                }
            };
            var leader = new FutureTask<>(() -> log.insert(data, data.length));
            Thread.ofPlatform().start(leader);
            assertTrue(paused.await(5, TimeUnit.SECONDS));
            assertEquals(1, log.getLogBufferCount());
            var other = new FutureTask<>(() -> log.insert(data, data.length));
            Thread.ofPlatform().start(other);
            Lsn third = other.get(5, TimeUnit.SECONDS);
            assertEquals(new Lsn(1, second.getOffset() + 64), third);
            assertEquals(2, log.getLogBufferCount());
            release.countDown();
            assertEquals(new Lsn(1, third.getOffset() + 64), leader.get(5, TimeUnit.SECONDS));
            assertEquals(third, log.getDurableLsn());
            assertEquals(2, log.getLogBufferCount());
        } finally {
            release.countDown();
            log.shutdown();
        }
    }

    public void testPressureWaiterRetriesFailedForce() throws Exception {
        checkPressureWaiters(false);
    }

    public void testShutdownWakesPressureWaiter() throws Exception {
        checkPressureWaiters(true);
    }

    private void checkPressureWaiters(boolean stop) throws Exception {
        CrashStorage storage = formattedLog(Mode.BUFFERED);
        LogManagerImpl log = smallBuffers(storage, 1);
        var forcing = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var failure = new IllegalStateException("Pressure force failed");
        byte[] data = new byte[36];
        try {
            log.insert(data, data.length);
            Lsn tail = log.insert(data, data.length);
            storage.before = event -> {
                if (event.operation() == Operation.FORCE && forcing.getCount() != 0) {
                    forcing.countDown();
                    awaitRelease(release);
                    if (!stop) {
                        throw failure;
                    }
                }
            };
            var leader = new FutureTask<>(() -> log.insert(data, data.length));
            Thread.ofPlatform().start(leader);
            assertTrue(forcing.await(5, TimeUnit.SECONDS));
            var interrupted = new FutureTask<>(() -> {
                LogException error = assertThrows(LogException.class,
                        () -> log.insert(data, data.length));
                assertTrue(error.getCause() instanceof InterruptedException);
                return Thread.currentThread().isInterrupted();
            });
            Thread thread = Thread.ofPlatform().start(interrupted);
            awaitParked(thread);
            thread.interrupt();
            assertTrue(interrupted.get(5, TimeUnit.SECONDS));
            var waiter = new FutureTask<>(() -> log.insert(data, data.length));
            awaitParked(Thread.ofPlatform().start(waiter));
            assertEquals(tail, log.getMaxLsn());
            if (stop) {
                var shutdown = new FutureTask<Void>(log::shutdown, null);
                Thread.ofPlatform().start(shutdown);
                // The waiting producer must fail even with the force still paused.
                assertTrue(assertThrows(ExecutionException.class,
                        () -> waiter.get(5, TimeUnit.SECONDS)).getCause() instanceof LogException);
                release.countDown();
                assertTrue(assertThrows(ExecutionException.class,
                        () -> leader.get(5, TimeUnit.SECONDS)).getCause() instanceof LogException);
                shutdown.get(5, TimeUnit.SECONDS);
                assertEquals(tail, log.getMaxLsn());
            } else {
                release.countDown();
                assertSame(failure, assertThrows(ExecutionException.class,
                        () -> leader.get(5, TimeUnit.SECONDS)).getCause());
                assertEquals(new Lsn(1, tail.getOffset() + 64), waiter.get(5, TimeUnit.SECONDS));
            }
            assertEquals(tail, log.getDurableLsn());
        } finally {
            release.countDown();
            log.shutdown();
        }
    }

    public void testPressureAllowsSeparateMarkerAndRecordBuffers() {
        CrashStorage storage = formattedLog(Mode.BUFFERED);
        properties.setProperty("log.buffer.size", "1328");
        properties.setProperty("log.buffer.limit", "1");
        LogManagerImpl log = (LogManagerImpl) open(storage);
        try {
            Lsn first = append(log, 1);
            Lsn second = append(log, 2);
            assertEquals(3, log.getLogBufferCount());
            assertTrue(log.getDurableLsn().isNull());
            assertThrows(LogException.class, () -> log.insert(new byte[1301], 1301));
            assertTrue(log.getDurableLsn().isNull());
            assertEquals(second, log.getMaxLsn());
            Lsn third = append(log, 3);
            assertEquals(second, log.getDurableLsn());
            assertEquals(3, log.getLogBufferCount());
            log.flush();
            checkScan(log.getForwardScanningReader(null), first, second, third);
        } finally {
            log.shutdown();
        }
    }

    public void testInvalidFlushSettingsRejectedBeforeCreation() {
        var storage = new CrashStorage(Mode.BUFFERED);
        var factory = new LogFactoryImpl(platform, storage, properties);
        properties.setProperty("log.flush.interval", "0");
        assertThrows(IllegalArgumentException.class, factory::createLog);
        properties.remove("log.flush.interval");
        properties.setProperty("log.buffer.limit", "-1");
        assertThrows(IllegalArgumentException.class, factory::createLog);
        assertFalse(storage.exists("ctl.0"));
    }

    private void checkBufferThreshold(int threshold) {
        properties.setProperty("log.file.size", "4096");
        properties.setProperty("log.buffer.size", "64");
        properties.setProperty("log.flush.interval", "3600");
        CrashStorage storage = new CrashStorage(Mode.BUFFERED);
        new LogFactoryImpl(platform, storage, properties).createLog();
        properties.remove("log.group.files");
        LogManager log = open(storage);
        try {
            // One framed record per buffer, with no file switch or periodic flush.
            byte[] payload = new byte[36];
            for (int i = 0; i < threshold; i++) {
                log.insert(payload, payload.length);
            }
            Lsn last = log.insert(payload, payload.length);
            assertTrue(log.getDurableLsn().isNull());
            log.insert(payload, payload.length);
            assertEquals(last, log.getDurableLsn());
        } finally {
            log.shutdown();
        }
    }

    private CrashStorage formattedLog(Mode mode) {
        properties.setProperty("log.file.size", "2048");
        properties.setProperty("log.buffer.size", "2048");
        properties.setProperty("log.buffer.limit", "3");
        properties.putIfAbsent("log.group.files", "4");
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

    public void testFutureTargetCannotAcknowledgeNextInsert() {
        CrashStorage storage = formattedLog(Mode.BUFFERED);
        LogManager log = open(storage);
        Lsn first;
        Lsn next = new Lsn(1, 46);
        CrashStorage image;
        try {
            log.flush();
            log.flush(new Lsn());
            assertTrue(log.getDurableLsn().isNull());
            first = log.insert(new byte[] {1}, 1);
            assertThrows(LogException.class, () -> log.flush(next));
            assertEquals(next, log.insert(new byte[] {2}, 1));
            log.flush(next);
            log.flush(first);
            assertEquals(next, log.getDurableLsn());
            image = storage.crashImage(Mode.BUFFERED);
        } finally {
            log.shutdown();
        }
        LogManager recovered = open(image);
        try {
            recovered.flush(first);
            assertEquals(next, recovered.getDurableLsn());
            assertArrayEquals(new byte[] {1}, recovered.read(first).getData());
            assertArrayEquals(new byte[] {2}, recovered.read(next).getData());
        } finally {
            recovered.shutdown();
        }
    }

    public void testRejectNonRecordTargets() {
        LogManager log = open(formattedLog(Mode.BUFFERED));
        try {
            assertThrows(LogException.class, () -> log.flush(new Lsn(1, 17)));
            Lsn first = append(log, 1);
            append(log, 2);
            assertThrows(LogException.class, () -> log.flush(new Lsn(1, 18)));
            // The outgoing file ends with a marker after the 1328-byte record.
            assertThrows(LogException.class, () -> log.flush(new Lsn(1, 1345)));
            assertThrows(LogException.class, () -> log.flush(new Lsn(1, 0)));
            log.flush(first);
            assertEquals(first, log.getDurableLsn());
        } finally {
            log.shutdown();
        }
    }

    public void testFullFlushDoesNotChaseNewBuffers() {
        CrashStorage storage = formattedLog(Mode.BUFFERED);
        properties.setProperty("log.buffer.size", "64");
        LogManager log = open(storage);
        try {
            byte[] data = new byte[36];
            log.insert(data, data.length);
            Lsn target = log.insert(data, data.length);
            storage.before = event -> {
                if (event.operation() == Operation.FORCE) {
                    storage.before = ignored -> {};
                    log.insert(data, data.length);
                }
            };
            log.flush();
            assertTrue(log.getMaxLsn().compareTo(target) > 0);
            assertEquals(target, log.getDurableLsn());
        } finally {
            log.shutdown();
        }
    }

    public void testOverlappingFlushes() throws Exception {
        checkOverlappingFlushes(false);
    }

    public void testWaitingFlushRetriesFailedForce() throws Exception {
        checkOverlappingFlushes(true);
    }

    private void checkOverlappingFlushes(boolean failFirst) throws Exception {
        CrashStorage storage = formattedLog(Mode.BUFFERED);
        LogManager log = open(storage);
        var forcing = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var waiting = new CountDownLatch(1);
        var failure = new IllegalStateException("First force failed");
        var cuts = new ArrayList<CrashStorage>();
        try (var workers = Executors.newFixedThreadPool(2)) {
            Lsn first = log.insert(new byte[] {1}, 1);
            Lsn second = log.insert(new byte[] {2}, 1);
            storage.before = event -> {
                if (event.operation() == Operation.FORCE) {
                    cuts.add(storage.crashImage(Mode.BUFFERED));
                    if (cuts.size() == 1) {
                        forcing.countDown();
                        awaitRelease(release);
                        if (failFirst) {
                            throw failure;
                        }
                    }
                }
            };
            var writer = workers.submit(() -> log.flush(first));
            try {
                assertTrue(forcing.await(10, TimeUnit.SECONDS));
                var waiter = workers.submit(() -> {
                    waiting.countDown();
                    log.flush(second);
                });
                assertTrue(waiting.await(10, TimeUnit.SECONDS));
                log.insert(new byte[] {3}, 1);
                assertTrue(log.getDurableLsn().isNull());
                release.countDown();
                if (failFirst) {
                    assertSame(failure, assertThrows(ExecutionException.class,
                            () -> writer.get(10, TimeUnit.SECONDS)).getCause());
                } else {
                    writer.get(10, TimeUnit.SECONDS);
                }
                waiter.get(10, TimeUnit.SECONDS);
            } finally {
                release.countDown();
            }
            assertEquals(second, log.getDurableLsn());
            assertEquals(2, cuts.size());
            // Immediately before the second force, only a successful first
            // force can have left a recoverable record.
            LogManager before = open(cuts.get(1));
            try {
                assertEquals(failFirst ? new Lsn() : first, before.getMaxLsn());
            } finally {
                before.shutdown();
            }
            LogManager after = open(storage.crashImage(Mode.BUFFERED));
            try {
                assertEquals(second, after.getMaxLsn());
                assertArrayEquals(new byte[] {1}, after.read(first).getData());
                assertArrayEquals(new byte[] {2}, after.read(second).getData());
            } finally {
                after.shutdown();
            }
        } finally {
            storage.before = ignored -> {};
            log.shutdown();
        }
    }

    public void testAlreadyDurableTargetPublishesCheckpoint() {
        CrashStorage storage = formattedLog(Mode.BUFFERED);
        LogManager log = open(storage);
        try {
            Lsn begin = log.insert(new byte[] {1}, 1);
            Lsn end = log.insert(new byte[] {2}, 1);
            log.flush(end);
            log.setCheckpointLsn(begin, begin);
            log.flush(end);
            checkCheckpoint(storage.crashImage(Mode.BUFFERED), begin, end, begin);
        } finally {
            log.shutdown();
        }
    }

    private static void awaitParked(Thread thread) {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (thread.isAlive() && System.nanoTime() < deadline) {
            var state = thread.getState();
            if (state == Thread.State.WAITING || state == Thread.State.TIMED_WAITING) {
                return;
            }
            Thread.yield();
        }
        fail("Expected blocked worker, got " + thread.getState());
    }

    public void testShutdownCutsOffAdmissionAndDrainsAcceptedTail() throws Exception {
        CrashStorage storage = formattedLog(Mode.BUFFERED);
        LogManagerImpl log = (LogManagerImpl) open(storage);
        Lsn first = append(log, 1);
        var forcing = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        storage.before = event -> {
            if (event.operation() == Operation.FORCE && forcing.getCount() != 0) {
                forcing.countDown();
                awaitRelease(release);
            }
        };
        var writer = new FutureTask<Void>(() -> log.flush(first), null);
        Thread.ofPlatform().start(writer);
        var shutdown = new FutureTask<Void>(log::shutdown, null);
        Lsn second;
        try {
            assertTrue(forcing.await(5, TimeUnit.SECONDS));
            second = append(log, 2);
            var queued = new FutureTask<Void>(() -> log.flush(second), null);
            awaitParked(Thread.ofPlatform().start(queued));
            awaitParked(Thread.ofPlatform().start(shutdown));
            assertTrue(log.isStopped());
            assertThrows(LogException.class, () -> log.insert(new byte[] {3}, 1));
            assertThrows(LogException.class, () -> log.read(first));
            assertThrows(LogException.class, () -> log.setCheckpointLsn(first, first));
            assertThrows(LogException.class, log::flush);
            release.countDown();
            writer.get(5, TimeUnit.SECONDS);
            assertTrue(assertThrows(ExecutionException.class,
                    () -> queued.get(5, TimeUnit.SECONDS)).getCause() instanceof LogException);
            shutdown.get(5, TimeUnit.SECONDS);
        } finally {
            release.countDown();
            log.shutdown();
        }
        assertThrows(LogException.class, log::start);
        var recovered = open(storage.crashImage(Mode.BUFFERED));
        try {
            checkScan(recovered.getForwardScanningReader(null), first, second);
        } finally {
            recovered.shutdown();
        }
    }

    public void testShutdownWaitsForActiveCleaner() throws Exception {
        // Slot reuse guarantees file 1 has finished archiving before cleanup.
        properties.setProperty("log.group.files", "1");
        CrashStorage storage = formattedLog(Mode.BUFFERED);
        LogManagerImpl log = (LogManagerImpl) open(storage);
        append(log, 1);
        Lsn begin = append(log, 2);
        log.setCheckpointLsn(begin, begin);
        log.flush();
        var deleting = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        storage.beforeDelete = () -> {
            deleting.countDown();
            awaitRelease(release);
        };
        var cleaner = new FutureTask<Void>(new LogManagerImpl.ArchiveCleaner(log), null);
        Thread.ofPlatform().start(cleaner);
        try {
            assertTrue(deleting.await(5, TimeUnit.SECONDS));
            var shutdown = new FutureTask<Void>(log::shutdown, null);
            awaitParked(Thread.ofPlatform().start(shutdown));
            assertTrue(log.isStopped());
            release.countDown();
            cleaner.get(5, TimeUnit.SECONDS);
            shutdown.get(5, TimeUnit.SECONDS);
        } finally {
            release.countDown();
            log.shutdown();
        }
    }

    public void testInterruptedShutdownJoinsArchiveBeforeClose() throws Exception {
        CrashStorage storage = pendingArchives(2, 1, 2);
        var paused = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var closed = new CountDownLatch(1);
        long starter = Thread.currentThread().threadId();
        storage.before = event -> {
            if (event.thread() != starter && event.operation() == Operation.FORCE
                    && event.name().equals("ctl.1")) {
                paused.countDown();
                awaitRelease(release);
            }
        };
        LogManager log = open(storage);
        try {
            assertTrue(paused.await(5, TimeUnit.SECONDS));
            storage.beforeClose = name -> {
                if (name.equals("ctl.0")) {
                    closed.countDown();
                }
            };
            var shutdown = new FutureTask<Boolean>(() -> {
                var error = assertThrows(LogException.class, log::shutdown);
                assertTrue(error.getCause() instanceof InterruptedException);
                return Thread.currentThread().isInterrupted();
            });
            Thread thread = Thread.ofPlatform().start(shutdown);
            awaitParked(thread);
            thread.interrupt();
            awaitParked(thread);
            assertEquals(1L, closed.getCount());
            release.countDown();
            assertTrue(shutdown.get(5, TimeUnit.SECONDS));
            assertEquals(0L, closed.getCount());
        } finally {
            release.countDown();
            log.shutdown();
        }
    }

    public void testShutdownReportsWriterAndCloseFailures() {
        CrashStorage storage = formattedLog(Mode.BUFFERED);
        LogManagerImpl log = (LogManagerImpl) open(storage);
        log.insert(new byte[] {1}, 1);
        var force = new IllegalStateException("Scheduled force failed");
        var close = new IllegalStateException("Control close failed");
        storage.before = event -> {
            if (event.operation() == Operation.FORCE) {
                throw force;
            }
        };
        var writer = new LogManagerImpl.LogWriter(log);
        writer.run();
        assertTrue(log.isErrored());
        var closed = new ArrayList<String>();
        storage.beforeClose = name -> {
            closed.add(name);
            if (name.equals("ctl.0")) {
                throw close;
            }
        };
        var failure = assertThrows(LogException.class, log::shutdown);
        assertSame(force, failure.getCause());
        assertEquals(1, failure.getSuppressed().length);
        assertSame(close, failure.getSuppressed()[0]);
        assertTrue(closed.contains("ctl.1"));
    }

    public void testShutdownReportsFailedFinalForce() {
        CrashStorage storage = formattedLog(Mode.BUFFERED);
        LogManager log = open(storage);
        Lsn first = log.insert(new byte[] {1}, 1);
        log.flush(first);
        log.insert(new byte[] {2}, 1);
        var failure = new IllegalStateException("Final force failed");
        storage.before = event -> {
            if (event.operation() == Operation.FORCE) {
                throw failure;
            }
        };
        assertSame(failure, assertThrows(LogException.class, log::shutdown).getCause());
        assertEquals(first, log.getDurableLsn());
        log.shutdown();
        assertThrows(LogException.class, log::start);
        storage.before = event -> fail("Unexpected I/O after shutdown " + event);
        storage.beforeDelete = () -> fail("Unexpected cleanup after shutdown");
        new LogManagerImpl.LogWriter((LogManagerImpl) log).run();
        new LogManagerImpl.ArchiveCleaner((LogManagerImpl) log).run();
        assertThrows(LogException.class, () -> log.read(first));
        assertThrows(LogException.class, log::flush);
        LogManager recovered = open(storage.crashImage(Mode.BUFFERED));
        try {
            assertEquals(first, recovered.getMaxLsn());
        } finally {
            recovered.shutdown();
        }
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

    public void testEvictionForcesLogWithLegacyFlushSetting() {
        checkPageBarrier(true);
    }

    public void testCleaningRetriesFailedForceWithLegacyFlushSetting() {
        checkPageBarrier(false);
    }

    private void checkPageBarrier(boolean evict) {
        properties.setProperty("log.disableFlushRequests", "true");
        CrashStorage storage = formattedLog(Mode.BUFFERED);
        LogManager log = open(storage);
        // A page write can survive immediately even if the WAL is buffered.
        CrashStorage data = new CrashStorage(Mode.SYNCHRONOUS);
        var containers = new StorageManagerImpl(platform, properties);
        try {
            containers.register(1, data.create("pages"));
            var pages = new PageManagerImpl(platform,
                    new ObjectRegistryImpl(platform, properties), containers,
                    new LatchFactoryImpl(platform, properties), properties);
            // Drive cleaning explicitly without a scheduled buffer writer.
            var pool = new BufferManagerImpl(platform, log, pages, 1, 0);
            PageId first = new PageId(1, 0);
            int type = pages.getRawPageType();
            var handle = pool.fixExclusive(first, true, type, 0);
            byte[] payload = {42};
            Lsn update;
            try {
                update = log.insert(payload, payload.length);
                handle.setDirty(update);
            } finally {
                handle.unfix();
            }
            if (evict) {
                pool.fixExclusive(new PageId(1, 1), true, type, 0).unfix();
            } else {
                var failure = new IllegalStateException("Failed WAL force");
                storage.before = event -> {
                    if (event.operation() == Operation.FORCE) {
                        throw failure;
                    }
                };
                try {
                    assertSame(failure, assertThrows(IllegalStateException.class, pool::writeBuffers));
                    assertTrue(data.history().isEmpty());
                    assertEquals(1, pool.getDirtyPages().length);
                } finally {
                    storage.before = event -> {};
                }
                pool.writeBuffers();
            }
            assertEquals(update, pages.retrieve(first).getPageLsn());
            LogManager recovered = open(storage.crashImage(Mode.BUFFERED));
            try {
                assertEquals(update, recovered.getDurableLsn());
                assertArrayEquals(payload, recovered.read(update).getData());
            } finally {
                recovered.shutdown();
            }
        } finally {
            containers.shutdown();
            log.shutdown();
        }
    }

    public void testBufferedCreationAndCheckpoint() throws Exception {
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
            assertTrue(log.getCheckpointLsn().isNull());
            assertTrue(log.getOldestInterestingLsn().isNull());
            // The first copy can already select the new pair on restart.
            // Its records must be complete even though the caller saw failure.
            checkCheckpoint(storage.crashImage(Mode.BUFFERED), begin, end, begin);
            int beforeRetry = storage.history().size();
            // A reentrant retry on the same thread hides a leaked lock.
            flushOnWorker(log, end);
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

    private void checkCheckpoint(CrashStorage image, Lsn begin, Lsn end, Lsn oldest) {
        LogManager recovered = open(image);
        try {
            assertEquals(begin, recovered.getCheckpointLsn());
            assertEquals(oldest, recovered.getOldestInterestingLsn());
            assertEquals(oldest, recovered.read(oldest).getLsn());
            LogReader reader = recovered.getForwardScanningReader(begin);
            try {
                assertEquals(begin, reader.getNext().getLsn());
                assertEquals(end, reader.getNext().getLsn());
            } finally {
                reader.close();
            }
        } finally {
            recovered.shutdown();
        }
    }

    public void testCheckpointEndForceFailsAcrossSwitch() throws Exception {
        properties.setProperty("log.group.files", "2");
        CrashStorage storage = formattedLog(Mode.BUFFERED);
        LogManager log = open(storage);
        try {
            Lsn oldBegin = append(log, 1);
            Lsn oldEnd = log.insert(new byte[] {1}, 1);
            log.setCheckpointLsn(oldBegin, oldBegin);
            log.flush(oldEnd);
            Lsn begin = append(log, 2);
            log.flush(begin);
            Lsn end = append(log, 3);
            log.setCheckpointLsn(begin, begin);
            // Reuse slot 0. Allow its new header but lose the end record.
            // With only two slots the archive for file 1 must now exist.
            failForce(storage, log, end, "./a.0", 2);
            assertTrue(storage.exists("./1.log"));
            checkCheckpoint(storage.crashImage(Mode.BUFFERED), oldBegin, oldEnd, oldBegin);
            var cleaner = new LogManagerImpl.ArchiveCleaner((LogManagerImpl) log);
            cleaner.run();
            assertTrue("Deleted previous checkpoint", storage.exists("./1.log"));
            assertEquals(oldBegin, log.getCheckpointLsn());
            assertEquals(oldBegin, log.getOldestInterestingLsn());
            flushOnWorker(log, end);
            assertEquals(begin, log.getCheckpointLsn());
            assertEquals(begin, log.getOldestInterestingLsn());
            cleaner.run();
            assertFalse(storage.exists("./1.log"));
            checkCheckpoint(storage.crashImage(Mode.BUFFERED), begin, end, begin);
        } finally {
            log.shutdown();
        }
    }

    private static void checkpointAcrossReuse(LogManager log) {
        Lsn begin = append(log, 2);
        Lsn end = append(log, 3);
        log.setCheckpointLsn(begin, begin);
        log.flush(end);
    }

    public void testForwardScanRetainsNextRecordAndMarker() {
        properties.setProperty("log.group.files", "2");
        CrashStorage storage = formattedLog(Mode.BUFFERED);
        LogManagerImpl log = (LogManagerImpl) open(storage);
        var cleaner = new LogManagerImpl.ArchiveCleaner(log);
        LogReader reader = log.getForwardScanningReader(null);
        try {
            assertNull(reader.getNext());
            Lsn first = append(log, 1);
            Lsn next = log.insert(new byte[] {42}, 1);
            log.flush(next);
            assertEquals(first, reader.getNext().getLsn());
            checkpointAcrossReuse(log);
            assertTrue(storage.exists("./1.log"));
            cleaner.run();
            assertTrue(storage.exists("./1.log"));
            assertEquals(next, reader.getNext().getLsn());
            cleaner.run();
            assertTrue(storage.exists("./1.log"));
            assertEquals(new Lsn(2, 17), reader.getNext().getLsn());
            cleaner.run();
            assertFalse(storage.exists("./1.log"));
            assertEquals(new Lsn(3, 17), reader.getNext().getLsn());
            assertNull(reader.getNext());
            LogReader expired = log.getForwardScanningReader(null);
            assertThrows(LogException.class, expired::getNext);
            expired.close();
        } finally {
            reader.close();
            log.shutdown();
        }
    }

    public void testBackwardScanRetainsHistoryUntilClose() {
        properties.setProperty("log.group.files", "2");
        CrashStorage storage = formattedLog(Mode.BUFFERED);
        LogManagerImpl log = (LogManagerImpl) open(storage);
        var cleaner = new LogManagerImpl.ArchiveCleaner(log);
        try {
            Lsn first = append(log, 1);
            checkpointAcrossReuse(log);
            LogReader backward = log.getBackwardScanningReader(null);
            cleaner.run();
            assertTrue(storage.exists("./1.log"));
            assertEquals(new Lsn(3, 17), backward.getNext().getLsn());
            cleaner.run();
            assertTrue(storage.exists("./1.log"));
            LogReader other = log.getForwardScanningReader(first);
            checkScan(backward, new Lsn(2, 17), first);
            cleaner.run();
            assertTrue(storage.exists("./1.log"));
            other.close();
            other.close();
            cleaner.run();
            assertFalse(storage.exists("./1.log"));
            assertNull(other.getNext());
            LogReader expired = log.getBackwardScanningReader(null);
            assertEquals(new Lsn(3, 17), expired.getNext().getLsn());
            assertEquals(new Lsn(2, 17), expired.getNext().getLsn());
            assertThrows(LogException.class, expired::getNext);
            expired.close();
        } finally {
            log.shutdown();
        }
    }

    public void testDirectReadKeepsArchiveUntilHandleCloses() throws Exception {
        properties.setProperty("log.group.files", "2");
        CrashStorage storage = formattedLog(Mode.BUFFERED);
        LogManagerImpl log = (LogManagerImpl) open(storage);
        var closing = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        try {
            Lsn first = append(log, 1);
            checkpointAcrossReuse(log);
            storage.beforeClose = name -> {
                if (name.equals("./1.log")) {
                    closing.countDown();
                    awaitRelease(release);
                }
            };
            var read = new FutureTask<>(() -> log.read(first));
            Thread.ofPlatform().start(read);
            assertTrue(closing.await(5, TimeUnit.SECONDS));
            var cleaner = new FutureTask<Void>(new LogManagerImpl.ArchiveCleaner(log), null);
            awaitParked(Thread.ofPlatform().start(cleaner));
            assertTrue(storage.exists("./1.log"));
            release.countDown();
            assertArrayEquals(record(1), read.get(5, TimeUnit.SECONDS).getData());
            cleaner.get(5, TimeUnit.SECONDS);
            assertFalse(storage.exists("./1.log"));
            assertThrows(LogException.class, () -> log.read(first));
        } finally {
            release.countDown();
            log.shutdown();
        }
    }

    public void testFailedScanReleasesHistory() {
        properties.setProperty("log.group.files", "2");
        CrashStorage storage = formattedLog(Mode.BUFFERED);
        LogManagerImpl log = (LogManagerImpl) open(storage);
        try {
            append(log, 1);
            checkpointAcrossReuse(log);
            LogReader reader = log.getForwardScanningReader(new Lsn(1, 18));
            assertThrows(LogException.class, reader::getNext);
            new LogManagerImpl.ArchiveCleaner(log).run();
            assertFalse(storage.exists("./1.log"));
            reader.close();
        } finally {
            log.shutdown();
        }
    }

    public void testCheckpointRetainsOlderRecoveryFile() {
        properties.setProperty("log.group.files", "2");
        CrashStorage storage = formattedLog(Mode.BUFFERED);
        LogManager log = open(storage);
        try {
            Lsn oldest = append(log, 1);
            Lsn begin = append(log, 2);
            Lsn end = append(log, 3);
            log.setCheckpointLsn(begin, oldest);
            log.flush();
            new LogManagerImpl.ArchiveCleaner((LogManagerImpl) log).run();
            assertTrue(storage.exists("./1.log"));
            checkCheckpoint(storage.crashImage(Mode.BUFFERED), begin, end, oldest);
        } finally {
            log.shutdown();
        }
    }

    public void testShortFlushCannotPublishPendingCheckpoint() {
        properties.setProperty("log.disableFlushRequests", "true");
        CrashStorage storage = formattedLog(Mode.BUFFERED);
        LogManager log = open(storage);
        try {
            Lsn oldest = log.insert(new byte[] {1}, 1);
            Lsn begin = log.insert(new byte[] {2}, 1);
            Lsn end = log.insert(new byte[] {3}, 1);
            log.setCheckpointLsn(begin, oldest);
            log.flush(begin);
            assertEquals(begin, log.getDurableLsn());
            assertTrue(log.getCheckpointLsn().isNull());
            assertTrue(log.getOldestInterestingLsn().isNull());
            log.flush(end);
            checkCheckpoint(storage.crashImage(Mode.BUFFERED), begin, end, oldest);
        } finally {
            log.shutdown();
        }
    }

    private static void failForce(CrashStorage storage, LogManager log, Lsn target, String file) {
        failForce(storage, log, target, file, 1);
    }

    private static void failForce(CrashStorage storage, LogManager log, Lsn target, String file,
            int occurrence) {
        RuntimeException failure = new IllegalStateException("Injected force failure on " + file);
        long caller = Thread.currentThread().threadId();
        int[] forces = {0};
        storage.before = event -> {
            if (event.thread() == caller && event.operation() == Operation.FORCE
                    && file.equals(event.name()) && ++forces[0] == occurrence) {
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
            assertThrows(LogException.class, log::shutdown);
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

    public void testFlushResumesAtCursorAcrossBuffers() {
        CrashStorage storage = formattedLog(Mode.BUFFERED);
        properties.setProperty("log.buffer.size", "1024");
        LogManager log = open(storage);
        try {
            // Two framed records fill the first buffer. All three fit in file 1.
            byte[] payload = new byte[512 - 28];
            Lsn first = log.insert(payload, payload.length);
            Lsn second = log.insert(payload, payload.length);
            Lsn third = log.insert(payload, payload.length);
            log.flush(first);
            int start = storage.history().size();
            log.flush(second);
            assertEquals(second, log.getDurableLsn());
            log.flush(first);
            assertEquals(start + 2, storage.history().size());
            log.flush(third);
            var events = storage.history();
            assertEquals(start + 4, events.size());
            for (Lsn target : new Lsn[] {second, third}) {
                var write = events.get(start++);
                assertEquals(Operation.WRITE, write.operation());
                assertEquals(target.getOffset(), write.offset());
                assertEquals(512, write.length());
                assertEquals(Operation.FORCE, events.get(start++).operation());
            }
            assertEquals(third, log.getDurableLsn());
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
            // Allow the header force, then fail the data force.
            failForce(storage, log, second, "./a.1", 2);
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

    private static void awaitRelease(CountDownLatch release) {
        try {
            if (!release.await(15, TimeUnit.SECONDS)) {
                throw new IllegalStateException("Archive gate timed out");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }

    public void testSealedFileWithoutSuccessor() throws Exception {
        checkSealedTail(false, false);
    }

    public void testSealedFileWithEmptySuccessor() throws Exception {
        checkSealedTail(true, false);
    }

    public void testEmptySuccessorClearsPreviousRecordOnReuse() throws Exception {
        properties.setProperty("log.group.files", "1");
        checkSealedTail(true, false);
    }

    public void testLegacyControlPointsAtMarker() throws Exception {
        checkSealedTail(false, true);
    }

    private void checkSealedTail(boolean mapped, boolean legacy) throws Exception {
        CrashStorage storage = formattedLog(Mode.SYNCHRONOUS);
        LogManager log = open(storage);
        CrashStorage image;
        Lsn first;
        Lsn second;
        try {
            first = append(log, 1);
            log.flush(first);
            second = append(log, 2);
            // Stop before the switch control write, or after publication
            // and header initialization but before the first data write.
            RuntimeException stop = new IllegalStateException("Stop at switch boundary");
            String successor = "1".equals(properties.getProperty("log.group.files")) ? "./a.0" : "./a.1";
            storage.before = event -> {
                if (event.operation() == Operation.WRITE && (mapped
                        ? event.name().equals(successor) && event.offset() == 17
                        : event.name().equals("ctl.0"))) {
                    throw stop;
                }
            };
            try {
                log.flush(second);
                fail("Did not reach the requested switch boundary");
            } catch (RuntimeException e) {
                assertSame(stop, e);
            }
            image = storage.crashImage(Mode.SYNCHRONOUS);
            if (mapped) {
                StorageContainer file = image.open(successor);
                try {
                    byte[] prefix = new byte[4 + Lsn.SIZE];
                    assertEquals(prefix.length, file.read(17, prefix, 0, prefix.length));
                    assertArrayEquals(new byte[prefix.length], prefix);
                } finally {
                    file.close();
                }
            }
        } finally {
            storage.before = event -> {};
            if (!mapped) {
                assertThrows(LogException.class, log::shutdown);
            } else {
                log.shutdown();
            }
        }

        for (int pass = 0; pass < 2; pass++) {
            LogManager recovered = open(image);
            try {
                assertEquals(first, recovered.getMaxLsn());
                assertEquals(first, recovered.getDurableLsn());
                checkScan(recovered.getForwardScanningReader(null), first);
                checkScan(recovered.getBackwardScanningReader(null), first);
                Lsn marker = new Lsn(1, 17 + 1300 + 28);
                if (pass == 0 && legacy) {
                    // Older startup scans persisted the last physical LSN.
                    ((LogManagerImpl) recovered).anchor.durableLsn = marker;
                    recovered.setCheckpointLsn(new Lsn(), new Lsn());
                    recovered.flush();
                }
                if (pass == 1) {
                    assertEquals(second, append(recovered, 2));
                    // Skipping a marker in a scan alone would not detect
                    // a broken physical link across the file boundary.
                    assertEquals(marker, ((LogManagerImpl.LogRecordImpl) recovered.read(second)).prevLsn);
                    flushOnWorker(recovered, second);
                }
                image = image.crashImage(Mode.SYNCHRONOUS);
            } finally {
                recovered.shutdown();
            }
        }
        LogManager restarted = open(image);
        try {
            assertEquals(second, restarted.getDurableLsn());
            checkScan(restarted.getForwardScanningReader(null), first, second);
            checkScan(restarted.getBackwardScanningReader(null), second, first);
        } finally {
            restarted.shutdown();
        }
    }

    private static void checkScan(LogReader reader, Lsn... expected) {
        try {
            for (Lsn position : expected) {
                var rec = reader.getNext();
                assertEquals(position, rec.getLsn());
                assertArrayEquals(record(position.getIndex()), rec.getData());
            }
            assertNull(reader.getNext());
        } finally {
            reader.close();
        }
    }

    public void testRecoveryReadFailureDoesNotRewriteControls() {
        CrashStorage storage = formattedLog(Mode.BUFFERED);
        LogManager log = open(storage);
        CrashStorage image;
        Lsn first;
        try {
            first = append(log, 1);
            log.flush(first);
            image = storage.crashImage(Mode.BUFFERED);
        } finally {
            log.shutdown();
        }
        RuntimeException failure = new IllegalStateException("Injected read failure");
        image.before = event -> {
            if (event.operation() == Operation.READ && event.name().equals("./a.0")
                    && event.offset() == first.getOffset()) {
                throw failure;
            }
        };
        try {
            open(image).shutdown();
            fail("Treated a read failure as end of log");
        } catch (RuntimeException e) {
            assertSame(failure, e);
        }
        for (var event : image.history()) {
            assertEquals(Operation.READ, event.operation());
        }
        image.before = event -> {};
        LogManager recovered = open(image);
        try {
            assertEquals(first, recovered.getDurableLsn());
        } finally {
            recovered.shutdown();
        }
    }

    public void testBadChecksumBeyondControlPositionStopsRestart() {
        CrashStorage storage = formattedLog(Mode.BUFFERED);
        LogManager log = open(storage);
        CrashStorage image;
        try {
            log.flush(append(log, 1));
            image = storage.crashImage(Mode.BUFFERED);
        } finally {
            log.shutdown();
        }
        StorageContainer file = image.open("./a.0");
        try {
            // Change payload, leaving record identity and checksum intact.
            file.write(17 + 4 + 2 * Lsn.SIZE, new byte[] {9}, 0, 1);
            file.flush();
        } finally {
            file.close();
        }
        int before = image.history().size();
        try {
            open(image).shutdown();
            fail("A damaged record was mistaken for an empty tail");
        } catch (LogException expected) {
            assertTrue(expected.getMessage().contains("ERW00021"));
        }
        var events = image.history();
        for (var event : events.subList(before, events.size())) {
            assertEquals(Operation.READ, event.operation());
        }
    }

    public void testSmallerBufferReadsExistingRecords() {
        CrashStorage storage = formattedLog(Mode.BUFFERED);
        LogManager log = open(storage);
        CrashStorage image;
        Lsn first;
        Lsn second;
        try {
            first = append(log, 1);
            second = append(log, 2);
            log.flush(second);
            image = storage.crashImage(Mode.BUFFERED);
        } finally {
            log.shutdown();
        }
        properties.setProperty("log.buffer.size", "512");
        LogManager restarted = open(image);
        try {
            assertEquals(second, restarted.getMaxLsn());
            checkScan(restarted.getForwardScanningReader(null), first, second);
            checkScan(restarted.getBackwardScanningReader(null), second, first);
        } finally {
            restarted.shutdown();
        }
    }

    public void testFileAllocationIndependentOfBufferSize() {
        properties.setProperty("log.buffer.size", "512");
        properties.setProperty("log.file.size", "2048");
        CrashStorage storage = new CrashStorage(Mode.BUFFERED);
        new LogFactoryImpl(platform, storage, properties).createLog();
        LogManager log = open(storage);
        CrashStorage image;
        Lsn position;
        try {
            // The next header starts just before the old 512-byte boundary.
            position = log.insert(new byte[460], 460);
            log.flush(position);
            image = storage.crashImage(Mode.BUFFERED);
        } finally {
            log.shutdown();
        }
        LogManager restarted = open(image);
        try {
            assertEquals(position, restarted.getDurableLsn());
            assertEquals(new Lsn(1, 505), restarted.insert(new byte[] {1}, 1));
        } finally {
            restarted.shutdown();
        }
        // Recreate the old 512-byte allocation with seven bytes of padding.
        CrashStorage legacy = storage.crashImage(Mode.BUFFERED);
        byte[] original = new byte[2048];
        StorageContainer file = legacy.open("./a.0");
        assertEquals(2048, file.read(0, original, 0, original.length));
        file.close();
        file = legacy.create("./a.0");
        file.write(0, original, 0, 512);
        file.flush();
        file.close();
        restarted = open(legacy);
        try {
            assertEquals(position, restarted.getMaxLsn());
            assertEquals(new Lsn(1, 505), restarted.insert(new byte[] {1}, 1));
        } finally {
            restarted.shutdown();
        }
    }

    public void testInvalidInsertCannotSealFile() {
        LogManager log = open(formattedLog(Mode.BUFFERED));
        try {
            Lsn first = append(log, 1);
            for (int length : new int[] {0, -1, 1300, Integer.MAX_VALUE}) {
                try {
                    log.insert(new byte[1], length);
                    fail("Accepted invalid payload length " + length);
                } catch (LogException expected) {
                    assertEquals(first, log.getMaxLsn());
                }
            }
            assertEquals(new Lsn(1, 17 + 1300 + 28), log.insert(new byte[] {1}, 1));
        } finally {
            log.shutdown();
        }
    }

    private static void overwriteSlot(CrashStorage image, int offset, byte[] bytes) {
        StorageContainer slot = image.open("./a.0");
        try {
            slot.write(offset, bytes, 0, bytes.length);
            slot.flush();
        } finally {
            slot.close();
        }
    }

    private CrashStorage reusedSlotImage() {
        properties.setProperty("log.group.files", "1");
        CrashStorage storage = formattedLog(Mode.BUFFERED);
        LogManager log = open(storage);
        try {
            log.flush(append(log, 1));
            log.flush(append(log, 2));
            return storage.crashImage(Mode.BUFFERED);
        } finally {
            log.shutdown();
        }
    }

    public void testDamagedFirstIndexInReusedSlotStopsRestart() {
        CrashStorage original = reusedSlotImage();
        for (int index : new int[] {1, 0, 3}) {
            CrashStorage image = original.crashImage(Mode.BUFFERED);
            // File 2 is durable but absent from the switch control snapshot.
            // Change only its first record's index, leaving the checksum intact.
            overwriteSlot(image, 17 + Integer.BYTES, new byte[] {0, 0, 0, (byte) index});
            int before = image.history().size();
            assertThrows(LogException.class, () -> open(image).shutdown());
            var events = image.history();
            for (var event : events.subList(before, events.size())) {
                assertEquals(Operation.READ, event.operation());
            }
        }
    }

    public void testLegacyEmptySlotWithIntactOldFirstRecord() {
        CrashStorage image = reusedSlotImage();
        // Older switches replaced only the file header. Restore the entire
        // previous body to model the cut before the first successor write.
        var old = image.durableContents().get("./1.log");
        old.position(17);
        byte[] body = new byte[old.remaining()];
        old.get(body);
        overwriteSlot(image, 17, body);
        LogManager recovered = open(image);
        try {
            assertEquals(new Lsn(1, 17), recovered.getDurableLsn());
            recovered.flush(append(recovered, 2));
            checkScan(recovered.getBackwardScanningReader(null), new Lsn(2, 17), new Lsn(1, 17));
        } finally {
            recovered.shutdown();
        }
    }

    public void testVersionOneCanHaveIdenticalShortAndDamagedTails() {
        properties.setProperty("log.group.files", "1");
        CrashStorage storage = formattedLog(Mode.BUFFERED);
        LogManager log = open(storage);
        Lsn first = new Lsn(2, 17);
        Lsn next = new Lsn(2, 845);
        byte[] payload = {42};
        // An old payload can contain any bytes. Place a future record with
        // one index bit flipped exactly where the shorter file will end.
        var frame = new LogManagerImpl.LogBuffer(29);
        frame.insert(next, payload, payload.length, first);
        frame.buffer[7] ^= 1;
        byte[] previous = record(1);
        int payloadStart = 17 + Integer.BYTES + 2 * Lsn.SIZE;
        System.arraycopy(frame.buffer, 0, previous, next.getOffset() - payloadStart, frame.buffer.length);
        CrashStorage shorter;
        CrashStorage damaged;
        try {
            log.flush(log.insert(previous, previous.length));
            assertEquals(first, log.insert(new byte[800], 800));
            log.flush(first);
            shorter = storage.crashImage(Mode.BUFFERED);
            assertEquals(next, log.insert(payload, payload.length));
            log.flush(next);
            assertEquals(next, log.getDurableLsn());
            damaged = storage.crashImage(Mode.BUFFERED);
        } finally {
            log.shutdown();
        }
        assertFalse(shorter.durableContents().equals(damaged.durableContents()));
        overwriteSlot(damaged, next.getOffset() + 7, new byte[] {3});
        assertEquals(shorter.durableContents(), damaged.durableContents());
        LogManager recovered = open(shorter);
        try {
            assertEquals(first, recovered.getDurableLsn());
        } finally {
            recovered.shutdown();
        }
    }

    public void testShorterRecordInReusedSlot() {
        properties.setProperty("log.group.files", "2");
        CrashStorage storage = formattedLog(Mode.BUFFERED);
        LogManager log = open(storage);
        CrashStorage image;
        Lsn third;
        try {
            log.flush(append(log, 1));
            log.flush(append(log, 2));
            // Force a switch, leaving bytes from file 1 after file 3's tail.
            third = log.insert(new byte[800], 800);
            assertEquals(new Lsn(3, 17), third);
            log.flush(third);
            image = storage.crashImage(Mode.BUFFERED);
        } finally {
            log.shutdown();
        }
        LogManager restarted = open(image);
        try {
            assertEquals(third, restarted.getDurableLsn());
            assertEquals(new Lsn(3, 17 + 800 + 28), restarted.insert(new byte[] {1}, 1));
        } finally {
            restarted.shutdown();
        }
    }

    private static void flushOnWorker(LogManager log, Lsn target) throws Exception {
        FutureTask<Void> flush = new FutureTask<>(() -> log.flush(target), null);
        Thread worker = Thread.ofPlatform().start(flush);
        try {
            flush.get(5, TimeUnit.SECONDS);
        } finally {
            flush.cancel(true);
            worker.join(5000);
            assertFalse(worker.isAlive());
        }
    }

    // The archive name already exists at the crash, but its bytes
    // have not been forced. The corresponding online slot is FULL.
    private CrashStorage pendingArchives(int slots, int firstPending, int current) throws Exception {
        properties.setProperty("log.group.files", Integer.toString(slots));
        CrashStorage storage = formattedLog(Mode.BUFFERED);
        LogManager log = open(storage);
        CountDownLatch paused = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        storage.before = event -> {
            if (event.operation() == Operation.FORCE && event.name().equals("./" + firstPending + ".log")) {
                paused.countDown();
                awaitRelease(release);
            }
        };
        try {
            for (int i = 1; i <= current; i++) {
                log.flush(append(log, i));
            }
            assertTrue(paused.await(5, TimeUnit.SECONDS));
            return storage.crashImage(Mode.BUFFERED);
        } finally {
            release.countDown();
            log.shutdown();
        }
    }

    public void testRestartResubmitsFullSlotBeforeNextSwitch() throws Exception {
        checkArchiveRestart(2, 1);
    }

    public void testRestartArchivesWrappedSlotsInLogicalOrder() throws Exception {
        checkArchiveRestart(3, 3);
    }

    private void checkArchiveRestart(int slots, int firstPending) throws Exception {
        int next = firstPending + slots;
        CrashStorage image = pendingArchives(slots, firstPending, next - 1);
        CountDownLatch resumed = new CountDownLatch(slots - 1);
        image.before = event -> {
            if (event.operation() == Operation.FORCE && event.name().endsWith(".log")) {
                resumed.countDown();
            }
        };
        LogManager log = open(image);
        CrashStorage again;
        try {
            assertTrue("Restart did not resume archiving", resumed.await(5, TimeUnit.SECONDS));
            int expected = firstPending;
            for (var event : image.history()) {
                // The force hook runs before the storage records completion.
                // The preceding write is already in the history.
                if (event.operation() == Operation.WRITE && event.name().endsWith(".log")) {
                    assertEquals("./" + expected++ + ".log", event.name());
                }
            }
            assertEquals(next - 1, expected);
            Lsn target = append(log, next);
            flushOnWorker(log, target);
            assertEquals(target, log.getDurableLsn());
            again = image.crashImage(Mode.BUFFERED);
        } finally {
            log.shutdown();
        }
        LogManager restarted = open(again);
        try {
            for (int i = 1; i <= next; i++) {
                assertArrayEquals(record(i), restarted.read(new Lsn(i, 17)).getData());
            }
        } finally {
            restarted.shutdown();
        }
    }

    public void testArchiveFailureWakesWaitingWriter() throws Exception {
        checkReleaseInProgress(2, true);
    }

    public void testArchiveFailureStopsQueuedControlWriter() throws Exception {
        checkReleaseInProgress(3, true);
    }

    public void testSwitchUsesDurablyFreeSlot() throws Exception {
        checkReleaseInProgress(3, false);
    }

    private void checkReleaseInProgress(int slots, boolean fail) throws Exception {
        CrashStorage image = pendingArchives(slots, 1, 2);
        CountDownLatch paused = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        long starter = Thread.currentThread().threadId();
        image.before = event -> {
            // Pause the archive worker's last control force, after slot 0
            // has been marked UNUSED in memory. Ignore startup control I/O.
            if (event.thread() != starter && event.operation() == Operation.FORCE
                    && event.name().equals("ctl.1") && paused.getCount() != 0) {
                paused.countDown();
                awaitRelease(release);
                if (fail) {
                    throw new IllegalStateException("Injected archive control failure");
                }
            }
        };
        LogManager log = open(image);
        try {
            assertTrue(paused.await(5, TimeUnit.SECONDS));
            Lsn target = append(log, 3);
            FutureTask<Void> flush = new FutureTask<>(() -> log.flush(target), null);
            Thread writer = Thread.ofPlatform().start(flush);
            try {
                // With two slots the writer needs capacity. With three
                // it can select slot 2 but must serialize control writes.
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
                while (writer.getState() != Thread.State.WAITING && !flush.isDone()
                        && System.nanoTime() < deadline) {
                    Thread.yield();
                }
                assertEquals(Thread.State.WAITING, writer.getState());
                release.countDown();
                try {
                    flush.get(5, TimeUnit.SECONDS);
                    assertFalse("Writer acknowledged failed archive release", fail);
                    assertEquals(target, log.getDurableLsn());
                    assertTrue(image.history().stream().anyMatch(event ->
                            event.operation() == Operation.WRITE && event.offset() == 0
                                    && event.name().equals("./a.2")));
                } catch (ExecutionException e) {
                    if (!fail || !(e.getCause() instanceof LogException)) {
                        throw e;
                    }
                    assertEquals(new Lsn(2, 17), log.getDurableLsn());
                }
            } finally {
                release.countDown();
                flush.cancel(true);
                writer.join(5000);
                assertFalse(writer.isAlive());
            }
        } finally {
            release.countDown();
            if (fail) {
                assertThrows(LogException.class, log::shutdown);
            } else {
                log.shutdown();
            }
        }
    }

    public void testOneSlotArchivesBeforeReuse() throws Exception {
        properties.setProperty("log.group.files", "1");
        CrashStorage storage = formattedLog(Mode.BUFFERED);
        LogManager log = open(storage);
        try {
            Lsn first = append(log, 1);
            Lsn second = append(log, 2);
            // The archive worker has forced the release. Fail the writer's
            // next control force so the crash image still has no CURRENT slot.
            failForce(storage, log, second, "ctl.0");
            CrashStorage image = storage.crashImage(Mode.BUFFERED);
            LogManager restarted = open(image);
            try {
                assertArrayEquals(record(1), restarted.read(first).getData());
                assertEquals(second, append(restarted, 2));
                flushOnWorker(restarted, second);
                assertEquals(second, restarted.getDurableLsn());
                assertArrayEquals(record(1), restarted.read(first).getData());
            } finally {
                restarted.shutdown();
            }
        } finally {
            assertThrows(LogException.class, log::shutdown);
        }
    }

    public void testRestartRejectsGapBeforeRewritingControlFiles() {
        CrashStorage storage = formattedLog(Mode.BUFFERED);
        LogManagerImpl log = (LogManagerImpl) open(storage);
        try {
            // Simulate a correctly checksummed control copy that has lost
            // the mapping for file 1 without having archived it.
            log.anchor.currentLogIndex = 2;
            log.anchor.logIndexes[log.anchor.currentLogFile] = 2;
            log.setCheckpointLsn(new Lsn(), new Lsn());
            log.flush();
        } finally {
            log.shutdown();
        }
        CrashStorage image = storage.crashImage(Mode.BUFFERED);
        try {
            open(image).shutdown();
            fail("Accepted an archive gap");
        } catch (LogException expected) {
            assertTrue(expected.getMessage().contains("ERW00037"));
            for (var event : image.history()) {
                assertEquals(Operation.READ, event.operation());
            }
        }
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
        checkAppendDuringSwitch(false);
    }

    public void testAppendDuringSwitchControlForce() throws Exception {
        checkAppendDuringSwitch(true);
    }

    private void checkAppendDuringSwitch(boolean pauseControl) throws Exception {
        CrashStorage storage = formattedLog(Mode.SYNCHRONOUS);
        LogManager log = open(storage);
        CountDownLatch switching = new CountDownLatch(1);
        CountDownLatch resume = new CountDownLatch(1);
        CrashStorage duringSwitch;
        CrashStorage afterFlush;
        try (var workers = Executors.newFixedThreadPool(2)) {
            log.flush(append(log, 1));
            Lsn second = append(log, 2);
            // Pause either the first header write or the last control force.
            storage.before = event -> {
                boolean stop = pauseControl
                        ? event.operation() == Operation.FORCE && event.name().equals("ctl.1")
                        : event.operation() == Operation.WRITE && event.name().equals("./a.1");
                if (stop && switching.getCount() != 0) {
                    switching.countDown();
                    awaitRelease(resume);
                }
            };
            var flush = workers.submit(() -> log.flush(second));
            Lsn last;
            try {
                assertTrue("Switch never started", switching.await(5, TimeUnit.SECONDS));
                assertEquals(1, ((LogManagerImpl) log).anchor.currentLogIndex);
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
        LogManager recovered = open(duringSwitch);
        try {
            assertEquals(new Lsn(1, 17), recovered.getDurableLsn());
            assertArrayEquals(record(1), recovered.read(new Lsn(1, 17)).getData());
        } finally {
            recovered.shutdown();
        }
    }

    public void testMirroredSwitchCrashBoundaries() throws Exception {
        checkMirroredSwitch(Mode.SYNCHRONOUS);
        checkMirroredSwitch(Mode.BUFFERED);
    }

    private void checkMirroredSwitch(Mode mode) throws Exception {
        properties.setProperty("log.group.files", "2");
        properties.setProperty("log.groups.1.path", "one");
        properties.setProperty("log.groups.2.path", "two");
        CrashStorage storage = formattedLog(mode);
        LogManager log = open(storage);
        long writer = Thread.currentThread().threadId();
        CountDownLatch release = new CountDownLatch(1);
        var cuts = new ArrayList<CrashStorage>();
        var events = new ArrayList<CrashStorage.Event>();
        Lsn first;
        Lsn second;
        try {
            first = append(log, 1);
            log.flush(first);
            second = append(log, 2);
            storage.before = event -> {
                if (event.thread() != writer) {
                    // Keep the outgoing slot FULL in the published images.
                    awaitRelease(release);
                } else if (event.name().endsWith(".1") || event.name().equals("ctl.0")) {
                    events.add(event);
                    cuts.add(storage.crashImage(mode));
                }
            };
            log.flush(second);
            cuts.add(storage.crashImage(mode));
        } finally {
            release.countDown();
            log.shutdown();
        }

        // A write and a force per header, per control copy and per data copy.
        assertEquals(12, events.size());
        for (int i = 0; i < 4; i++) {
            var event = events.get(i);
            assertEquals(i < 2 ? "one/a.1" : "two/b.1", event.name());
            assertEquals(i % 2 == 0 ? Operation.WRITE : Operation.FORCE, event.operation());
            assertEquals(0L, event.offset());
        }
        for (int i = 4; i < 8; i++) {
            assertEquals(i < 6 ? "ctl.0" : "ctl.1", events.get(i).name());
            assertEquals(i % 2 == 0 ? Operation.WRITE : Operation.FORCE, events.get(i).operation());
        }
        for (int i = 0; i < cuts.size(); i++) {
            CrashStorage image = cuts.get(i);
            LogManager recovered = open(image);
            CrashStorage again;
            try {
                // The first eight operations cannot contain a successor
                // record. After data I/O begins a complete suffix may survive.
                if (i <= 8) {
                    assertEquals(mode + " cut " + i, first, recovered.getDurableLsn());
                }
                if (i == events.size()) {
                    assertEquals(second, recovered.getDurableLsn());
                }
                if (first.equals(recovered.getMaxLsn())) {
                    assertEquals(second, append(recovered, 2));
                    flushOnWorker(recovered, second);
                }
                checkScan(recovered.getForwardScanningReader(null), first, second);
                Lsn third = append(recovered, 3);
                flushOnWorker(recovered, third);
                again = image.crashImage(mode);
            } finally {
                recovered.shutdown();
            }
            LogManager restarted = open(again);
            try {
                checkScan(restarted.getBackwardScanningReader(null), new Lsn(3, 17), second, first);
            } finally {
                restarted.shutdown();
            }
        }
    }

    public void testFailedMirrorHeaderForceKeepsOldMapping() {
        properties.setProperty("log.groups.1.path", "one");
        properties.setProperty("log.groups.2.path", "two");
        CrashStorage storage = formattedLog(Mode.BUFFERED);
        LogManager log = open(storage);
        CrashStorage image;
        try {
            log.flush(append(log, 1));
            Lsn second = append(log, 2);
            failForce(storage, log, second, "two/b.1");
            assertEquals(1, ((LogManagerImpl) log).anchor.currentLogIndex);
            image = storage.crashImage(Mode.BUFFERED);
        } finally {
            assertThrows(LogException.class, log::shutdown);
        }
        LogManager recovered = open(image);
        try {
            assertEquals(new Lsn(1, 17), recovered.getDurableLsn());
            recovered.flush(append(recovered, 2));
        } finally {
            recovered.shutdown();
        }
    }
}
