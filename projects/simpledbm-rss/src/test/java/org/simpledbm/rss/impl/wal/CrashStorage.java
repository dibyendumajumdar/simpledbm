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

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;

import org.simpledbm.rss.api.st.StorageContainer;
import org.simpledbm.rss.api.st.StorageContainerFactory;

/**
 * Small WAL files with atomic writes and immediately persistent names.
 * Published byte arrays are immutable, so a crash image can safely share
 * them with the running instance even while its workers finish shutting down.
 */
final class CrashStorage implements StorageContainerFactory {
    enum Mode { SYNCHRONOUS, BUFFERED }
    enum Operation { READ, WRITE, FORCE }
    record Event(Operation operation, String name, long offset, int length, long thread) {
        Event(Operation operation, String name, long offset, int length) {
            this(operation, name, offset, length, Thread.currentThread().threadId());
        }
    }

    private static final class File {
        byte[] visible = new byte[0];
        byte[] durable = visible;
    }

    private final Map<String, File> files = new HashMap<>();
    private final List<Event> completed = new ArrayList<>();
    private final Mode mode;
    // Called outside the storage monitor so a stalled operation cannot
    // prevent an unrelated file operation or the capture of a crash image.
    volatile Consumer<Event> before = event -> {};
    volatile Runnable beforeDelete = () -> {};
    volatile Consumer<String> beforeClose = name -> {};

    CrashStorage(Mode mode) {
        this.mode = mode;
    }

    synchronized CrashStorage crashImage(Mode reopenMode) {
        CrashStorage image = new CrashStorage(reopenMode);
        files.forEach((name, file) -> {
            File copy = new File();
            copy.visible = copy.durable = file.durable;
            image.files.put(name, copy);
        });
        return image;
    }

    synchronized List<Event> history() {
        return List.copyOf(completed);
    }

    synchronized Map<String, ByteBuffer> durableContents() {
        Map<String, ByteBuffer> snapshot = new HashMap<>();
        files.forEach((name, file) ->
                snapshot.put(name, ByteBuffer.wrap(file.durable).asReadOnlyBuffer()));
        return snapshot;
    }

    public void init() {}

    public synchronized StorageContainer create(String name) {
        File file = new File();
        files.put(name, file);
        return new Handle(name, file);
    }

    public synchronized StorageContainer createIfNotExisting(String name) {
        if (exists(name)) {
            throw new IllegalStateException("Already exists " + name);
        }
        return create(name);
    }

    public synchronized StorageContainer open(String name) {
        if (!exists(name)) {
            throw new IllegalStateException("Missing file " + name);
        }
        return new Handle(name, files.get(name));
    }

    public synchronized boolean exists(String name) {
        return files.containsKey(name);
    }

    public void delete(String name) {
        beforeDelete.run();
        synchronized (this) {
            files.remove(name);
        }
    }

    public synchronized void drop() {
        files.clear();
    }

    private final class Handle implements StorageContainer {
        private final String name;
        private final File file;
        private boolean closed;

        Handle(String name, File file) {
            this.name = name;
            this.file = file;
        }

        public String getName() {
            return name;
        }

        private void checkOpen() {
            if (closed) {
                throw new IllegalStateException("Closed file " + name);
            }
        }

        public void write(long position, byte[] buffer, int offset, int length) {
            Event event = new Event(Operation.WRITE, name, position, length);
            before.accept(event);
            synchronized (CrashStorage.this) {
                checkOpen();
                int start = Math.toIntExact(position);
                int end = Math.addExact(start, length);
                byte[] bytes = Arrays.copyOf(file.visible, Math.max(file.visible.length, end));
                System.arraycopy(buffer, offset, bytes, start, length);
                file.visible = bytes;
                if (mode == Mode.SYNCHRONOUS) {
                    file.durable = bytes;
                }
                completed.add(event);
            }
        }

        public int read(long position, byte[] buffer, int offset, int length) {
            Event event = new Event(Operation.READ, name, position, length);
            before.accept(event);
            synchronized (CrashStorage.this) {
                checkOpen();
                int start = Math.toIntExact(position);
                int count = Math.min(length, file.visible.length - start);
                if (count > 0) {
                    System.arraycopy(file.visible, start, buffer, offset, count);
                }
                completed.add(event);
                return count <= 0 && length != 0 ? -1 : count;
            }
        }

        public void flush() {
            Event event = new Event(Operation.FORCE, name, 0, 0);
            before.accept(event);
            synchronized (CrashStorage.this) {
                checkOpen();
                file.durable = file.visible;
                completed.add(event);
            }
        }

        public void close() {
            beforeClose.accept(name);
            synchronized (CrashStorage.this) {
                checkOpen();
                closed = true;
            }
        }

        public void lock() {
            throw new UnsupportedOperationException();
        }

        public void unlock() {
            throw new UnsupportedOperationException();
        }
    }
}
