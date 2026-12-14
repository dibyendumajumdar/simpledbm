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
import java.util.Properties;

import org.simpledbm.common.impl.platform.PlatformImpl;
import org.simpledbm.rss.api.wal.LogManager;
import org.simpledbm.rss.impl.st.FileStorageContainerFactory;

/** Manual WAL-010 comparison. Run outside the test suite on the same filesystem. */
public final class WalFlushBenchmark {
    private static final int LARGE = 5 * 1024 * 1024;
    private static final int SMALL = 16 * 1024;

    public static void main(String[] args) throws Exception {
        var platform = new PlatformImpl(new Properties());
        try {
            measure(platform, LARGE, 2000);
            for (int trial = 0; trial < 3; trial++) {
                measure(platform, SMALL, 20000);
                measure(platform, LARGE, 20000);
            }
        } finally {
            platform.shutdown();
        }
    }

    private static void measure(PlatformImpl platform, int bufferSize, int count) throws Exception {
        Properties p = new Properties();
        p.setProperty("storage.basePath", Files.createTempDirectory("wal-flush").toString());
        p.setProperty("storage.openMode", "rws");
        p.setProperty("storage.flushMode", "force.true");
        p.setProperty("log.file.size", Integer.toString(LARGE));
        p.setProperty("log.buffer.size", Integer.toString(bufferSize));
        p.setProperty("log.flush.interval", "3600");
        var storage = new FileStorageContainerFactory(platform, p);
        try {
            var factory = new LogFactoryImpl(platform, storage, p);
            factory.createLog();
            LogManager log = factory.getLog();
            log.start();
            try {
                byte[] payload = new byte[72]; // 100 bytes including framing
                long start = System.nanoTime();
                for (int i = 0; i < count; i++) {
                    log.flush(log.insert(payload, payload.length));
                }
                long elapsed = System.nanoTime() - start;
                if (!log.getMaxLsn().equals(log.getDurableLsn())) {
                    throw new AssertionError("Final record was not forced");
                }
                System.out.printf("buffer=%d records=%d elapsed=%.3f ms%n",
                        bufferSize, count, elapsed / 1e6);
            } finally {
                log.shutdown();
            }
        } finally {
            storage.drop();
        }
    }
}
