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
import java.util.ArrayDeque;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedList;
import java.util.List;
import java.util.TreeMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;

import org.simpledbm.common.api.exception.ExceptionHandler;
import org.simpledbm.common.api.exception.SimpleDBMException;
import org.simpledbm.common.api.platform.Platform;
import org.simpledbm.common.api.platform.PlatformObjects;
import org.simpledbm.common.api.registry.Storable;
import org.simpledbm.common.api.thread.Scheduler.Priority;
import org.simpledbm.common.util.ByteString;
import org.simpledbm.common.util.ChecksumCalculator;
import org.simpledbm.common.util.StringUtils;
import org.simpledbm.common.util.TypeSize;
import org.simpledbm.common.util.logging.Logger;
import org.simpledbm.common.util.mcat.Message;
import org.simpledbm.common.util.mcat.MessageInstance;
import org.simpledbm.common.util.mcat.MessageType;
import org.simpledbm.rss.api.st.StorageContainer;
import org.simpledbm.rss.api.st.StorageContainerFactory;
import org.simpledbm.rss.api.st.StorageException;
import org.simpledbm.rss.api.wal.LogException;
import org.simpledbm.rss.api.wal.LogManager;
import org.simpledbm.rss.api.wal.LogReader;
import org.simpledbm.rss.api.wal.LogRecord;
import org.simpledbm.rss.api.wal.Lsn;

/**
 * The default LogMgr implementation.
 * <p>
 * This implementation stores control information about the Log separately from
 * log files. For safety, multiple copies of control information are stored
 * (though at present, only the first control file is used when opening the
 * Log).
 * <p>
 * Logically, the Log is organized as a never ending sequence of log records.
 * Physically, the Log is split up into log files. There is a fixed set of
 * <em>online</em> log files, and a dynamic set of <em>archived</em> log files.
 * The set of online log files is called a Log Group.
 * <p>
 * Each Log Group consists of a set of pre-allocated log files of the same size.
 * The maximum number of groups possible is defined in {@link #MAX_LOG_GROUPS},
 * and the maximum number of log files within a group is defined in
 * {@link #MAX_LOG_FILES}. Note that each group is a complete set in itself -
 * the Log is recoverable if any one of the groups is available, and if the
 * archived log files are available. If more than one group is created, it is
 * expected that each group will reside on a different disk sub-system.
 * <p>
 * The Log Groups are allocated when the Log is initially created. The log files
 * within a group are also pre-allocated. However, the content of the online log
 * files changes over time.
 * <p>
 * Logically, just as the Log can be viewed as a sequence of Log Records, it can
 * also be thought of as a sequence of Log Files. The Log Files are numbered in
 * sequence, starting from 1. The Log File sequence number is called
 * <em>LogIndex</em>. At any point in time, the physical set of online log files
 * will contain a set of logical log files. For example, if there are 3 physical
 * files in a Log Group, then at startup, the set of logical log files would be
 * 1, 2 and 3. After some time, the log file 1 would get archived, and in its
 * place a new logical log file 4 would be created. The set now would now
 * consist of logical log files 2, 3 and 4.
 * <p>
 * When a log record is written to disk, it is written out to an online log
 * file. If there is more than one group, then the log record is written to each
 * of the groups. The writes happen in sequence to ensure that if there is a
 * write failure, damage is restricted to one Log Group. Note that due to the
 * way this works, having more than 1 group will slow down log writes. It is
 * preferable to use hardware based disk mirroring of log files as opposed to
 * using multiple log groups.
 * <p>
 * When new log records are created, they are initially stored in the log
 * buffers. Log records are written out to log files either because of a client
 * request to flush the log, or because of the periodic flush event.
 * <p>
 * During a flush, the system determines which log file to use. There is the
 * notion of <em>Current</em> log file, which is where writes are expected to
 * occur. If the current log file is full, it is put into a queue for archiving,
 * and the log file is <em>switched</em>. Until an online log file has been
 * archived, its physical file cannot be reused. A separate archive thread
 * monitors archive requests and archives log files in the background.
 * <p>
 * Only one flush is permitted to execute at any point in time. Similarly, only
 * one archive is permitted to execute at any point in time. However, multiple
 * clients are allowed to concurrently insert and read log records, even while
 * flushing and archiving is going on, except under following circumstances.
 * <ol>
 * <li>Log inserts cannot proceed if the system has used up more memory than it
 * should. In that case, it must wait for some memory to be freed up. To ensure
 * maximum concurrency, the memory calculation is only approximate.</li>
 * <li>A Log flush cannot proceed if all the online log files are full. In this
 * situation, the flush must wait for at least one file to be archived.</li>
 * <li>When reading a log record, if the online log file containing the record
 * is being archived, the reader may have to wait for the status of the log file
 * to change, before proceeding with the read. Conversely, if a read is active,
 * the archive thread must wait for the read to be over before changing the
 * status of the log file.</li>
 * </ol>
 * <p>
 * If archive mode is ON, log files are archived before being re-used.
 * Otherwise, they can be reused if the file is no longer needed - however this
 * is currently not implemented. By default archive mode is ON.
 * <h3>Limitations of current design</h3>
 * <ol>
 * <li>A Log record cannot span log files, and it must fit within a single log
 * buffer. Thus the size of a log record is limited by the size of a log buffer
 * and by the size of a log file. As a workaround to this limitation, clients
 * can split the data into multiple log records, but in that case, clients are
 * responsible for merging the data back when reading from the Log.</li>
 * </ol>
 * <h3>Known issues</h3>
 * <p>
 * The StorageContainerFactory instance needs to be part of the constructor
 * interface.
 * </p>
 * 
 * @author Dibyendu Majumdar
 * @since 14 June 2005
 * @see org.simpledbm.rss.impl.wal.LogManagerImpl.LogAnchor
 * @see #readLogAnchor
 * @see org.simpledbm.rss.impl.wal.LogManagerImpl.LogFileHeader
 * @see #LOGREC_HEADER_SIZE
 * @see #MAX_CTL_FILES
 * @see #MAX_LOG_GROUPS
 * @see #MAX_LOG_FILES
 * 
 */
public final class LogManagerImpl implements LogManager {

    static final String DEFAULT_GROUP_PATH = ".";

    static final String DEFAULT_ARCHIVE_PATH = ".";

    static final int DEFAULT_LOG_FILES = 2;

    static final int DEFAULT_FLUSH_INTERVAL_SECONDS = 6;

    static final int AUTO_BUFFER_LIMIT = -1;

    private static final int DEFAULT_BUFFERS_PER_FILE = 10;

    static final int DEFAULT_LOG_GROUPS = 1;

    static final int DEFAULT_CTL_FILES = 2;

    final static byte[] LOG_ANCHOR_MAGIC = StringUtils.getUTF8Bytes("SDBMWAF");
    
    final static byte[] LOG_FILE_MAGIC = StringUtils.getUTF8Bytes("SDBMWLF");
    
    /**
     * Version number of the log file format - must be incremented
     * every time the file format changes.
     */
    final static int LOG_FILE_VERSION = 0x0001;
    
    /**
     * Version number of the log anchor format - must be incremented
     * every time the anchor format changes.
     */
    final static int LOG_ANCHOR_VERSION = 0x0001;

    final Logger logger;

    final ExceptionHandler exceptionHandler;

    final Platform platform;

    /**
     * A valid Log Group has status set to {@value} .
     */
    private static final int LOG_GROUP_OK = 1;

    /**
     * An invalid Log Group has its status set to {@value} .
     */
    static final int LOG_GROUP_INVALID = 2;

    /**
     * Initially a Log File is marked as unused, and its status is set to * * *
     * * {@value} . A Log File also goes into this status once it has been
     * archived.
     */
    private static final int LOG_FILE_UNUSED = 0;

    /**
     * The Log File currently being flushed has its status set to {@value} .
     */
    private static final int LOG_FILE_CURRENT = 1;

    /**
     * Once the log file is full, it status changes to {@value} , and it becomes
     * ready for archiving. An archive request is sent to the archive thread.
     */
    private static final int LOG_FILE_FULL = 2;

    /**
     * If a Log File becomes corrupt, its status is set to {@value} .
     */
    static final int LOG_FILE_INVALID = -1;

    /**
     * The maximum number of control files allowed is {@value} .
     */
    static final int MAX_CTL_FILES = 3;

    /**
     * The maximum number of Log Groups allowed is {@value} .
     * 
     * @see #LOG_GROUP_IDS
     */
    static final int MAX_LOG_GROUPS = 3;

    /**
     * The maximum number of log files in a group is {@value} .
     */
    static final int MAX_LOG_FILES = 8;

    static final int MAX_LOG_BUFFERS = 2;

    static final int DEFAULT_LOG_BUFFER_SIZE = 2 * 1024; // * 1024;

    static final int DEFAULT_LOG_FILE_SIZE = 2 * 1024; // * 1024;

    /**
     * Each Log Group has a single character ID. The ID stored in the file
     * header of all log files belonging to a group.
     * 
     * @see LogFileHeader#id
     */
    private static final char[] LOG_GROUP_IDS = { 'a', 'b', 'c' };

    /**
     * The first Log File number is 1, because 0 is reserved for identifying
     * Null value; and the first offset in a file is immediately after the log
     * file header record.
     */
    static final Lsn FIRST_LSN = new Lsn(1, LogFileHeader.SIZE);

    /**
     * A LogRecord contains a header portion, followed by the data supplied by
     * the user, followed by a trailer. The structure of the header portion is
     * as follows:
     * <ol>
     * <li>length - 4 byte length of the log record</li>
     * <li>lsn - 8 bytes containing lsn of the log record</li>
     * <li>prevLsn - 8 bytes containing lsn of previous log record</li>
     * </ol>
     * The header is followed by the data. Note that EOF records do not have any
     * data.
     * <ol>
     * <li>data - byte[length - (length of header fields)]</li>
     * </ol>
     * Data is followed by a trailer containing a checksum. Checksum is
     * calculated on header and data fields.
     * <ol>
     * <li>checksum - 8 bytes</li>
     * </ol>
     * The minimum length of a Log Record is {@value} .
     */
    private static final int LOGREC_HEADER_SIZE = TypeSize.INTEGER + // length
            Lsn.SIZE + // lsn
            Lsn.SIZE + // prevLsn
            TypeSize.LONG; // checksum

    /**
     * An EOF Record is simply one that has no data. EOF Records are used to
     * mark the logical end of a Log file. They are skipped during log scans.
     */
    private static final int EOF_LOGREC_SIZE = LOGREC_HEADER_SIZE;

    /**
     * Currently active buffer, access to this is protected via
     * {@link #bufferLock}.
     */
    private LogBuffer currentBuffer;

    /**
     * List of log buffers; the active buffer is always at the tail of this
     * list. Access to this is protected via {@link #bufferLock}.
     */
    private final LinkedList<LogBuffer> logBuffers;

    /**
     * Holds control information about the Log. Access protected via
     * {@link #anchorLock} and {@link #anchorWriteLock}.
     */
    LogAnchor anchor;

    // Protected by anchorLock. Unlike maxLsn this may be a file marker.
    // Reconstructed during restart, never serialized as a separate field.
    private Lsn physicalPredecessor;

    /**
     * Handles to open log files.
     */
    private final StorageContainer[][] files;

    /**
     * Handles to open control files.
     */
    private final StorageContainer[] ctlFiles;

    /**
     * Flag to indicate that the log is open.
     */
    private volatile boolean started;

    /**
     * Flag to indicate that the log has encountered an error and needs to be
     * closed.
     */
    private volatile boolean errored;

    /**
     * Flag to indicate that the LogManager is stopping/stopped.
     */
    private volatile boolean stopped;

    // Outermost lock for reads, scan registration and cleanup. Inserts
    // and writers already have exclusive admission points in bufferLock
    // and flushLock respectively. The archiver has its own executor to join.
    private final ReentrantReadWriteLock lifecycle = new ReentrantReadWriteLock();

    // The lifecycle write lock serializes registration and deletion with
    // each other and excludes direct reads through file close.
    private final List<Scan> scans = new LinkedList<>();
    private int cleanedThrough;

    // Only a flush covering the complete checkpoint may publish this pair.
    private record PendingCheckpoint(Lsn begin, Lsn oldest, Lsn through) {}
    private volatile PendingCheckpoint pendingCheckpoint;

    /**
     * The StorageFactory that will be used to create/open log files and control
     * files.
     */
    final StorageContainerFactory storageFactory;

    // Protected by anchorLock. An UNUSED status alone is insufficient:
    // the archive worker may still be forcing the control copies.
    private final ArrayDeque<Short> reusableSlots = new ArrayDeque<>(MAX_LOG_FILES);
    private final Condition slotAvailable;

    /**
     * Used to manage periodic flushes of the Log.
     * 
     * @see LogWriter
     * @see #setupBackgroundThreads()
     */
    //    private ScheduledExecutorService flushService;
    ScheduledFuture<?> flushService;

    /**
     * A Single Threaded Executor service is used to handle archive log file
     * requests.
     * 
     * @see ArchiveRequestHandler
     * @see #setupBackgroundThreads()
     */
    private ExecutorService archiveService;

    /**
     * The ArchiveCleaner task is responsible for deleting redundant archived
     * logs.
     */
    ScheduledFuture<?> archiveCleaner;

    /*
     * Note on multi-threading issues. The goals of the design are to ensure
     * that:
     * 
     * a) Clients who want to insert log records do not block because a log
     * flush is taking place. The only situation where the clients will block is
     * if there is not enough memory left to allocate buffers for the new log
     * record.
     * 
     * b) Log flush should be performed by either a dedicated thread or by the
     * calling thread. Either way, only one log flush is allowed to be active at
     * any time.
     * 
     * c) Clients who request a log flush will block until the desired flush is
     * completed.
     * 
     * d) A separate thread should handle log archiving. Log archiving should
     * not interfere with a log flush, however, a log flush may have to wait for
     * archive to complete if there aren't any available log files.
     * 
     * e) Log archive requests are generated by the log flush event whenever a
     * log file is full.
     * 
     * The goal is maximise concurrency.
     * 
     * The order of locking is specified in the comments against each lock. To
     * avoid deadlocks, locks are always acquired in a particular order, and
     * released as early as possible. If a lock has to be acquired contrary to
     * defined order then the attempt must be conditional.
     */

    /**
     * Used to ensure that only one archive is active at any point in time. Must
     * be acquired before any other lock, hence incompatible with
     * {@link #flushLock}. Must be acquired before any other lock.
     */
    private final ReentrantLock archiveLock;

    /**
     * Used to ensure that only one flush is active at any point in time. Must
     * be acquired before any other lock, hence incompatible with
     * {@link #archiveLock}. Must be acquired before any other lock.
     */
    private final ReentrantLock flushLock;

    /**
     * Protects access to the LogAnchor object. Must be acquired after
     * {@link #bufferLock} or {@link #anchorWriteLock} if also needed.
     * Never wait for control I/O while holding this lock.
     */
    private final ReentrantLock anchorLock;

    /**
     * Protects access to {@link #currentBuffer} and {@link #logBuffers}. Must
     * be acquired before {@link #anchorLock}.
     */
    private final ReentrantLock bufferLock;

    // Guarded by bufferLock. One inserter requests a pressure flush.
    // Others wait for space or for that inserter to relinquish the role.
    private boolean pressureFlush;
    private final Condition buffersAvailable;

    /**
     * Serializes control snapshots through force and installation. Acquire
     * before the slot read lock and anchorLock. Inserts need neither this
     * lock nor the slot read lock.
     */
    private final ReentrantLock anchorWriteLock;

    /**
     * These are used to synchronize between log reads and attempts to reuse log
     * files. Must be acquired before {@link #anchorLock}.
     */
    private final ReentrantLock[] readLocks;

    /**
     * Worker and shutdown failures, reported after all handles are closed.
     */
    private final List<Exception> exceptions = Collections
            .synchronizedList(new LinkedList<Exception>());

    /**
     * The size of a log buffer.
     * <p>
     * MT safe, because it is updated only once.
     */
    private final int logBufferSize;

    private final int configuredBufferLimit;

    // Resolved from the log geometry before start publishes the open manager.
    private int bufferFlushThreshold;

    /**
     * Specifies the interval between log flushes in seconds. Thread safe.
     */
    private final int logFlushInterval;

    // Write Ahead Log Manager messages
    static Message m_EW0001 = new Message('R', 'W', MessageType.ERROR, 1,
            "Log record is {0} bytes whereas maximum allowed log record size is {1}");
    static Message m_EW0002 = new Message('R', 'W', MessageType.ERROR, 2,
            "Unexpected error ocurred while attempting to insert a log record");
    static Message m_EW0003 = new Message('R', 'W', MessageType.ERROR, 3,
            "Log is already open or has encountered an error");
    static Message m_EW0004 = new Message('R', 'W', MessageType.ERROR, 4,
            "Unexpected error occurred during shutdown");
    static Message m_EW0005 = new Message('R', 'W', MessageType.ERROR, 5,
            "Unexpected error occurred");
    static Message m_EW0006 = new Message('R', 'W', MessageType.ERROR, 6,
            "Specified number of log control files {0} exceeds the maximum limit of {1}");
    static Message m_EW0007 = new Message('R', 'W', MessageType.ERROR, 7,
            "Specified number of log groups {0} exceeds the maximum limit of {1}");
    static Message m_EW0008 = new Message('R', 'W', MessageType.ERROR, 8,
            "Specified number of log files {0} exceeds the maximum limit of {1}");
    static Message m_EW0009 = new Message('R', 'W', MessageType.ERROR, 9,
            "Error occurred while reading Log Anchor header information");
    static Message m_EW0010 = new Message('R', 'W', MessageType.ERROR, 10,
            "Error occurred while reading Log Anchor body");
    static Message m_EW0011 = new Message('R', 'W', MessageType.ERROR, 11,
            "Error occurred while validating Log Anchor - checksums do not match");
    static Message m_EW0012 = new Message('R', 'W', MessageType.ERROR, 12,
            "Error occurred while reading header record for Log File {0}");
    static Message m_EW0013 = new Message('R', 'W', MessageType.ERROR, 13,
            "Error occurred while opening Log File {0} - header is corrupted");
    static Message m_EW0014 = new Message('R', 'W', MessageType.ERROR, 14,
            "Unexpected error occurred while closing Log File");
    static Message m_EW0015 = new Message('R', 'W', MessageType.ERROR, 15,
            "Unexpected error occurred while closing Control File");
    static Message m_EW0016 = new Message('R', 'W', MessageType.ERROR, 16,
            "Log file is not open or has encountered errors");
    static Message m_EW0017 = new Message('R', 'W', MessageType.ERROR, 17,
            "Log file {0} has unexpected status {1}");
    static Message m_EW0018 = new Message('R', 'W', MessageType.ERROR, 18,
            "Unexpected error occurred");
    static Message m_EW0019 = new Message('R', 'W', MessageType.ERROR, 19,
            "Error occurred while attempting to archive Log File");
    static Message m_EW0020 = new Message(
            'R',
            'W',
            MessageType.ERROR,
            20,
            "Error occurred while processing archive request - expected request {0} but got {1}");
    static Message m_EW0021 = new Message('R', 'W', MessageType.ERROR, 21,
            "Error occurred while reading Log Record {0} - checksum mismatch");
    static Message m_EW0022 = new Message('R', 'W', MessageType.ERROR, 22,
            "Error occurred while reading Log Record {0} - invalid log index");
    static Message m_EW0023 = new Message('R', 'W', MessageType.ERROR, 23,
            "Error occurred while reading Log Record {0} - log header cannot be read");
    static Message m_EW0024 = new Message('R', 'W', MessageType.ERROR, 24,
            "Log Record {0} has invalid length {1} - possibly garbage");
    static Message m_EW0025 = new Message('R', 'W', MessageType.ERROR, 25,
            "Error occurred while reading Log Record {0} - read error");
    static Message m_EW0026 = new Message('R', 'W', MessageType.ERROR, 26,
            "Error occurred while flushing the Log");
    static Message m_EW0027 = new Message('R', 'W', MessageType.ERROR, 27,
            "Error occurred while archiving a Log File");
    static Message m_IW0028 = new Message('R', 'W', MessageType.INFO, 28,
            "Log Writer STARTED");
    static Message m_IW0029 = new Message('R', 'W', MessageType.INFO, 29,
            "Archive Cleaner STARTED");
    static Message m_IW0030 = new Message('R', 'W', MessageType.INFO, 30,
            "Log Writer STOPPED");
    static Message m_IW0031 = new Message('R', 'W', MessageType.INFO, 31,
            "Archive Cleaner STOPPED");
    static Message m_IW0032 = new Message('R', 'W', MessageType.INFO, 32,
            "Write Ahead Log Manager STOPPED");
    static Message m_IW0033 = new Message('R', 'W', MessageType.INFO, 33,
            "Log Archiver STARTED");
    static Message m_IW0034 = new Message('R', 'W', MessageType.INFO, 34,
            "Log Archiver STOPPED");
    static Message m_EW0035 = new Message('R', 'W', MessageType.ERROR, 35,
    		"Invalid log file (signature did not match)");
    static Message m_EW0036 = new Message('R', 'W', MessageType.ERROR, 36,
    		"Invalid log anchor (signature did not match)");

    static Message m_EW0037 = new Message('R', 'W', MessageType.ERROR, 37,
            "Inconsistent online log slots or archive sequence");

    static Message m_EW0038 = new Message('R', 'W', MessageType.ERROR, 38,
            "A log record must contain a nonempty prefix of the supplied data");
    static Message m_WW0039 = new Message('R', 'W', MessageType.WARN, 39,
            "Ignoring log.disableFlushRequests=true because page writes require a durable log");
    static Message m_EW0040 = new Message('R', 'W', MessageType.ERROR, 40,
            "Invalid log flush target {0}");
    static Message m_EW0041 = new Message('R', 'W', MessageType.ERROR, 41,
            "Log flush stopped at {0} before reaching {1}");
    static Message m_EW0042 = new Message('R', 'W', MessageType.ERROR, 42,
            "Interrupted waiting for log buffer capacity");

    /* (non-Javadoc)
     * @see org.simpledbm.rss.api.wal.LogManager#insert(byte[], int)
     */
    public final Lsn insert(byte[] data, int length) {
        assertIsOpen();
        // Validate before an invalid append can emit a file marker.
        if (data == null || length <= 0 || length > data.length) {
            throw new LogException(new MessageInstance(m_EW0038));
        }
        if (length > getMaxLogRecSize() - LOGREC_HEADER_SIZE) {
            exceptionHandler.errorThrow(getClass(), "insert",
                    new LogException(new MessageInstance(m_EW0001,
                            (long) length + LOGREC_HEADER_SIZE, getMaxLogRecSize())));
        }
        int reclen = calculateLogRecordSize(length);
        bufferLock.lock();
        try {
            awaitAppendCapacity();
            anchorLock.lock();
            try {
                Lsn nextLsn = advanceToNextRecord(anchor.currentLsn, reclen);
                if (nextLsn.getOffset() > getEofPos()) {
                    Lsn successor = advanceToNextFile(anchor.currentLsn);
                    // Add EOF record
                    // System.err.println("ADDING EOF AT " + anchor.currentLsn);
                    addToBuffer(anchor.currentLsn, new byte[1], 0,
                            physicalPredecessor);
                    physicalPredecessor = anchor.currentLsn;
                    anchor.currentLsn = successor;
                    nextLsn = advanceToNextRecord(anchor.currentLsn, reclen);
                }
                addToBuffer(anchor.currentLsn, data, length, physicalPredecessor);
                physicalPredecessor = anchor.currentLsn;
                anchor.maxLsn = anchor.currentLsn;
                anchor.currentLsn = nextLsn;
                return anchor.maxLsn;
            } finally {
                anchorLock.unlock();
            }
        } finally {
            bufferLock.unlock();
        }
    }

    /**
     * Called with bufferLock held. Admit at most one append before checking
     * again. A file marker and its successor can each need one new buffer,
     * so the live count cannot exceed max(1, threshold) + 2. The writer
     * keeps buffers on the list until their I/O completes.
     */
    private void awaitAppendCapacity() {
        assertIsOpen();
        while (logBuffers.size() > bufferFlushThreshold) {
            if (pressureFlush) {
                try {
                    buffersAvailable.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new LogException(new MessageInstance(m_EW0042), e);
                }
            } else {
                pressureFlush = true;
                bufferLock.unlock();
                try {
                    flush();
                } finally {
                    bufferLock.lock();
                    pressureFlush = false;
                    buffersAvailable.signalAll();
                }
                // Zero means flush before every insert. The current buffer
                // is never removed, and no other insert can bypass this flush.
                if (bufferFlushThreshold == 0) {
                    assertIsOpen();
                    return;
                }
            }
            // A wakeup or a successful force is not a reservation. Another
            // producer may already have consumed the released capacity.
            assertIsOpen();
        }
    }

    /* (non-Javadoc)
     * @see org.simpledbm.rss.api.wal.LogManager#flush(org.simpledbm.rss.api.wal.Lsn)
     */
    public final void flush(Lsn upto) {
        assertIsOpen();
        // Snapshot the published tail before waiting for any other flush.
        Lsn tail = anchor.maxLsn;
        if (upto == null) {
            upto = tail;
        } else if (!upto.isNull() && !upto.equals(tail)
                && (upto.compareTo(tail) > 0 || !isFlushTarget(upto))) {
            throw new LogException(new MessageInstance(m_EW0040, upto));
        }
        handleFlushRequest(new FlushRequest(upto));
    }

    private boolean isFlushTarget(Lsn target) {
        if (target.getIndex() < 1 || target.getOffset() < FIRST_LSN.getOffset()
                || target.getOffset() >= getEofPos() - LOGREC_HEADER_SIZE) {
            return false;
        }
        if (target.equals(anchor.durableLsn)) {
            return true;
        }
        bufferLock.lock();
        try {
            // Buffers are ordered and cover a contiguous suffix. Check exact
            // record boundaries wherever the in-memory index still exists.
            for (var it = logBuffers.descendingIterator(); it.hasNext();) {
                LogBuffer buf = it.next();
                if (!buf.records.isEmpty() && target.compareTo(buf.records.firstKey()) >= 0) {
                    LogRecordBuffer record = buf.find(target);
                    return record != null && record.getDataLength() != 0;
                }
            }
            // Older history may already have been discarded. A barrier only
            // guarantees coverage there, without opening an archive.
            return target.compareTo(anchor.durableLsn) <= 0;
        } finally {
            bufferLock.unlock();
        }
    }

    /* (non-Javadoc)
     * @see org.simpledbm.rss.api.wal.LogManager#flush()
     */
    public final void flush() {
        assertIsOpen();
        flush(null);
    }

    /* (non-Javadoc)
     * @see org.simpledbm.rss.api.wal.LogManager#getForwardScanningReader(org.simpledbm.rss.api.wal.Lsn)
     */
    public final LogReader getForwardScanningReader(Lsn startLsn) {
        return openScan(startLsn, true);
    }

    /* (non-Javadoc)
     * @see org.simpledbm.rss.api.wal.LogManager#getBackwardScanningReader(org.simpledbm.rss.api.wal.Lsn)
     */
    public final LogReader getBackwardScanningReader(Lsn startLsn) {
        return openScan(startLsn, false);
    }

    private LogReader openScan(Lsn start, boolean forward) {
        lifecycle.writeLock().lock();
        try {
            assertIsOpen();
            if (start == null) {
                start = forward ? FIRST_LSN : getMaxLsn();
            }
            Scan scan = new Scan(start, forward);
            if (!start.isNull()) {
                scans.add(scan);
            }
            return scan;
        } finally {
            lifecycle.writeLock().unlock();
        }
    }

    /* (non-Javadoc)
     * @see org.simpledbm.rss.api.wal.LogManager#start()
     */
    public final synchronized void start() {
        /*
         * Opens the Log. After opening the control files, and the log files, the
         * log is scanned in order to locate the End of Log. See {@link #scanToEof}
         * for details of why this is necessary.
         */
        if (started || stopped || errored) {
            exceptionHandler.errorThrow(getClass(), "start",
                    new LogException(new MessageInstance(m_EW0003)));
        }
        ArchiveRequest[] pending;
        try {
            openCtlFiles();
            pending = restoreArchiveQueue();
            // A caller reopening an existing log need not supply log.group.files.
            bufferFlushThreshold = configuredBufferLimit == AUTO_BUFFER_LIMIT
                    ? DEFAULT_BUFFERS_PER_FILE * anchor.n_LogFiles : configuredBufferLimit;
            openLogFiles();
            scanToEof();
        } catch (RuntimeException e) {
            closeLogFiles();
            closeCtlFiles();
            throw e;
        }
        setupBackgroundThreads();
        // Submit recovered work before allowing any new switches. Never
        // reset errored here: the worker may fail as soon as it starts.
        for (ArchiveRequest request : pending) {
            submitArchiveRequest(request);
        }
        started = true;
    }

    /* (non-Javadoc)
     * @see org.simpledbm.rss.api.wal.LogManager#shutdown()
     */
    public final synchronized void shutdown() {
        if (!started) {
            return;
        }
        stopped = true;
        flushService.cancel(false);
        archiveCleaner.cancel(false);

        // Cancellation alone does not join a cleaner already deleting a file.
        Lsn tail;
        lifecycle.writeLock().lock();
        try {
            scans.clear();
            // Include any insert that passed its admission check before stop.
            bufferLock.lock();
            try {
                buffersAvailable.signalAll();
                tail = anchor.maxLsn;
            } finally {
                bufferLock.unlock();
            }
        } finally {
            lifecycle.writeLock().unlock();
        }
        logger.info(getClass(), "shutdown", new MessageInstance(m_IW0031).toString());

        flushLock.lock();
        try {
            logger.info(getClass(), "shutdown", new MessageInstance(m_IW0030).toString());
            if (!errored) {
                // Only this private drain can start a flush after admission closes.
                handleFlushRequest_(new FlushRequest(tail));
            }
        } catch (RuntimeException e) {
            exceptions.add(e);
        } finally {
            flushLock.unlock();
        }

        // A final switch can enqueue work. Keep every handle live until the
        // executor has completed even if the caller is interrupted.
        archiveService.shutdown();
        boolean interrupted = false;
        while (!archiveService.isTerminated()) {
            try {
                archiveService.awaitTermination(60, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                if (!interrupted) {
                    exceptions.add(e);
                }
                interrupted = true;
            }
        }
        // A termination signal racing an interrupt can return normally with
        // the interrupt flag set. Clear it for close and restore it below.
        if (Thread.interrupted() && !interrupted) {
            exceptions.add(new InterruptedException("Interrupted during WAL shutdown"));
            interrupted = true;
        }
        logger.info(getClass(), "shutdown", new MessageInstance(m_IW0034).toString());
        closeLogFiles();
        closeCtlFiles();
        started = false;
        if (interrupted) {
            Thread.currentThread().interrupt();
        }
        logger.info(getClass(), "shutdown", new MessageInstance(m_IW0032).toString());
        if (!exceptions.isEmpty()) {
            LogException failure = new LogException(new MessageInstance(m_EW0004), exceptions.get(0));
            for (int i = 1; i < exceptions.size(); i++) {
                failure.addSuppressed(exceptions.get(i));
            }
            throw failure;
        }
        if (errored) {
            throw new LogException(new MessageInstance(m_EW0004));
        }
    }

    /* (non-Javadoc)
     * @see org.simpledbm.rss.api.wal.LogManager#getCheckpointLsn()
     */
    public final Lsn getCheckpointLsn() {
        anchorLock.lock();
        Lsn lsn = null;
        try {
            lsn = new Lsn(anchor.checkpointLsn);
        } finally {
            anchorLock.unlock();
        }
        return lsn;
    }

    /*
     * (non-Javadoc)
     * 
     * @see org.simpledbm.rss.api.wal.LogManager#getOldestInterestingLsn()
     */
    public final Lsn getOldestInterestingLsn() {
        anchorLock.lock();
        Lsn lsn = null;
        try {
            lsn = new Lsn(anchor.oldestInterestingLsn);
        } finally {
            anchorLock.unlock();
        }
        return lsn;
    }

    @Override
    public final void setCheckpointLsn(Lsn lsn, Lsn oldestInterestingLsn) {
        lifecycle.readLock().lock();
        try {
            assertIsOpen();
            registerCheckpoint(lsn, oldestInterestingLsn);
        } finally {
            lifecycle.readLock().unlock();
        }
    }

    private void registerCheckpoint(Lsn lsn, Lsn oldestInterestingLsn) {
        anchorWriteLock.lock();
        try {
            anchorLock.lock();
            try {
                // The transaction manager still holds its exclusive latch,
                // so the last insert is the checkpoint end record.
                pendingCheckpoint = new PendingCheckpoint(
                        java.util.Objects.requireNonNull(lsn),
                        java.util.Objects.requireNonNull(oldestInterestingLsn),
                        anchor.maxLsn);
            } finally {
                anchorLock.unlock();
            }
        } finally {
            anchorWriteLock.unlock();
        }
    }

    /**
     * Rebuild from the selected control copy before scanning can rewrite it.
     * The live range is a contiguous sequence of FULL slots followed by
     * CURRENT. An older switch can also have sealed or already archived
     * the outgoing file before assigning a successor.
     */
    private ArchiveRequest[] restoreArchiveQueue() {
        reusableSlots.clear();
        int current = anchor.currentLogFile;
        int count = anchor.n_LogFiles;
        if (count > MAX_LOG_FILES || current < 0 || current >= count
                || anchor.archivedLogIndex < 0 || anchor.currentLogIndex <= 0) {
            throw new LogException(new MessageInstance(m_EW0037));
        }
        int full = anchor.currentLogIndex - anchor.archivedLogIndex;
        if (anchor.fileStatus[current] == LOG_FILE_CURRENT) {
            full--;
        }
        if (full < 0 || full > count) {
            throw new LogException(new MessageInstance(m_EW0037));
        }
        ArchiveRequest[] pending = new ArchiveRequest[full];
        for (short slot = 0; slot < count; slot++) {
            int index = anchor.logIndexes[slot];
            int status = anchor.fileStatus[slot];
            if (status == LOG_FILE_UNUSED && index == 0
                    && (slot != current || full == 0)) {
                reusableSlots.addLast(slot);
            } else if (status == LOG_FILE_FULL && index > anchor.archivedLogIndex
                    && index <= anchor.archivedLogIndex + full
                    && (slot != current || index == anchor.currentLogIndex)) {
                int position = index - anchor.archivedLogIndex - 1;
                if (pending[position] != null) {
                    throw new LogException(new MessageInstance(m_EW0037));
                }
                pending[position] = new ArchiveRequest(slot, index);
            } else if (status != LOG_FILE_CURRENT || slot != current
                    || index != anchor.currentLogIndex) {
                throw new LogException(new MessageInstance(m_EW0037));
            }
        }
        for (ArchiveRequest request : pending) {
            if (request == null) {
                throw new LogException(new MessageInstance(m_EW0037));
            }
        }
        return pending;
    }

    private void setupBackgroundThreads() {
        flushService = platform.getScheduler().scheduleWithFixedDelay(
                Priority.SERVER_TASK, new LogWriter(this), logFlushInterval,
                logFlushInterval, TimeUnit.SECONDS);
        logger.info(this.getClass(), "setupBackgroundThreads",
                new MessageInstance(m_IW0028).toString());

        archiveCleaner = platform.getScheduler().scheduleWithFixedDelay(
                Priority.SERVER_TASK, new ArchiveCleaner(this),
                logFlushInterval, logFlushInterval, TimeUnit.SECONDS);
        logger.info(this.getClass(), "setupBackgroundThreads",
                new MessageInstance(m_IW0029).toString());
        
        archiveService = Executors.newSingleThreadExecutor();
        logger.info(this.getClass(), "setupBackgroundThreads",
                new MessageInstance(m_IW0033).toString());
        
    }

    /**
     * Determines the LSN of the first log record in the next log file.
     * 
     * @param lsn Current Lsn
     * @return New value of Lsn
     */
    Lsn advanceToNextFile(Lsn lsn) {
        return new Lsn(Math.incrementExact(lsn.getIndex()), FIRST_LSN.getOffset());
    }

    /**
     * Determines LSN of next log record in the same log file.
     * 
     * @param lsn Current Lsn
     * @param length Length of the Log Record
     * @return New value of Lsn
     */
    Lsn advanceToNextRecord(Lsn lsn, int length) {
        return new Lsn(lsn.getIndex(), lsn.getOffset() + length);
    }

    /**
     * Calculates the size of a log record including any header information.
     * 
     * @param dataLength Length of the data
     * @return Length of the LogRecord
     */
    static int calculateLogRecordSize(int dataLength) {
        return dataLength + LOGREC_HEADER_SIZE;
    }

    /**
     * Returns the last usable position in the log file, allowing for an EOF
     * record.
     * 
     * @return Position of the last usable position in the log file.
     */
    private int getEofPos() {
        return anchor.logFileSize - EOF_LOGREC_SIZE;
    }

    /**
     * Returns the maximum usable space in a log file, allowing for the log file
     * header and the EOF record.
     */
    private int getUsableLogSpace() {
        return anchor.logFileSize - LOGREC_HEADER_SIZE - LogFileHeader.SIZE;
    }

    /**
     * Determines the size of the largest log record that can be accommodated. It
     * must fit into the log buffer as well as a single log file.
     */
    private int getMaxLogRecSize() {
        int n1 = getUsableLogSpace();
        int n2 = logBufferSize;

        return n1 < n2 ? n1 : n2;
    }

    /**
     * Sets the names of the control files. The maximum number of Control Files
     * that can be used is defined in {@link #MAX_CTL_FILES}.
     */
    final void setCtlFiles(String files[]) {
        if (files.length > MAX_CTL_FILES) {
            exceptionHandler.errorThrow(getClass(), "setCtlFiles",
                    new LogException(new MessageInstance(m_EW0006,
                            files.length, MAX_CTL_FILES)));
        }
        for (int i = 0; i < files.length; i++) {
            anchor.ctlFiles[i] = new ByteString(files[i]);
        }
    }

    /**
     * Sets the paths for the Log Groups and the number of log files in each
     * group. A maximum of {@link #MAX_LOG_GROUPS} groups, and
     * {@link #MAX_LOG_FILES} files may be specified.
     */
    final void setLogFiles(String groupPaths[], short n_LogFiles) {
        int n_LogGroups = groupPaths.length;
        if (n_LogGroups > MAX_LOG_GROUPS) {
            exceptionHandler.errorThrow(getClass(), "setLogFiles",
                    new LogException(new MessageInstance(m_EW0007, n_LogGroups,
                            MAX_LOG_GROUPS)));
        }
        if (n_LogFiles > MAX_LOG_FILES) {
            exceptionHandler.errorThrow(getClass(), "setLogFiles",
                    new LogException(new MessageInstance(m_EW0008, n_LogFiles,
                            MAX_LOG_FILES)));
        }
        anchor.n_LogGroups = (short) n_LogGroups;
        anchor.n_LogFiles = n_LogFiles;
        for (int i = 0; i < anchor.n_LogGroups; i++) {
            anchor.groups[i] = new LogGroup(LOG_GROUP_IDS[i], groupPaths[i],
                    LOG_GROUP_OK, anchor.n_LogFiles);
        }
    }

    /**
     * Creates a LogAnchor and initializes it to default values. Defaults are to
     * use {@link #DEFAULT_LOG_GROUPS} groups containing
     * {@link #DEFAULT_LOG_FILES} log files, and {@link #DEFAULT_CTL_FILES}
     * mirrored control files.
     */
    private LogAnchor createDefaultLogAnchor() {
        int i;

        LogAnchor anchor = new LogAnchor();
        anchor.n_CtlFiles = DEFAULT_CTL_FILES;
        anchor.n_LogGroups = DEFAULT_LOG_GROUPS;
        anchor.n_LogFiles = DEFAULT_LOG_FILES;
        anchor.ctlFiles = new ByteString[MAX_CTL_FILES];
        for (i = 0; i < MAX_CTL_FILES; i++) {
            anchor.ctlFiles[i] = new ByteString("ctl." + Integer.toString(i));
        }
        anchor.groups = new LogGroup[MAX_LOG_GROUPS];
        for (i = 0; i < MAX_LOG_GROUPS; i++) {
            anchor.groups[i] = new LogGroup(LOG_GROUP_IDS[i],
                    DEFAULT_GROUP_PATH, LOG_GROUP_OK, anchor.n_LogFiles);
        }
        anchor.archivePath = new ByteString(DEFAULT_ARCHIVE_PATH);
        anchor.archiveMode = true;
        anchor.currentLogFile = 0;
        anchor.currentLogIndex = 1;
        anchor.archivedLogIndex = 0;
        anchor.currentLsn = FIRST_LSN;
        anchor.maxLsn = new Lsn();
        anchor.durableLsn = new Lsn();
        anchor.durableCurrentLsn = FIRST_LSN;
        anchor.fileStatus = new short[MAX_LOG_FILES];
        anchor.logIndexes = new int[MAX_LOG_FILES];
        for (i = 0; i < MAX_LOG_FILES; i++) {
            if (i != anchor.currentLogFile) {
                anchor.fileStatus[i] = LOG_FILE_UNUSED;
                anchor.logIndexes[i] = 0;
            } else {
                anchor.fileStatus[i] = LOG_FILE_CURRENT;
                anchor.logIndexes[i] = anchor.currentLogIndex;
            }
        }
        anchor.logBufferSize = DEFAULT_LOG_BUFFER_SIZE;
        anchor.logFileSize = DEFAULT_LOG_FILE_SIZE;
        // anchor.nextTrxId = 0;
        anchor.checkpointLsn = new Lsn();
        anchor.oldestInterestingLsn = new Lsn();
        anchor.logFlushInterval = DEFAULT_FLUSH_INTERVAL_SECONDS;
        anchor.maxBuffers = DEFAULT_BUFFERS_PER_FILE * anchor.n_LogFiles;

        return anchor;
    }

    /**
     * Creates a default LogImpl.
     *
     * @param disableExplicitFlushRequests legacy option, ignored to preserve WAL ordering
     */
    public LogManagerImpl(PlatformObjects po,
            StorageContainerFactory storageFactory, int logBufferSize,
            int maxBuffers, int logFlushInterval,
            boolean disableExplicitFlushRequests) {

        this.logger = po.getLogger();
        this.exceptionHandler = po.getExceptionHandler();
        this.platform = po.getPlatform();

        this.logBufferSize = logBufferSize;
        this.configuredBufferLimit = maxBuffers;
        this.logFlushInterval = logFlushInterval;
        if (disableExplicitFlushRequests) {
            logger.warn(getClass(), "LogManagerImpl", new MessageInstance(m_WW0039).toString());
        }

        archiveLock = new ReentrantLock();
        flushLock = new ReentrantLock();
        anchorLock = new ReentrantLock();
        slotAvailable = anchorLock.newCondition();
        bufferLock = new ReentrantLock();
        buffersAvailable = bufferLock.newCondition();
        anchorWriteLock = new ReentrantLock();
        readLocks = new ReentrantLock[MAX_LOG_FILES];
        for (int i = 0; i < MAX_LOG_FILES; i++) {
            readLocks[i] = new ReentrantLock();
        }

        anchor = createDefaultLogAnchor();

        files = new StorageContainer[MAX_LOG_GROUPS][MAX_LOG_FILES];
        ctlFiles = new StorageContainer[MAX_CTL_FILES];
        logBuffers = new LinkedList<LogBuffer>();
        currentBuffer = new LogBuffer(logBufferSize);
        logBuffers.add(currentBuffer);

        this.storageFactory = storageFactory;

        errored = false;
        started = false;
    }

    /**
     * Reads a LogAnchor from permanent storage. The format of a LogAnchor is as
     * follows:
     * 
     * <pre>
     *   int - length
     *   long - checksum
     *   byte[length] - data
     * </pre>
     * 
     * <p>
     * The checksum is validated to ensure that the LogAnchor is valid and has
     * not been corrupted.
     */
    private LogAnchor readLogAnchor(StorageContainer container) {
        int n;
        long checksum;
        byte bufh[] = new byte[TypeSize.INTEGER + TypeSize.LONG];
        long position = 0;
        if (container.read(position, bufh, 0, bufh.length) != bufh.length) {
            exceptionHandler.errorThrow(getClass(), "readLogAnchor",
                    new LogException(new MessageInstance(m_EW0009)));
        }
        position += bufh.length;
        ByteBuffer bh = ByteBuffer.wrap(bufh);
        n = bh.getInt();
        checksum = bh.getLong();
        byte bufb[] = new byte[n];
        if (container.read(position, bufb, 0, n) != n) {
            exceptionHandler.errorThrow(getClass(), "readLogAnchor",
                    new LogException(new MessageInstance(m_EW0010)));
        }
        long newChecksum = ChecksumCalculator.compute(bufb, 0, n);
        if (newChecksum != checksum) {
            exceptionHandler.errorThrow(getClass(), "readLogAnchor",
                    new LogException(new MessageInstance(m_EW0011)));
        }
        ByteBuffer bb = ByteBuffer.wrap(bufb);
        LogAnchor anchor = new LogAnchor(bb);
        return anchor;
    }

    /**
     * Creates a new Log Control file.
     */
    private void createLogAnchor(String filename) {
        if (logger.isDebugEnabled()) {
            logger.debug(getClass(), "createLogAnchor",
                    "SIMPLEDBM-DEBUG: Creating log control file " + filename);
        }
        StorageContainer file = null;
        try {
            file = storageFactory.create(filename);
            int n = anchor.getStoredLength();
            ByteBuffer bb = ByteBuffer.allocate(n);
            anchor.store(bb);
            bb.flip();
            updateLogAnchor(file, bb);
        } finally {
            if (file != null) {
                file.close();
            }
        }
    }

    /**
     * Create all the Log Control files.
     */
    private void createLogAnchors() {
        int i;
        for (i = 0; i < anchor.n_CtlFiles; i++) {
            createLogAnchor(anchor.ctlFiles[i].toString());
        }
    }

    /**
     * Write a Log Control block to permanent storage. See
     * {@link #readLogAnchor} for information about file format of Log Control
     * file.
     */
    private void updateLogAnchor(StorageContainer container, ByteBuffer bb) {
        long checksum = ChecksumCalculator.compute(bb.array(), 0, bb.limit());
        // A synchronous store can persist each write independently. Submit
        // the checksum and the bytes it covers together, including when
        // the archive worker updates a control copy in the background.
        ByteBuffer image = ByteBuffer.allocate(TypeSize.INTEGER + TypeSize.LONG + bb.limit());
        image.putInt(bb.limit());
        image.putLong(checksum);
        image.put(bb.array(), 0, bb.limit());
        container.write(0, image.array(), 0, image.position());
        container.flush();
    }

    /**
     * Update all copies of the LogAnchor.
     */
    private void updateLogAnchors(ByteBuffer bb) {
        int i;
        for (i = 0; i < anchor.n_CtlFiles; i++) {
            updateLogAnchor(ctlFiles[i], bb);
        }
    }

    /**
     * Creates a Log File, autoextending it to its maximum length. The file
     * header is initialized, and the rest of the file is set to Null bytes.
     */
    private void createLogFile(String filename, LogFileHeader header) {

        if (logger.isDebugEnabled()) {
            logger.debug(getClass(), "createLogFile",
                    "SIMPLEDBM-DEBUG: Creating log file " + filename);
        }

        StorageContainer file = null;
        int buflen = 8192;
        int len = anchor.logFileSize;
        if (len < buflen) {
            buflen = len;
        }
        byte buf[] = new byte[buflen];

        try {
            file = storageFactory.create(filename);

            int written = 0;
            boolean needToWriteHeader = true;

            while (written < len) {
                int left = len - written;
                int n;

                if (needToWriteHeader) {
                    ByteBuffer bb = ByteBuffer.wrap(buf, 0, LogFileHeader.SIZE);
                    header.store(bb);
                }

                if (left > buf.length)
                    n = buf.length;
                else
                    n = left;
                file.write(written, buf, 0, n);
                written += n;
                if (needToWriteHeader) {
                    needToWriteHeader = false;
                    buf = new byte[buflen];
                }
            }
            file.flush();
        } finally {
            if (file != null) {
                file.close();
            }
        }
    }

    /**
     * Creates all the log files.
     * 
     * @see #createLogFile(String, LogFileHeader)
     */
    private void createLogFiles() {
        int i, j;
        for (i = 0; i < anchor.n_LogGroups; i++) {
            for (j = 0; j < anchor.n_LogFiles; j++) {
                LogFileHeader header = new LogFileHeader(LOG_GROUP_IDS[i],
                        anchor.logIndexes[j]);
                createLogFile(anchor.groups[i].files[j].toString(), header);
            }
        }
    }

    /**
     * Only the flush writer owns this reserved slot. Until publication
     * all control copies still describe it as unused. Clear the length
     * and identity of the first record so a reused file starts empty.
     */
    private void prepareLogFiles(short slot, int index) {
        ByteBuffer bb = ByteBuffer.allocate(LogFileHeader.SIZE + TypeSize.INTEGER + Lsn.SIZE);
        for (int i = 0; i < anchor.n_LogGroups; i++) {
            bb.clear();
            new LogFileHeader(anchor.groups[i].id, index).store(bb);
            bb.putInt(0).putLong(0);
            files[i][slot].write(0, bb.array(), 0, bb.position());
            files[i][slot].flush();
        }
    }

    /**
     * Creates and initializes a Log. Existing Log Files will be over-written.
     */
    final synchronized void create() {
        createLogFiles();
        createLogAnchors();
    }

    /**
     * Opens an already existing Log File.
     */
    private void openLogFile(int groupno, int fileno) {
        byte[] bufh = new byte[LogFileHeader.SIZE];
        files[groupno][fileno] = storageFactory
                .open(anchor.groups[groupno].files[fileno].toString());
        if (anchor.fileStatus[fileno] != LOG_FILE_UNUSED) {
            if (files[groupno][fileno].read(0, bufh, 0, bufh.length) != bufh.length) {
                exceptionHandler.errorThrow(getClass(),
                        "openLogFile", new LogException(new MessageInstance(
                                m_EW0012, anchor.groups[groupno].files[fileno]
                                        .toString())));
            }
            ByteBuffer bh = ByteBuffer.wrap(bufh);
            LogFileHeader fh = new LogFileHeader(bh);
            if (fh.id != LOG_GROUP_IDS[groupno]
                    || fh.index != anchor.logIndexes[fileno]) {
                exceptionHandler.errorThrow(getClass(),
                        "openLogFile", new LogException(new MessageInstance(
                                m_EW0013, anchor.groups[groupno].files[fileno]
                                        .toString())));
            }
        }
    }

    /**
     * Opens all the log files.
     */
    private void openLogFiles() {
        int i, j;
        for (i = 0; i < anchor.n_LogGroups; i++) {
            for (j = 0; j < anchor.n_LogFiles; j++) {
                openLogFile(i, j);
            }
        }
    }

    /**
     * Closes all the Log files.
     */
    private void closeLogFiles() {
        int i, j;
        for (i = 0; i < anchor.n_LogGroups; i++) {
            for (j = 0; j < anchor.n_LogFiles; j++) {
                if (files[i][j] != null) {
                    try {
                        files[i][j].close();
                    } catch (Exception e) {
                        if (stopped) {
                            exceptions.add(e);
                        }
                        logger.error(getClass(), "closeLogFiles",
                                new MessageInstance(m_EW0014).toString(), e);
                    }
                    files[i][j] = null;
                }
            }
        }
    }

    /**
     * Opens all the Control files.
     * <p>
     * TODO: validate the contents of each control file.
     */
    private void openCtlFiles() {
        for (int i = 0; i < anchor.n_CtlFiles; i++) {
            ctlFiles[i] = storageFactory.open(anchor.ctlFiles[i].toString());
        }
        anchor = readLogAnchor(ctlFiles[0]);
        anchor.maxLsn = anchor.durableLsn;
        anchor.currentLsn = anchor.durableCurrentLsn;
    }

    /**
     * Close all the Control files.
     */
    private void closeCtlFiles() {
        for (int i = 0; i < anchor.n_CtlFiles; i++) {
            if (ctlFiles[i] != null) {
                try {
                    ctlFiles[i].close();
                } catch (Exception e) {
                    if (stopped) {
                        exceptions.add(e);
                    }
                    logger.error(getClass(), "closeCtlFiles",
                            new MessageInstance(m_EW0015).toString(), e);
                }
                ctlFiles[i] = null;
            }
        }
    }

    /**
     * Includes buffers still owned by the writer.
     */
    final int getLogBufferCount() {
        bufferLock.lock();
        try {
            return logBuffers.size();
        } finally {
            bufferLock.unlock();
        }
    }

    public final int getLogBufferSize() {
        return logBufferSize;
    }

    public final void setLogFileSize(int fileSize) {
        anchor.logFileSize = fileSize;
    }

    public final void setArchivePath(String path) {
        anchor.archivePath = new ByteString(path);
    }

    public final void setArchiveMode(boolean mode) {
        anchor.archiveMode = mode;
    }

    public final Lsn getMaxLsn() {
        return anchor.maxLsn;
    }

    public final Lsn getDurableLsn() {
        return anchor.durableLsn;
    }

    private void assertIsOpen() {
        if (stopped) {
            throw new LogException(new MessageInstance(m_EW0016));
        }
        assertHealthy();
    }

    // An admitted writer, including the shutdown drain, can still switch
    // files and publish a checkpoint after the admission cutoff.
    private void assertHealthy() {
        if (!started || errored) {
            exceptionHandler.errorThrow(getClass(), "assertIsOpen",
                    new LogException(new MessageInstance(m_EW0016)));
        }
    }

    /**
     * Inserts a log record into the log buffers. If there is not enough space
     * in the current log buffer, a new buffer is allocated.
     */
    private void addToBuffer(Lsn lsn, byte[] data, int length, Lsn prevLsn) {
        int reclen = calculateLogRecordSize(length);
        if (currentBuffer.getRemaining() < reclen) {
            // System.err.println("CURRENT BUFFER " + currentBuffer + " IS FULL");
            currentBuffer = new LogBuffer(logBufferSize);
            logBuffers.add(currentBuffer);
        }
        currentBuffer.insert(lsn, data, length, prevLsn);
    }

    /**
     * Enqueues a request for archiving a log file. The request is passed on to
     * the archive thread.
     */
    private void submitArchiveRequest(ArchiveRequest req) {
        archiveService.submit(new ArchiveRequestHandler(this, req));
    }

    /**
     * Switches the current log file. At any point in time, one of the log files
     * within a group is marked as active. Log writes occur to the active log
     * file. When an active log file becomes full, its status is changed to
     * {@link #LOG_FILE_FULL} and the next available log file is marked as
     * current. If there isn't an available log file, then the caller must wait
     * until the archive thread has freed up a log file.
     */
    private void logSwitch() {
        ArchiveRequest outgoing = null;
        short next;
        int index;
        anchorLock.lock();
        try {
            short current = anchor.currentLogFile;
            if (anchor.fileStatus[current] == LOG_FILE_CURRENT) {
                outgoing = new ArchiveRequest(current, anchor.currentLogIndex);
                // A one-slot log must archive its only copy before reuse.
                if (anchor.n_LogFiles == 1) {
                    anchor.fileStatus[current] = LOG_FILE_FULL;
                    submitArchiveRequest(outgoing);
                    outgoing = null;
                }
            }
            // A sealed outgoing slot recovered at startup is already queued.
            while (reusableSlots.isEmpty() && !errored) {
                try {
                    slotAvailable.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new LogException(new MessageInstance(m_EW0018), e);
                }
            }
            assertHealthy();
            index = Math.incrementExact(anchor.currentLogIndex);
            next = reusableSlots.removeFirst();
            assert anchor.fileStatus[next] == LOG_FILE_UNUSED;
        } finally {
            anchorLock.unlock();
        }

        // Other control writers can still publish the old mapping here.
        prepareLogFiles(next, index);
        anchorWriteLock.lock();
        try {
            assertHealthy();
            ByteBuffer bb;
            anchorLock.lock();
            try {
                bb = ByteBuffer.allocate(anchor.getStoredLength());
                anchor.store(bb, next, index, null);
                bb.flip();
            } finally {
                anchorLock.unlock();
            }
            updateLogAnchors(bb);

            // Install just the mapping. Appends may have advanced the
            // in-memory end of log during the control writes.
            anchorLock.lock();
            try {
                if (outgoing != null) {
                    anchor.fileStatus[outgoing.fileno] = LOG_FILE_FULL;
                }
                anchor.fileStatus[next] = LOG_FILE_CURRENT;
                anchor.logIndexes[next] = index;
                anchor.currentLogFile = next;
                anchor.currentLogIndex = index;
            } finally {
                anchorLock.unlock();
            }
        } catch (RuntimeException e) {
            // Prevent a queued archiver from overwriting a partial switch.
            errored = true;
            throw e;
        } finally {
            anchorWriteLock.unlock();
        }
        if (outgoing != null) {
            submitArchiveRequest(outgoing);
        }
    }

    /**
     * Update the Log Control files.
     */
    private void writeLogAnchor() {
        int n = anchor.getStoredLength();
        ByteBuffer bb = ByteBuffer.allocate(n);
        anchor.store(bb);
        bb.flip();
        updateLogAnchors(bb);
    }

    /**
     * Performs a log write. For efficiency, a single log write will write out
     * as many log records as possible. If the log file is not the current one,
     * then a log switch is performed.
     */
    private void doLogWrite(LogWriteRequest req) {

        if (req.logIndex != anchor.currentLogIndex) {
            try {
                logSwitch();
            } catch (RuntimeException e) {
                // The in-memory mapping may already have changed. A retry
                // must not bypass a failed control update or header reset.
                errored = true;
                throw e;
            }
        }

        assert anchor.currentLogIndex == req.logIndex;

        int f = anchor.currentLogFile;
        for (int g = 0; g < anchor.n_LogGroups; g++) {
            files[g][f].write(req.offset, req.buffer.buffer, req.startPosition,
                    req.length);
        }
        for (int g = 0; g < anchor.n_LogGroups; g++) {
            files[g][f].flush();
        }

        // A buffer may span several files. Record progress before switching
        // so a failed successor force cannot replay an archived file on retry.
        anchorLock.lock();
        try {
            // The physical cursor also covers an end marker. Only a
            // caller's record can advance the published durable LSN.
            anchor.durableCurrentLsn = new Lsn(req.logIndex, (int) (req.offset + req.length));
            if (req.lastDataLsn != null) {
                anchor.durableLsn = req.lastDataLsn;
            }
        } finally {
            anchorLock.unlock();
        }
    }

    /**
     * Process a log flush request. Ensures that only one flush can be active at
     * any time. Most of the work is done in
     * {@link #handleFlushRequest_(FlushRequest)}.
     */
    private void handleFlushRequest(FlushRequest req) {
        flushLock.lock();
        try {
            // A preceding flush may have failed while we waited.
            assertIsOpen();
            handleFlushRequest_(req);
        } finally {
            flushLock.unlock();
        }
    }

    /**
     * Handles log flush requests. The process starts with the oldest log
     * buffer, and then moves progressively forward until the stop condition is
     * satisfied. To make log writes efficient, the log records in a buffer are
     * examined and grouped by log files. A single flush request per file is
     * created. The writes are then handed over to {@link #doLogWrite}. The
     * grouping does not span log buffers.
     * <p>
     * If the log buffer being processed is not the current one, then it is
     * freed after all records contained in it have been written out.
     * <p>
     * Publish a pending checkpoint only when its end record is durable.
     * An ordinary flush need not update the control files. After a crash,
     * these files may not
     * correctly point to the real end of log. To overcome this problem, at
     * restart the Log is scanned from the point recorded in the control file,
     * and the real end of the Log is located. This is a good compromise because
     * it removes the need to update the control files at every flush.
     *
     * @see #doLogWrite(LogWriteRequest)
     * @see #handleFlushRequest(FlushRequest)
     * @see #scanToEof()
     */
    private void handleFlushRequest_(FlushRequest req) {

        LinkedList<LogWriteRequest> iorequests = new LinkedList<LogWriteRequest>();
        boolean done = false;

        while (!done) {

            boolean deleteBuffer = false;
            LogBuffer buf = null;
            LogWriteRequest currentRequest = null;

            bufferLock.lock();
            try {
                anchorLock.lock();
                try {
                    // Get the oldest log buffer
                    buf = logBuffers.getFirst();
                    if (logger.isDebugEnabled()) {
                        logger.debug(getClass(),
                                "handleFlushRequest_",
                                "SIMPLEDBM-DEBUG: Flushing Log Buffer " + buf);
                    }
                    // Did we flush all available records?
                    boolean flushedAllRecs = true;
                    // The physical cursor is the next byte after the forced
                    // prefix, including any end marker. Include an exact match.
                    for (LogRecordBuffer rec : buf.records.tailMap(
                            anchor.durableCurrentLsn, true).values()) {
                        if (rec.getLsn().compareTo(req.upto) > 0) {
                            // System.err.println("BREAKING FLUSH AS REACHED TARGET LSN=" + req.upto);
                            // we haven't finished with the buffer yet!!
                            flushedAllRecs = false;
                            done = true;
                            break;
                        }
                        // System.err.println("FLUSHING LSN=" + rec.getLsn());
                        if (currentRequest == null
                                || currentRequest.logIndex != rec.getLsn()
                                        .getIndex()) {
                            // Either this is the first log record or the log
                            // file has changed
                            currentRequest = createFlushIORequest(buf, rec);
                            iorequests.add(currentRequest);
                        } else {
                            // Same log file
                            currentRequest.length += rec.getLength();
                        }
                        if (rec.getDataLength() != 0) {
                            currentRequest.lastDataLsn = rec.getLsn();
                        }
                    }
                    if (flushedAllRecs) {
                        if (buf != currentBuffer) {
                            // This buffer can be deleted after we are done with it.
                            deleteBuffer = true;
                        }
                    }
                    if (buf == currentBuffer) {
                        // we have no more buffers to flush
                        done = true;
                    }
                } finally {
                    anchorLock.unlock();
                }
            } finally {
                bufferLock.unlock();
            }

            for (LogWriteRequest ioreq : iorequests) {
                doLogWrite(ioreq);
            }
            iorequests.clear();
            if (deleteBuffer) {
                bufferLock.lock();
                try {
                    assert buf.records.lastKey().compareTo(anchor.durableCurrentLsn) < 0;
                    logBuffers.remove(buf);
                    buffersAvailable.signalAll();
                } finally {
                    bufferLock.unlock();
                }
            }
        }

        if (anchor.durableLsn.compareTo(req.upto) < 0) {
            throw new LogException(new MessageInstance(m_EW0041, anchor.durableLsn, req.upto));
        }
        if (pendingCheckpoint != null) {
            publishCheckpoint();
        }
    }

    private void publishCheckpoint() {
        anchorWriteLock.lock();
        try {
            assertHealthy();
            PendingCheckpoint checkpoint = pendingCheckpoint;
            ByteBuffer bb;
            anchorLock.lock();
            try {
                if (anchor.durableLsn.compareTo(checkpoint.through()) < 0) {
                    return;
                }
                bb = ByteBuffer.allocate(anchor.getStoredLength());
                anchor.store(bb, anchor.currentLogFile, anchor.currentLogIndex, checkpoint);
                bb.flip();
            } finally {
                anchorLock.unlock();
            }
            // Keep the previous recovery range visible to the cleaner until
            // every control copy has been forced. On failure a flush can retry.
            updateLogAnchors(bb);
            anchorLock.lock();
            try {
                anchor.checkpointLsn = checkpoint.begin();
                anchor.oldestInterestingLsn = checkpoint.oldest();
                pendingCheckpoint = null;
            } finally {
                anchorLock.unlock();
            }
        } finally {
            anchorWriteLock.unlock();
        }
    }

    /**
     * Creates a new flush request, the start position of the request is set to
     * the start position of the log record.
     */
    private LogWriteRequest createFlushIORequest(LogBuffer buf,
            LogRecordBuffer rec) {
        LogWriteRequest currentRequest = new LogWriteRequest();
        currentRequest.buffer = buf;
        currentRequest.length = rec.getLength();
        currentRequest.startPosition = rec.getPosition();
        currentRequest.logIndex = rec.getLsn().getIndex();
        currentRequest.offset = rec.getLsn().getOffset();
        return currentRequest;
    }

    /**
     * Archives a specified log file, by copying it to a new archive log file.
     * The archive log file is named in a way that allows it to be located by
     * the logIndex. The archive file is created in the archive path.
     */
    private void archiveLogFile(int f) {
        String name = null;
        anchorLock.lock();
        try {
            name = anchor.archivePath.toString() + "/" + anchor.logIndexes[f]
                    + ".log";
        } finally {
            anchorLock.unlock();
        }
        StorageContainer archive = null;
        try {
            archive = storageFactory.create(name);
            byte buf[] = new byte[8192];
            long position = 0;
            int n = files[0][f].read(position, buf, 0, buf.length);
            while (n > 0) {
                archive.write(position, buf, 0, n);
                position += n;
                n = files[0][f].read(position, buf, 0, buf.length);
            }
            if (position != anchor.logFileSize) {
                exceptionHandler.errorThrow(getClass(),
                        "archiveLogFile", new LogException(new MessageInstance(
                                m_EW0019)));
            }
            archive.flush();
        } finally {
            if (archive != null) {
                archive.close();
            }
        }
        // validateLogFile(anchor.logIndexes[f], name);
    }

    /**
     * Process the next archive log file request, ensuring that only one archive
     * can run at any time. All of the real work is done in
     * {@link #handleNextArchiveRequest_}.
     * 
     * @see #handleNextArchiveRequest_(ArchiveRequest)
     */
    void handleNextArchiveRequest(ArchiveRequest request) {
        archiveLock.lock();
        try {
            // Only this worker advances the contiguous archive boundary.
            if (request.logIndex != anchor.archivedLogIndex + 1) {
                throw new LogException(new MessageInstance(m_EW0020,
                        anchor.archivedLogIndex + 1, request.logIndex));
            }
            handleNextArchiveRequest_(request);
        } finally {
            archiveLock.unlock();
        }
    }

    /**
     * Handles an Archive Log file request. The specified log file is archived,
     * and its status updated in the control file. Note the use of
     * {@link #readLocks} to prevent a reader from conflicting with the change
     * in the log file status.
     * <p>
     * After archiving the log file, the control file is updated.
     */
    private void handleNextArchiveRequest_(ArchiveRequest request) {

        archiveLogFile(request.fileno);
        anchorWriteLock.lock();
        try {
            if (errored) {
                return;
            }
            ByteBuffer bb;
            readLocks[request.fileno].lock();
            try {
                anchorLock.lock();
                try {
                    assert anchor.fileStatus[request.fileno] == LOG_FILE_FULL;
                    anchor.archivedLogIndex = request.logIndex;
                    anchor.fileStatus[request.fileno] = LOG_FILE_UNUSED;
                    anchor.logIndexes[request.fileno] = 0;
                    bb = ByteBuffer.allocate(anchor.getStoredLength());
                    anchor.store(bb);
                    bb.flip();
                } finally {
                    anchorLock.unlock();
                }
            } finally {
                readLocks[request.fileno].unlock();
            }
            updateLogAnchors(bb);
        } catch (RuntimeException e) {
            // Stop queued control writers before releasing anchorWriteLock.
            // The worker signals slot waiters after dropping this lock.
            errored = true;
            throw e;
        } finally {
            anchorWriteLock.unlock();
        }
        /*
         * Inform the log flush thread that a log file is now available.
         */
        anchorLock.lock();
        try {
            reusableSlots.addLast(request.fileno);
            slotAvailable.signal();
        } finally {
            anchorLock.unlock();
        }
    }

    /**
     * Parse a ByteBuffer and recreate the LogRecord that was stored in it. The
     * LogRecord is validated in two ways - its Lsn must match the desired Lsn,
     * and it must have a valid checksum. The Lsn match ensures that the system
     * does not get confused by a valid but unexpected log record - for example,
     * an old record in a log file.
     * 
     * @param readLsn Lsn of the record being parsed
     * @param bb Data stream
     * @see #LOGREC_HEADER_SIZE
     */
    private LogRecordImpl doRead(Lsn readLsn, ByteBuffer bb) {
        int offset = bb.position();
        int length = bb.getInt();
        int dataLength = length - LOGREC_HEADER_SIZE;
        LogRecordImpl logrec = new LogRecordImpl(dataLength);
        Lsn lsn = new Lsn(bb);
        logrec.lsn = lsn;
        Lsn prevLsn = new Lsn(bb);
        logrec.prevLsn = prevLsn;
        if (dataLength > 0) {
            bb.get(logrec.data, 0, dataLength);
        }
        /**
         * We cannot use bb.arrayOffset() as offset because it returns 0! This
         * is true in JDK 5.0.
         */
        long ck = ChecksumCalculator.compute(bb.array(), offset, bb.position()
                - offset);
        long checksum = bb.getLong();
        if (!lsn.equals(readLsn) || checksum != ck) {
            //            exceptionHandler.errorThrow(getClass(), "doRead",
            //            	new LogException(mcat.getMessage("EW0021", readLsn)));
            throw new LogException(new MessageInstance(m_EW0021, readLsn));
        }
        return logrec;
    }

    public final LogRecordImpl read(Lsn lsn) {
        lifecycle.readLock().lock();
        try {
            assertIsOpen();
            return doRead(lsn);
        } finally {
            lifecycle.readLock().unlock();
        }
    }

    private byte[] readLogRecordData(StorageContainer container, Lsn lsn,
            boolean probeTail) {
        // Check identity before trusting the length. A reused slot can
        // contain arbitrary fragments of the previous file past its tail.
        byte[] header = new byte[TypeSize.INTEGER + Lsn.SIZE];
        int n = container.read(lsn.getOffset(), header, 0, header.length);
        if (probeTail && n < header.length && lsn.getOffset() > FIRST_LSN.getOffset()) {
            // Older files were allocated to the buffer size. A record can
            // end at physical EOF or leave a few padding bytes. Confirm EOF
            // before treating a short read of zeros as padding.
            if (n == -1) {
                return null;
            }
            if (n > 0 && Arrays.equals(header, new byte[header.length])
                    && container.read((long) lsn.getOffset() + n, header, n, 1) == -1) {
                return null;
            }
        }
        if (n != header.length) {
            throw new LogException(new MessageInstance(m_EW0023, lsn));
        }
        ByteBuffer bb = ByteBuffer.wrap(header);
        int length = bb.getInt();
        int index = bb.getInt();
        int offset = bb.getInt();
        if (probeTail && length == 0 && index == 0 && offset == 0) {
            return null;
        }
        boolean legacyFirst = false;
        if (probeTail && anchor.archivedLogIndex > 0 && index != lsn.getIndex()) {
            if (lsn.getOffset() != FIRST_LSN.getOffset()) {
                // A shorter file can end anywhere inside an old payload.
                return null;
            }
            // Older version 1 writers reset only the file header. At the
            // first offset, stale bytes must still form a complete record
            // from an archived file. Validate it before accepting empty EOF.
            legacyFirst = index > 0 && index <= anchor.archivedLogIndex
                    && offset == lsn.getOffset() && length > LOGREC_HEADER_SIZE;
        }
        if (!legacyFirst && (index != lsn.getIndex() || offset != lsn.getOffset())) {
            throw new LogException(new MessageInstance(m_EW0021, lsn));
        }
        // The file defines the read limit, even when the current append
        // buffer is smaller than the one used to write this record.
        int limit = length == EOF_LOGREC_SIZE ? anchor.logFileSize : getEofPos();
        if (length < LOGREC_HEADER_SIZE || length > limit - lsn.getOffset()) {
            throw new LogException(new MessageInstance(m_EW0024, lsn, length));
        }
        byte[] bytes = Arrays.copyOf(header, length);
        n = container.read((long) lsn.getOffset() + header.length, bytes,
                header.length, length - header.length);
        if (n != length - header.length) {
            throw new LogException(new MessageInstance(m_EW0025, lsn));
        }
        if (legacyFirst) {
            doRead(new Lsn(index, offset), ByteBuffer.wrap(bytes));
            return null;
        }
        return bytes;
    }

    /**
     * Reads the specified LogRecord, from log buffers if possible, otherwise
     * from disk. Handles the situation where a log record has been archived. To
     * avoid a conflict between an attempt to read a log record, and the
     * underlying log file being archived, locking is used. Before reading from
     * a log file, it is locked to ensure that the archive thread cannot change
     * the log file status while it is being accessed by the reader.
     * <p>
     * Must not check the maxlsn or other anchor fields, because this may be
     * called from scanToEof().
     * 
     * @param lsn Lsn of the LogRecord to be read
     */
    final LogRecordImpl doRead(Lsn lsn) {

        /*
         * First check the log buffers.
         */
        bufferLock.lock();
        try {
            for (LogBuffer buf : logBuffers) {
                LogRecordBuffer rec = buf.find(lsn);
                if (rec != null) {
                    ByteBuffer bb = ByteBuffer.wrap(buf.buffer, rec
                            .getPosition(), rec.getLength());
                    return doRead(lsn, bb);
                }
            }
        } finally {
            bufferLock.unlock();
        }

        /*
         * LogRecord is not in the buffers, it could be in the current log files
         * or in archived log files.
         */
        while (true) {
            boolean archived = false;
            StorageContainer container = null;
            boolean readlocked = false;
            int fileno = -1;

            try {
                anchorLock.lock();
                try {
                    if (anchor.archivedLogIndex > 0
                            && lsn.getIndex() <= anchor.archivedLogIndex) {
                        /*
                         * The LogRecord is in archived log files.
                         */
                        archived = true;
                    } else {
                        /*
                         * The LogRecord is in one of the current log files.
                         */
                        fileno = -1;
                        for (int i = 0; i < anchor.n_LogFiles; i++) {
                            if (lsn.getIndex() == anchor.logIndexes[i]) {
                                fileno = i;
                            }
                        }
                        if (fileno == -1) {
                            exceptionHandler
                                    .errorThrow(getClass(), "doRead",
                                            new LogException(
                                                    new MessageInstance(
                                                            m_EW0022, lsn)));
                        }
                        /*
                         * Try to obtain a read lock on the file without
                         * waiting, because the order of locking here is
                         * opposite to that in handleNextArchiveRequest_()
                         */
                        if (readLocks[fileno].tryLock()) {
                            container = files[0][fileno];
                            readlocked = true;
                        } else {
                            /*
                             * Log file is being archived, and we could not
                             * obtain a lock on the file, so we need to retry.
                             */
                            continue;
                        }
                    }
                } finally {
                    anchorLock.unlock();
                }

                if (archived) {
                    String name = anchor.archivePath.toString() + "/"
                            + lsn.getIndex() + ".log";
                    /*
                     * TODO: We need to cache files and avoid opening and
                     * closing them repeatedly.
                     */
                    try {
                        container = storageFactory.open(name);
                    } catch (RuntimeException e) {
                        // Expired history is a read failure, never normal EOF.
                        throw new LogException(new MessageInstance(m_EW0025, lsn), e);
                    }
                }
                byte[] bytes = readLogRecordData(container, lsn, false);
                ByteBuffer bb = ByteBuffer.wrap(bytes);
                return doRead(lsn, bb);
            } finally {
                if (!archived) {
                    /*
                     * If we obtained a read lock then we need to release the
                     * lock
                     */
                    if (readlocked) {
                        assert readLocks[fileno].isHeldByCurrentThread();
                        readLocks[fileno].unlock();
                    }
                } else {
                    if (container != null) {
                        container.close();
                    }
                }
            }
        }
    }

    final void validateLogFile(int logIndex, String name) {
        StorageContainer container = null;
        container = storageFactory.open(name);
        Lsn lsn = new Lsn(logIndex, FIRST_LSN.getOffset());
        try {
            while (true) {
                byte[] bytes = readLogRecordData(container, lsn, false);
                ByteBuffer bb = ByteBuffer.wrap(bytes);
                LogRecordImpl logrec = doRead(lsn, bb);
                if (logrec.getDataLength() == 0) {
                    break;
                }
                lsn = advanceToNextRecord(lsn, calculateLogRecordSize(logrec
                        .getDataLength()));
            }
        } finally {
            container.close();
        }
    }

    /**
     * Scans the Log file to locate the real End of Log. At startup, the control
     * block may not correctly point to the end of log. Hence, the log is
     * scanned from the recorded durableLsn until the real end of the log is
     * located. The control block is then updated.
     * 
     */
    private void scanToEof() {
        Lsn lastData = anchor.durableLsn;
        Lsn next = lastData.isNull() ? FIRST_LSN : lastData;
        Lsn previous = new Lsn();
        boolean sealedCurrent = false;
        for (;;) {
            LogRecordImpl record;
            // Only the unwritten part of the active file can end normally.
            // The recorded durable record and prior files must be readable.
            if (next.getIndex() == anchor.currentLogIndex
                    && anchor.fileStatus[anchor.currentLogFile] == LOG_FILE_CURRENT
                    && next.compareTo(anchor.durableLsn) > 0
                    && next.compareTo(anchor.durableCurrentLsn) >= 0) {
                byte[] bytes = readLogRecordData(files[0][anchor.currentLogFile], next, true);
                if (bytes == null) {
                    break;
                }
                record = doRead(next, ByteBuffer.wrap(bytes));
            } else {
                record = doRead(next);
            }
            previous = next;
            if (record.getDataLength() == 0) {
                // Older controls can point directly at the marker.
                if (next.equals(anchor.durableLsn)) {
                    lastData = record.prevLsn;
                    if (lastData.getIndex() != next.getIndex() || !lastData.lessThan(next)
                            || !advanceToNextRecord(lastData, doRead(lastData).getLength()).equals(next)) {
                        throw new LogException(new MessageInstance(m_EW0021, next));
                    }
                }
                sealedCurrent = next.getIndex() == anchor.currentLogIndex;
                next = advanceToNextFile(next);
                if (sealedCurrent) {
                    // No successor mapping yet. The next flush switches.
                    break;
                }
            } else {
                lastData = next;
                next = advanceToNextRecord(next, record.getLength());
            }
        }
        if (anchor.fileStatus[anchor.currentLogFile] != LOG_FILE_CURRENT && !sealedCurrent) {
            throw new LogException(new MessageInstance(m_EW0037));
        }
        physicalPredecessor = previous;
        anchor.durableLsn = lastData;
        anchor.maxLsn = lastData;
        anchor.currentLsn = next;
        anchor.durableCurrentLsn = next;
        writeLogAnchor();
    }

    void logException(Class<?> klass, String methodName, Message key,
            Exception e) {
        exceptions.add(e);
        anchorLock.lock();
        try {
            errored = true;
            slotAvailable.signalAll();
        } finally {
            anchorLock.unlock();
        }
        bufferLock.lock();
        try {
            buffersAvailable.signalAll();
        } finally {
            bufferLock.unlock();
        }
        logger.error(klass, methodName,
                new MessageInstance(key).toString(), e);
    }

    final boolean isErrored() {
        return errored;
    }

    final boolean isStopped() {
        return stopped;
    }

    private final class Scan implements LogReader {
        private final boolean forward;
        // Cleanup may observe the old position while getNext advances.
        // Forward positions only increase. Backward scans retain all history.
        private volatile Lsn nextLsn;

        Scan(Lsn start, boolean forward) {
            this.forward = forward;
            nextLsn = start;
        }

        int firstRequiredFile() {
            return forward ? nextLsn.getIndex() : FIRST_LSN.getIndex();
        }

        public synchronized LogRecord getNext() {
            try {
                while (!nextLsn.isNull() && nextLsn.compareTo(FIRST_LSN) >= 0
                        && nextLsn.compareTo(getMaxLsn()) <= 0) {
                    LogRecordImpl record = read(nextLsn);
                    if (forward) {
                        nextLsn = record.getDataLength() == 0
                                ? advanceToNextFile(nextLsn)
                                : advanceToNextRecord(nextLsn, record.getLength());
                    } else {
                        nextLsn = record.prevLsn;
                        if (nextLsn.isNull()) {
                            close();
                        }
                    }
                    if (record.getDataLength() > 0) {
                        return record;
                    }
                }
                // A forward reader can poll again after a later append.
                return null;
            } catch (RuntimeException e) {
                close();
                throw e;
            }
        }

        public synchronized void close() {
            lifecycle.writeLock().lock();
            try {
                scans.remove(this);
                nextLsn = new Lsn();
            } finally {
                lifecycle.writeLock().unlock();
            }
        }
    }

    /**
     * Default implementation of a <code>LogRecord</code>.
     * 
     * @author Dibyendu Majumdar
     * @since Jul 6, 2005
     */
    static final class LogRecordImpl implements LogRecord {

        /**
         * Lsn of the log record.
         */
        Lsn lsn;

        /**
         * Lsn of the previous log record.
         */
        Lsn prevLsn;

        /**
         * Log record data, will be null for EOF records.
         */
        byte[] data;

        /**
         * Length of the log data, is 0 for EOF records.
         */
        final int length;

        LogRecordImpl(int length) {
            this.length = length;
            if (length > 0)
                data = new byte[length];
        }

        /**
         * Returns the overall length of the Log Record including the header
         * information.
         */
        public int getLength() {
            return length + LogManagerImpl.LOGREC_HEADER_SIZE;
        }

        public int getDataLength() {
            return length;
        }

        public byte[] getData() {
            return data;
        }

        public Lsn getLsn() {
            return lsn;
        }
    }

    /**
     * Holds information for a log flush request.
     * 
     * @author Dibyendu Majumdar
     * @since Jul 6, 2005
     */
    static final class FlushRequest {

        final Lsn upto;

        public FlushRequest(Lsn lsn) {
            this.upto = lsn;
        }
    }

    /**
     * Holds details for a single log write request.
     * 
     * @author Dibyendu Majumdar
     * 
     */
    static final class LogWriteRequest {
        /**
         * Index of the log file to which the write is required.
         */
        int logIndex;

        /**
         * Starting position within the LogBuffer for the write.
         */
        int startPosition;

        /**
         * Number of bytes to be written.
         */
        int length;

        /**
         * File offset where write should begin.
         */
        long offset;

        /**
         * Buffer that contains the data that is to be written.
         */
        LogBuffer buffer;

        /** Last user record, or null for a write containing only an end marker. */
        Lsn lastDataLsn;
    }

    /**
     * Holds details of an log archive request.
     * 
     * @author Dibyendu Majumdar
     */
    static final class ArchiveRequest {
        final short fileno;
        final int logIndex;

        ArchiveRequest(short fileno, int logIndex) {
            this.fileno = fileno;
            this.logIndex = logIndex;
        }
    }

    /**
     * Each Log file has a header record that identifies the Log file. When a
     * Log file is opened, its header is validated.
     * <p>
     * A Log file starts with the header, which is followed by variable sized
     * log records. The last log record is a special EOF marker. This is needed
     * because when scanning forward, there has to be some way of determining
     * whether the end of the Log file has been reached. Space for the EOF
     * record is always reserved; an ordinary Log record cannot use up this
     * space.
     */
    static final class LogFileHeader implements Storable {
        /**
         * This is the id of the Log Group to which this file belongs.
         */
        private final char id;

        /**
         * The index of the log file.
         */
        private final int index;

        /**
         * The LogFileHeader occupies {@value} bytes on disk.
         */
        static final int SIZE = TypeSize.CHARACTER
                + TypeSize.INTEGER // index
                + TypeSize.INTEGER // version
                + LOG_FILE_MAGIC.length // magic number
                ;

        LogFileHeader(char id, int index) {
            this.id = id;
            this.index = index;
        }

        LogFileHeader(ByteBuffer bb) {
        	byte[] b = new byte[LOG_FILE_MAGIC.length];
        	bb.get(b);
        	int v = bb.getInt();
        	if (!Arrays.equals(LOG_FILE_MAGIC, b) ||
        		!(LOG_FILE_VERSION == v)) {
        		throw new SimpleDBMException(new MessageInstance(LogManagerImpl.m_EW0035));
        	}
            id = bb.getChar();
            index = bb.getInt();
        }

        public int getStoredLength() {
            return SIZE;
        }

        public void store(ByteBuffer bb) {
        	bb.put(LOG_FILE_MAGIC);
        	bb.putInt(LOG_FILE_VERSION);
            bb.putChar(id);
            bb.putInt(index);
        }

        @Override
        public String toString() {
            return "LogFileHeader(id=" + id + ",index=" + index + ")";
        }
    }

    /**
     * LogGroup represents a set of online log files. Within a group, all files
     * have the same group id - which is a single character. All files within
     * the group are stored in the same directory path.
     * 
     * @author Dibyendu Majumdar
     * 
     */
    static final class LogGroup implements Storable {

        /**
         * Id of the Log Group. The header record of each log file in the group
         * is updated with this id, so that it is possible to validate the log
         * file.
         * 
         * @see LogFileHeader
         */
        final char id;

        /**
         * The status of the Log Group.
         * 
         * @see LogManagerImpl#LOG_GROUP_OK
         * @see LogManagerImpl#LOG_GROUP_INVALID
         */
        final int status;

        /**
         * The path to the location for log files within this group.
         */
        final ByteString path;

        /**
         * The fully qualified names of all the log files within this group. The
         * name of the log file is formed by combining path,group id, and a
         * sequence number.
         * 
         * @see #LogGroup(char, String, int, int)
         */
        final ByteString files[];

        LogGroup(char id, String path, int status, int n_files) {
            this.id = id;
            this.path = new ByteString(".");
            this.status = status;
            this.files = new ByteString[n_files];
            for (int j = 0; j < n_files; j++) {
                this.files[j] = new ByteString(path + "/" + id + "."
                        + Integer.toString(j));
            }
        }

        LogGroup(ByteBuffer bb) {
            id = bb.getChar();
            status = bb.getInt();
            path = new ByteString(bb);
            short n = bb.getShort();
            files = new ByteString[n];
            for (short i = 0; i < n; i++) {
                files[i] = new ByteString(bb);
            }
        }

        /*
         * @see org.simpledbm.rss.io.Storable#getStoredLength()
         */
        public int getStoredLength() {
            int n = Character.SIZE / Byte.SIZE;
            n += Integer.SIZE / Byte.SIZE;
            n += path.getStoredLength();
            n += Short.SIZE / Byte.SIZE;
            for (ByteString file : files) {
                n += file.getStoredLength();
            }
            return n;
        }

        /*
         * @see org.simpledbm.rss.io.Storable#store(java.nio.ByteBuffer)
         */
        public void store(ByteBuffer bb) {
            bb.putChar(id);
            bb.putInt(status);
            path.store(bb);
            short n = (short) files.length;
            bb.putShort(n);
            for (short i = 0; i < n; i++) {
                files[i].store(bb);
            }
        }
    }

    /**
     * LogAnchor holds control information for a Log.
     */
    static final class LogAnchor implements Storable {

        /**
         * The number of Control Files associated with the log.
         * <p>
         * MT safe, because it is updated only once.
         * 
         * @see #ctlFiles
         */
        short n_CtlFiles;

        /**
         * The names of the Control Files for the Log.
         * <p>
         * MT safe, because it is updated only once.
         * 
         * @see #n_CtlFiles
         */
        ByteString ctlFiles[];

        /**
         * The number of Log Groups in use by the Log.
         * <p>
         * MT safe, because it is updated only once.
         * 
         * @see #groups
         */
        short n_LogGroups;

        /**
         * The Log Groups, including details of log files within each group.
         * <p>
         * MT safe, because it is updated only once.
         * 
         * @see #n_LogGroups
         */
        LogGroup groups[];

        /**
         * Number of log files within each log group.
         * <p>
         * MT safe, because it is updated only once.
         */
        short n_LogFiles;

        /**
         * A log file has a status associated with it; this is maintained in
         * this array.
         * <p>
         * Access to this array is protected by anchorLock
         * 
         * @see LogManagerImpl#anchorLock
         * @see LogManagerImpl#LOG_FILE_UNUSED
         * @see LogManagerImpl#LOG_FILE_CURRENT
         * @see LogManagerImpl#LOG_FILE_FULL
         * @see LogManagerImpl#LOG_FILE_INVALID
         */
        volatile short fileStatus[];

        /**
         * The Log Index uniquely identifies a log file; the indexes of all
         * online log files are stored in this array.
         * <p>
         * Access to this array is protected by anchorLock.
         * 
         * @see org.simpledbm.rss.api.wal.Lsn
         */
        int logIndexes[];

        /**
         * Indicates whether log files should be archived.
         * <p>
         * MT safe, because it is updated only once.
         */
        boolean archiveMode;

        /**
         * The path to the location of archived log files.
         * <p>
         * MT safe, because it is updated only once.
         * 
         * @see LogManagerImpl#DEFAULT_ARCHIVE_PATH
         */
        ByteString archivePath;

        /**
         * The size of a log buffer. (unused)
         * <p>
         * MT safe, because it is updated only once.
         * 
         * @deprecated
         */
        int logBufferSize;

        /**
         * The size of an individual Log file; all log files are of the same
         * size.
         * <p>
         * MT safe, because it is updated only once.
         */
        int logFileSize;

        /**
         * The log file that is currently being written to.
         * <p>
         * Access to this is protected by anchorLock.
         */
        short currentLogFile;

        /**
         * The index of the log file that is currently being written to.
         * <p>
         * Access to this is protected by anchorLock.
         */
        int currentLogIndex;

        /**
         * The index of the log file that is currently being written to.
         * <p>
         * Access to this is protected by readLocks, anchorLock.
         */
        int archivedLogIndex;

        /**
         * Protected by bufferLock, anchorLock
         */
        Lsn currentLsn;

        /**
         * Protected by bufferLock, anchorLock
         */
        volatile Lsn maxLsn;

        /**
         * Protected by anchorLock
         */
        volatile Lsn durableLsn;

        /**
         * Protected by anchorLock
         */
        Lsn durableCurrentLsn;

        Lsn checkpointLsn;

        /**
         * This is the oldest LSN that may be needed during restart recovery. It
         * is the lesser of: a) oldest start LSN amongst all active transactions
         * during a checkpoint. b) oldest recovery LSN amongst all dirty pages
         * in the buffer pool. c) checkpoint LSN.
         */
        Lsn oldestInterestingLsn;

        /**
         * Specifies the maximum number of log buffers to allocate. Thread safe.
         * (unused)
         * 
         * @deprecated
         */
        int maxBuffers;

        /**
         * Specifies the interval between log flushes in seconds. Thread safe.
         * (unused)
         * 
         * @deprecated
         */
        int logFlushInterval;

        LogAnchor() {
        }

        LogAnchor(ByteBuffer bb) {
            int i;
        	byte[] magic = new byte[LOG_ANCHOR_MAGIC.length];
        	bb.get(magic);
        	int v = bb.getInt();
        	if (!Arrays.equals(LOG_ANCHOR_MAGIC, magic) ||
        		!(LOG_ANCHOR_VERSION == v)) {
        		throw new SimpleDBMException(new MessageInstance(LogManagerImpl.m_EW0036));
        	}
            n_CtlFiles = bb.getShort();
            ctlFiles = new ByteString[n_CtlFiles];
            for (i = 0; i < n_CtlFiles; i++) { // ctlFiles
                ctlFiles[i] = new ByteString(bb);
            }
            n_LogGroups = bb.getShort();
            groups = new LogGroup[n_LogGroups];
            for (i = 0; i < n_LogGroups; i++) {
                groups[i] = new LogGroup(bb);
            }
            n_LogFiles = bb.getShort();
            fileStatus = new short[n_LogFiles];
            logIndexes = new int[n_LogFiles];
            for (i = 0; i < n_LogFiles; i++) {
                fileStatus[i] = bb.getShort();
            }
            for (i = 0; i < n_LogFiles; i++) {
                logIndexes[i] = bb.getInt();
            }
            byte b = bb.get();
            archiveMode = b == 1;
            archivePath = new ByteString(bb);
            logBufferSize = bb.getInt();
            logFileSize = bb.getInt();
            currentLogFile = bb.getShort();
            currentLogIndex = bb.getInt();
            archivedLogIndex = bb.getInt();
            currentLsn = new Lsn(bb);
            maxLsn = new Lsn(bb);
            durableLsn = new Lsn(bb);
            durableCurrentLsn = new Lsn(bb);
            checkpointLsn = new Lsn(bb);
            oldestInterestingLsn = new Lsn(bb);
            maxBuffers = bb.getInt();
            logFlushInterval = bb.getInt();
        }

        public int getStoredLength() {
            int n = 0;
            int i;
            n += LOG_ANCHOR_MAGIC.length;
            n += TypeSize.INTEGER; // version
            n += TypeSize.SHORT; // n_CtlFiles
            for (i = 0; i < n_CtlFiles; i++) { // ctlFiles
                n += ctlFiles[i].getStoredLength();
            }
            n += TypeSize.SHORT; // n_LogGroups
            for (i = 0; i < n_LogGroups; i++) {
                n += groups[i].getStoredLength();
            }
            n += TypeSize.SHORT; // n_LogFiles
            n += n_LogFiles * TypeSize.SHORT; // fileStatus
            n += n_LogFiles * TypeSize.INTEGER; // logIndexes
            n += TypeSize.BYTE; // archiveMode
            n += archivePath.getStoredLength(); // archivePath
            n += TypeSize.INTEGER; // logBufferSize
            n += TypeSize.INTEGER; // logFileSize
            n += TypeSize.SHORT; // currentLogFile
            n += TypeSize.INTEGER; // currentLogIndex
            n += TypeSize.INTEGER; // archivedLogIndex
            n += currentLsn.getStoredLength();
            n += maxLsn.getStoredLength();
            n += durableLsn.getStoredLength();
            n += durableCurrentLsn.getStoredLength();
            n += checkpointLsn.getStoredLength();
            n += oldestInterestingLsn.getStoredLength();
            n += TypeSize.INTEGER; // maxBuffers
            n += TypeSize.INTEGER; // logFlushInterval
            return n;
        }

        public void store(ByteBuffer bb) {
            store(bb, currentLogFile, currentLogIndex, null);
        }

        // Encode a proposed switch or checkpoint without changing the live anchor.
        private void store(ByteBuffer bb, short slot, int index,
                PendingCheckpoint checkpoint) {
            boolean switching = index != currentLogIndex;
            int i;
            bb.put(LOG_ANCHOR_MAGIC);
        	bb.putInt(LOG_ANCHOR_VERSION);
            bb.putShort(n_CtlFiles);
            for (i = 0; i < n_CtlFiles; i++) { // ctlFiles
                ctlFiles[i].store(bb);
            }
            bb.putShort(n_LogGroups);
            for (i = 0; i < n_LogGroups; i++) {
                groups[i].store(bb);
            }
            bb.putShort(n_LogFiles);
            for (i = 0; i < n_LogFiles; i++) {
                short status = fileStatus[i];
                if (switching) {
                    if (i == slot) {
                        status = LOG_FILE_CURRENT;
                    } else if (status == LOG_FILE_CURRENT) {
                        status = LOG_FILE_FULL;
                    }
                }
                bb.putShort(status);
            }
            for (i = 0; i < n_LogFiles; i++) {
                bb.putInt(switching && i == slot ? index : logIndexes[i]);
            }
            if (archiveMode)
                bb.put((byte) 1);
            else
                bb.put((byte) 0);
            archivePath.store(bb);
            bb.putInt(logBufferSize);
            bb.putInt(logFileSize);
            bb.putShort(slot);
            bb.putInt(index);
            bb.putInt(archivedLogIndex);
            currentLsn.store(bb);
            maxLsn.store(bb);
            durableLsn.store(bb);
            durableCurrentLsn.store(bb);
            (checkpoint == null ? checkpointLsn : checkpoint.begin()).store(bb);
            (checkpoint == null ? oldestInterestingLsn : checkpoint.oldest()).store(bb);
            bb.putInt(maxBuffers);
            bb.putInt(logFlushInterval);
        }
    }

    /**
     * LogBuffer is a section of memory where LogRecords are stored while they
     * are in-flight. A LogBuffer may contain several LogRecords at a point in
     * time, each LogRecord is stored in a fully serialized format, ready to be
     * transferred to disk without further conversion. This is done to allow the
     * log writes to be performed in large chunks. To allow easy identification
     * of the LogRecords contained within a buffer, a separate list of pointers
     * (LogRecordBuffers) is maintained.
     * 
     * @author Dibyendu Majumdar
     */
    static final class LogBuffer {

        static AtomicInteger nextID = new AtomicInteger(0);

        /**
         * The buffer contents.
         */
        final byte[] buffer;

        /**
         * Number of bytes remaining in the buffer.
         */
        volatile int remaining;

        /**
         * Current position within the buffer.
         */
        volatile int position;

        /**
         * List of records that are mapped to this buffer.
         */
        final TreeMap<Lsn, LogRecordBuffer> records;

        final int id = nextID.incrementAndGet();

        /**
         * Create a LogBuffer of specified size.
         */
        public LogBuffer(int size) {
            buffer = new byte[size];
            position = 0;
            remaining = size;
            records = new TreeMap<Lsn, LogRecordBuffer>();
        }

        /**
         * Returns the number of bytes left in the buffer.
         */
        int getRemaining() {
            return remaining;
        }

        /**
         * Add a new LogRecord to the buffer. Caller must ensure that there is
         * enough space to add the record.
         * 
         * @param lsn Lsn of the new LogRecord
         * @param b Data contents
         * @param length Length of the data
         * @param prevLsn Lsn of previous LogRecord
         * @see LogManagerImpl#LOGREC_HEADER_SIZE
         */
        void insert(Lsn lsn, byte[] b, int length, Lsn prevLsn) {
            int reclen = LogManagerImpl.calculateLogRecordSize(length);
            assert reclen <= remaining;
            LogRecordBuffer rec = new LogRecordBuffer(lsn, position, reclen);
            ByteBuffer bb = ByteBuffer.wrap(buffer, position, reclen);
            bb.putInt(reclen);
            lsn.store(bb);
            prevLsn.store(bb);
            bb.put(b, 0, length);
            long checksum = ChecksumCalculator.compute(buffer, position, reclen
                    - (Long.SIZE / Byte.SIZE));
            bb.putLong(checksum);
            position += reclen;
            remaining -= reclen;
            records.put(lsn, rec);
        }

        /**
         * Search for a particular log record within this LogBuffer.
         * 
         * @param lsn Lsn of the LogRecord being searched for.
         * @return LogRecordBuffer for the specified LogRecord if found, else
         *         null.
         */
        LogRecordBuffer find(Lsn lsn) {
            return records.get(lsn);
        }

        /**
         * Determine if the specified Lsn is contained within the LogRecords in
         * the buffer.
         */
        int contains(Lsn lsn) {
            Lsn lsn1 = records.firstKey();
            if (lsn1 != null) {
                Lsn lsn2 = records.lastKey();
                int rc2 = lsn.compareTo(lsn2);
                if (rc2 > 0) {
                    return 1;
                }
                int rc1 = lsn.compareTo(lsn1);
                if (rc1 >= 0 && rc2 <= 0) {
                    return 0;
                }
            }
            return -1;
        }

        @Override
        public String toString() {
            if (records.size() > 0) {
                Lsn lsn1 = records.firstKey();
                Lsn lsn2 = records.lastKey();
                return "LogBuffer(id=" + id + ", firstLsn=" + lsn1
                        + ", lastLsn=" + lsn2 + ")";
            }
            return "LogBuffer(id=" + id + ")";
        }

    }

    /**
     * LogRecords are initially stored in log buffers, and LogRecordBuffers are
     * used to maintain information about the position and length of each
     * LogRecord in the buffer.
     * 
     * @author Dibyendu Majumdar
     */
    static final class LogRecordBuffer implements Comparable<LogRecordBuffer> {

        /**
         * Position of the log record within the log buffer.
         */
        private final int position;

        /**
         * The length of the log record, including the header information.
         */
        private final int length;

        /**
         * Lsn of the log record.
         */
        private final Lsn lsn;

        LogRecordBuffer(Lsn lsn, int position, int length) {
            this.lsn = lsn;
            this.position = position;
            this.length = length;
        }

        public final int getLength() {
            return length;
        }

        public final Lsn getLsn() {
            return lsn;
        }

        public final int getPosition() {
            return position;
        }

        /**
         * Compute that length of the user supplied data content.
         */
        public final int getDataLength() {
            return length - LogManagerImpl.LOGREC_HEADER_SIZE;
        }

        public int compareTo(LogRecordBuffer o) {
            return lsn.compareTo(o.lsn);
        }

        @Override
        public boolean equals(Object obj) {
            if (this == obj) {
                return true;
            }
            if (obj.getClass() != getClass()) {
                return false;
            }
            LogRecordBuffer other = (LogRecordBuffer) obj;
            return compareTo(other) == 0;
        }

        @Override
        public int hashCode() {
            return lsn.hashCode();
        }

    }

    static final class ArchiveCleaner implements Runnable {

        final private LogManagerImpl logManager;

        public ArchiveCleaner(LogManagerImpl log) {
            this.logManager = log;
        }

        public void run() {
            if (logManager.isErrored() || logManager.isStopped()) {
                return;
            }
            // Take a finite upper bound. A file being copied is still owned
            // by the archiver, even if a checkpoint has advanced past it.
            int archived;
            logManager.anchorLock.lock();
            try {
                archived = logManager.anchor.archivedLogIndex;
            } finally {
                logManager.anchorLock.unlock();
            }
            for (;;) {
                // Let new readers register between deletions. Recheck both
                // limits under the same lock that excludes open archive reads.
                logManager.lifecycle.writeLock().lock();
                try {
                    if (logManager.isStopped() || logManager.isErrored()
                            || logManager.cleanedThrough >= archived) {
                        return;
                    }
                    int index = logManager.cleanedThrough + 1;
                    if (index >= logManager.getOldestInterestingLsn().getIndex()) {
                        return;
                    }
                    for (Scan scan : logManager.scans) {
                        if (index >= scan.firstRequiredFile()) {
                            return;
                        }
                    }
                    String name = logManager.anchor.archivePath.toString() + "/" + index + ".log";
                    try {
                        logManager.storageFactory.delete(name);
                    } catch (StorageException e) {
                        // Retry this file on the next pass.
                        return;
                    }
                    logManager.cleanedThrough = index;
                } finally {
                    logManager.lifecycle.writeLock().unlock();
                }
            }
        }
    }

    /**
     * Handles periodic log flushes. Scheduling is managed by
     * {@link LogManagerImpl#flushService}.
     * 
     * @author Dibyendu Majumdar
     * @since Jul 5, 2005
     */
    static final class LogWriter implements Runnable {

        final private LogManagerImpl logManager;

        public LogWriter(LogManagerImpl log) {
            this.logManager = log;
        }

        /*
         * (non-Javadoc)
         * 
         * @see java.util.concurrent.Callable#call()
         */
        public void run() {
            if (logManager.isErrored() || logManager.isStopped()) {
                return;
            }
            logManager.flushLock.lock();
            try {
                if (logManager.started && !logManager.stopped && !logManager.errored) {
                    logManager.handleFlushRequest_(new FlushRequest(logManager.getMaxLsn()));
                }
            } catch (Exception e) {
                logManager.logException(LogWriter.class, "run", m_EW0026, e);
            } finally {
                logManager.flushLock.unlock();
            }
        }
    }

    /**
     * Handles requests to create archive log files. Archive requests must be
     * handled sequentially in FIFO order to ensure that the logs are archived
     * properly.
     * <p>
     * The single-thread executor processes recovered and new requests in
     * submission order. Each handler owns one request.
     *
     * @author Dibyendu Majumdar
     * @since Jul 5, 2005
     */
    static final class ArchiveRequestHandler implements Runnable {

        final private LogManagerImpl logManager;

        final private ArchiveRequest request;

        public ArchiveRequestHandler(LogManagerImpl log, ArchiveRequest req) {
            this.logManager = log;
            this.request = req;
        }

        public void run() {
            if (logManager.isErrored()) {
                return;
            }
            try {
                logManager.handleNextArchiveRequest(request);
            } catch (Exception e) {
                logManager.logException(ArchiveRequestHandler.class,
                        "run", m_EW0027, e);
            }
        }
    }

    /**
     * @deprecated Explicit flush requests are always honoured.
     */
    @Deprecated
    public boolean getDisableExplicitFlushRequests() {
        return false;
    }

}
