# Write-ahead log review

[Review plan](REVIEW-PLAN.md) | [Replacement interface](WAL-INTERFACE.md) | [Remaining work](WAL-REQUIREMENTS.md#remaining-work)

## Boundary

The [WAL API](../../projects/simpledbm-rss/src/main/java/org/simpledbm/rss/api/wal/)
exposes a logical stream. Its 13 `LogManager` methods cover lifecycle, append,
read, scans, flushing, checkpoints and LSN queries. The server constructs
`LogFactoryImpl`. Callers do not need to know a physical slot number.
An LSN stores a logical file index and offset as two integers. Preserve this
representation, the record format and the public contracts during the review.

## What callers rely on

The package reviews are complete through `tuple`. The following table
connects caller behaviour to the remaining WAL checks.

| Caller | Current behaviour | WAL integration check |
| --- | --- | --- |
| `Server` | Starts the log before buffers and transactions, shuts them down in reverse order and exposes `getLogManager()`. | Keep WAL available through final page writes. Drain background work before closing storage. |
| `pm`, `sp` | `Page` stores an eight-byte LSN in the page header. Slotted pages inherit it. | Round-trip the LSN through page I/O and compare by value after reopening. |
| `BufferManagerImpl` | An update or exclusive fix can capture `getMaxLsn()` before the page changes. A page write calls `flush(pageLsn)` first. | Return a complete published record for the recovery starting point. A failed force must prevent the page write. |
| `TransactionManagerImpl` | `doLogInsert` serialises a record and assigns the returned LSN. `BaseLoggable` stores previous-transaction and undo-next LSNs separately from the WAL's physical predecessor. | Interleave two transactions across rollover and follow both undo chains, including compensation records. |
| `FreeSpaceManagerImpl` | Logs page changes via transactions and container opens via `logNonTransactionRelatedOperation`. Forces each format record before storing its page. | Replay container opens before operations that need those containers. |
| `BTreeIndexManagerImpl` | A structural change such as a split can stamp several pages with one LSN. | Persist only a subset of the pages, restart and repeat redo. Keep the [value comparison fix](im.md) and repeat the structural restart cases across file switches. |
| `TupleManagerImpl` | Logs a redo-only map adjustment before the data page compensation record during undo. Scans recheck the slot after a lock wait even if the page LSN is unchanged. | Force rollover between the map adjustment and compensation append. Repeat the [tuple restart tests](tuple.md#restart-coverage) and verify payload, links and map entries. |
| `DatabaseImpl` outside RSS | Table creation uses virtual page (0, 0) for logging. | Include table creation in integration tests. Avoid assuming every record corresponds to a distinct physical data page. |

For a transaction with logged updates, `prepare` normally requests a flush
of `TrxPrepare`, then `endTransaction` requests another for `TrxEnd`. A
read-only transaction without pending actions avoids this work. Abort forces
`TrxAbort` before undo. Savepoint rollback requests a flush through the
transaction's last LSN.

Group commit can share work across callers. The second request from one
commit follows completion of the first. Measure physical forces per commit
alongside latency. [TX-006](tx.md#tx-006-incomplete-local-prepare)
retains both barriers. Restart rolls back an incomplete local prepare
and completes outstanding actions after a durable commit end.
Commit holds the transaction manager latch in shared mode, so the writer
must be able to finish without taking that latch exclusively.

## Requirements and next steps

[WAL-REQUIREMENTS.md](WAL-REQUIREMENTS.md) consolidates the contract,
[acceptance tests](WAL-REQUIREMENTS.md#acceptance-tests) and
[storage decisions](WAL-REQUIREMENTS.md#recovery-limits-and-storage-decisions).
This review retains the current implementation findings and design options.

Two assumptions from the first review changed during the transaction pass.
[TX-002](tx.md#tx-002-non-page-redo) allows redo to start at the earlier
of page and non-page work, including when there are no dirty pages.
Analysis and redo now close their readers on success and failure.
[TX-001](tx.md#tx-001-checkpoint-before-setdirty) also requires retention
of an early recovery LSN for a page that is still pinned when the
checkpoint captures it.

## Existing switch protocol

[Crash-safe file switching](WAL-SWITCH.md) describes the ordering and the
remaining storage questions.

In [LogManagerImpl](../../projects/simpledbm-rss/src/main/java/org/simpledbm/rss/impl/wal/LogManagerImpl.java),
`insert` assigns LSNs and inserts an end marker when the next record will
not fit. The flush path performs the physical switch later. It flushes the
current groups and waits for a durably released slot. The writer prepares
and forces the successor in every group before publishing the mapping.
With two or more slots it marks the outgoing file full and the successor
current together, then submits the archive request. A one-slot log must
archive before reusing its slot.
The archive worker copies group zero into a numbered file, flushes it,
updates the mapping and releases that specific slot. Reads use the archive boundary
to choose between a numbered archive file and a mapped slot.

Preallocation keeps file creation off the normal switch path. The fixed pool
also makes flush progress depend on the archive worker when the pool fills.

## Risks to reproduce

[Storage fault tests](#storage-fault-tests) reproduced WAL-001, WAL-002,
WAL-003, WAL-004, WAL-005 and WAL-006. The table distinguishes
implemented fixes from scenarios still to investigate.

| ID | Priority | Evidence and proposed test |
| --- | --- | --- |
| WAL-001 | Fixed | [Prepare the successor before publication](#wal-001-prepare-the-successor-before-publication). Interrupted header writes no longer leave the control files pointing at an unprepared slot. |
| WAL-002 | Fixed | [Resume archiving after restart](#wal-002-resume-archiving-after-restart). Reconstruct the contiguous backlog, track reusable slots individually and wake writers on archive failure. |
| WAL-003 | Fixed | [Force data and control files](#wal-003-force-data-and-control-files). Buffered storage lost acknowledged records and could lose the initial control files. |
| WAL-004 | Partially fixed | [Reused slot recovery](#wal-004-reused-slot-recovery). Failed reads and invalid first-record identities stop restart. Later bytes can be indistinguishable from stale payload in version 1. |
| WAL-005 | Fixed | [Honour explicit flush requests](#wal-005-honour-explicit-flush-requests). A legacy setting let dirty pages reach disk before their log records. |
| WAL-006 | Fixed | [Publish only complete checkpoints](#wal-006-publish-only-complete-checkpoints). Keep the previous recovery range until the end record and all control copies have been forced. |
| WAL-007 | Fixed | [Record framing](#recovery-at-a-file-boundary). Reject empty payloads and invalid ranges before insertion. Read existing records independently of the append buffer size. |
| WAL-008 | Fixed | [Force the log before format writes](#wal-008-force-the-log-before-format-writes). Preserve immediate allocation error reporting for header, map and data pages. |
| WAL-009 | Fixed | [Flush interval and buffer threshold](#wal-009-flush-interval-and-buffer-threshold). Restore the six-second delay and derive the threshold from the opened log. |
| WAL-010 | Fixed | [Repeated buffer scans](#wal-010-repeated-buffer-scans). Resume at the physical cursor in each buffer's ordered map. |
| WAL-011 | Fixed | [Flush completion](#wal-011-flush-completion). Bound the batch at entry and verify durable coverage. |
| WAL-012 | Fixed | [Shutdown and failure reporting](#wal-012-shutdown-and-failure-reporting). Drain admitted work and report failures after cleanup. |
| WAL-013 | Fixed | [Reader lifetime and cleanup](#wal-013-reader-lifetime-and-cleanup). Protect the unread range and direct archive reads. |
| WAL-014 | Fixed | [Bounded append buffers](#wal-014-bounded-append-buffers). Recheck capacity after a pressure flush or wakeup. |

## Follow-up probes

An isolated JDK 25 probe against `23ea67b2` used the real WAL with
[CrashStorage](#storage-fault-tests) in buffered mode, default two-file
groups and a 3,600-second background delay. All three probes now have
permanent regression tests. See the [next correctness pass](WAL-REQUIREMENTS.md#next-correctness-pass)
for expected outcomes and related cases.

| ID | Reproduction | Observed result |
| --- | --- | --- |
| WAL-011 | Insert one payload byte at (1,17). Request a flush through (1,46) before appending the next record. | The call returned normally with durable LSN (1,17). The next insert then received (1,46). No already acknowledged record was lost in this probe. |
| WAL-012 | After WAL-011, leave the second record buffered. Fail the force of `./a.0` during shutdown. Reopen the durable image. | Shutdown logged the exception and returned normally. Restart ended at (1,17). The second insert had no successful flush after it was appended. The failure is the silent drain failure at the API boundary. |
| WAL-013 | On a fresh log, append 1,300 bytes and one byte, then flush both. Read the first record of a forward scan. Append two 1,300-byte checkpoint records, register the begin as the retention limit, force the end and run the cleaner. | Archive `./1.log` existed before cleanup. The next scan step needed (1,1345) and failed opening the deleted archive. Checkpoint recovery itself did not need file 1. |

## WAL-011 Flush completion

The [original probe](#follow-up-probes) exposed a missing completion
check. The writer treated the target only as a stopping point. A full
flush could also keep following new buffers while producers appended.

Each request now takes a snapshot of the published tail before waiting
for the writer. A full flush uses that finite target. A future target
fails immediately. The zero LSN represents the empty prefix. The writer
checks durable coverage before publishing any eligible checkpoint, even
when the requested records were already durable.

The tail and the durable LSN are known record positions. For other
targets, reject impossible file positions and use the ordered buffer
indexes under the buffer lock to reject markers and interior offsets.
Once a buffer retires, only durable coverage can be established cheaply.
Callers must supply a genuine LSN. No archive read or permanent record
index is needed. In a native port, copy the published LSN atomically
and keep references to index entries within the buffer lock.

Six TestWalCrash cases cover the probe and retry after restart, invalid
addresses, an append during a multi-buffer flush, overlapping requests
with successful and failed forces, and publication of a checkpoint whose
end was already durable. The overlap tests inspect the durable image
before the second force and after it returns.

## WAL-012 Shutdown and failure reporting

The [probe](#follow-up-probes) reproduced a failed final force that was
only logged. The original shutdown also allowed new work during the
drain and could close files while workers still used them.

1. Set the stop flag and cancel future writer and cleaner runs. Reads,
   checkpoint registration and cleanup take a shared lifecycle lock and
   check admission inside it. Shutdown takes it exclusively to wait for
   those operations. Each scan read uses the same protection. WAL-013 protects
   history between reads.
2. Sample the tail under the buffer lock. Inserts recheck admission under
   that lock, including after pressure flushing. An admitted insert must
   finish publishing before the snapshot. Later attempts fail.
3. Wait for the active writer under the flush lock. Queued public flushes
   recheck admission and fail. The private drain can still switch files
   and publish a checkpoint. A failed worker or unsafe switch prevents
   another attempt and makes shutdown fail.
4. Stop the archive executor after the final possible switch. Wait through
   interruption until termination, close all log and control handles and
   restore interrupt status. Report the first recorded failure as the
   cause of LogException and attach subsequent failures as suppressed
   exceptions. A previous fatal switch already reported to a foreground
   caller can leave only the failed state to report.

A stopped instance cannot restart. A repeated shutdown skips cleanup.
The [server](main.md) propagates failures and releases its database lock.
A permanently stuck storage call can still block shutdown. The archive
wait interval is no deadline for closing handles owned by active workers.

TestWalCrash pauses a force with a queued flush and an accepted successor,
reopens the drained image, fails a final force, interrupts an archive wait,
blocks a cleaner and combines a scheduled force failure with a close error.
Existing switch and archive fault tests also require shutdown to report a
terminal error. For a native port, keep the manager alive until all callers
have returned, including rejected waiters. Join workers before destroying
locks or freeing buffers and file handles.

## WAL-013 Reader lifetime and cleanup

The [original probe](#follow-up-probes) lost the second record in file 1
when the checkpoint moved to file 2. The cleaner knew the recovery limit
but had no way to discover a scan between calls to getNext().

The manager registers each scan under the lifecycle write lock. Each
deletion takes that lock separately and checks the published recovery
limit and every scan. A direct read holds the shared lock through archive
handle close. Thus a delete cannot race an open handle, and a scan can
register between deletions. A slow delete can delay reads, scan registration
and checkpoint registration for the duration of that deletion.

- Forward scans retain the file of the next physical record and all later
  files. This includes a marker until the scan crosses it. The next LSN is
  volatile and only advances, so observing an older value is conservative.
  At the current tail, null allows polling for subsequent appends.
- Backward scans retain all remaining history. They may need file 1 even
  when starting in the newest file. Reaching the original beginning
  releases the scan automatically.
- Explicit close and read failure release either scan. Close is idempotent.
  Shutdown clears registrations. An archive already lost before registration
  cannot be recovered. Opening a missing archive raises LogException with
  the storage failure as its cause.

The cleaner visits completed archives in ascending order, remembering
the last successful deletion only in memory. It retries a failed deletion
on the next pass. Restart can revisit absent files. No reader state or
cleanup cursor changes the control file format. No archive quota exists.
A slow or abandoned reader can fill storage. Surface storage failures
and preserve retained history. A future quota needs an explicit policy.

TestWalCrash reproduces the two-record failure across slot reuse, follows
the marker into the next file, checks backward and overlapping readers,
tests expired history and failed scan release, and pauses an individual
read at handle close while cleanup waits.

For a native port, own registrations within the manager, publish cursor
progress atomically and unlink registrations before freeing them. Keep the
manager alive until callers finish. A returned record owns its data and
does not extend the lifetime of an archive handle.

## WAL-014 Bounded append buffers

At `f65c3189`, pause the first force with two full 64-byte buffers and
`log.buffer.limit=1`. Queue 16 inserters, each with a 36-byte payload and
28 bytes of framing. All requested a flush of the same prefix. After the
force resumed, each appended without rechecking capacity. The manager
held 16 buffers. The same race broke the flush-before-insert policy at zero.

For a configured or derived threshold T, the manager now owns at most
`max(1, T) + 2` log buffers, including all writes in flight. With positive
T the append lock admits one insert at a time from at most T buffers.
A switch may consume one new buffer for its marker and another for the
record. Both fit individually. The check precedes both allocations, so
the inserter never waits halfway through a switch. Zero still forces the
previous prefix before every insert and leaves one current buffer.
This bound covers the buffer arrays. Caller data, per-record indexes and
other temporary allocations are outside the byte calculation.

One producer releases the append lock and requests a flush. Others
wait on the buffer condition while over the threshold. When a buffer
retires after I/O, newly available capacity can be used before the whole
batch finishes. Every producer rechecks admission after regaining the
lock. A transient force failure reaches the producer that requested it
and allows another to retry. An interrupted condition wait restores the
interrupt flag and fails before publication. Shutdown and worker failure
wake waiters. A stalled storage operation can still block progress, and
no per-caller deadline or FIFO ordering is guaranteed.

Six TestWalCrash cases cover 16 queued producers at thresholds zero and
one, recovery of exact-fit records, reuse of capacity during a paused
force, interruption, retry and shutdown. A 1,328-byte buffer test reaches
the three-buffer bound with a separate marker and successor, and rejects
an oversized record before forcing or changing the log.

For a native port, keep in-flight buffers charged until the writer drops
its last reference. Test the capacity predicate under the append mutex
after every wakeup. Keep the condition and mutex alive until all waiters
have returned.

## First-pass tests

[TestWalContract](../../projects/simpledbm-rss/src/test/java/org/simpledbm/rss/impl/wal/TestWalContract.java)
uses the public WAL operations after factory setup. It checks three behaviours.

- Read the supplied byte range after the caller reuses its array, without
  requesting a flush.
- Flush through a specified record, allow a larger batch and verify that an
  older request cannot move the reported durable LSN backwards.
- Verify that the logical file index actually changes, then reopen after clean
  shutdown and check an earlier direct read and inclusive scans in both
  directions across the boundary.

The existing 20 focused tests passed on JDK 25. With the three new tests,
all 23 passed. The new class also passed ten consecutive runs with assertions
enabled. Reproduce the focused suite from the repository root with

```powershell
mvn -B -f build/pom.xml -pl :simpledbm-rss -am "-Dtest=TestWalContract,TestLsn,TestLogManager,TestTransactionManager2,TestBufferManager" "-Dsurefire.failIfNoSpecifiedTests=false" test
```

These tests observe reported durability and clean restart. Background writes
can still occur. Proving physical persistence and crash recovery requires the
fault tests above. No production code or file format changed in this pass.

## Storage fault tests

[CrashStorage](../../projects/simpledbm-rss/src/test/java/org/simpledbm/rss/impl/wal/CrashStorage.java)
keeps separate visible and durable bytes per file. Synchronous writes
persist immediately. Buffered writes persist only on a successful force
of that file. Capture the durable image **before** shutdown and reopen it
with a fresh manager. Immutable file contents isolate the image from later
cleanup. The model assumes atomic individual writes and persistent file
names. It does not model torn sectors, directory loss or device behaviour.
The portable test inputs are the ordered file operations, pause or failure
point, acknowledged LSNs and expected payloads.

[TestWalCrash](../../projects/simpledbm-rss/src/test/java/org/simpledbm/rss/impl/wal/TestWalCrash.java)
checks the storage model, synchronous crash recovery and failure of the
outgoing force. A failed force propagates to the caller without acknowledging
the successor. Retrying the flush succeeds in this specific case.

The switch test uses 2,048-byte files and buffers, four slots and a buffer
limit of three. Each 1,300-byte payload occupies a separate logical file.
After forcing record 1, pause the writer just before it writes the header
of file 2. While that flush is pending, a second thread appends and reads
`(3, 17)` and `(4, 17)` without issuing any storage operations. Resume the
writer, flush through file 4 and recover all four payloads from the durable
image. This demonstrates progress at this particular switch boundary.
It does not establish a strict memory bound or progress at every lock wait.

Both the buffered recovery and interrupted switch checks run by default.
Run the crash suite from the repository root with

```powershell
mvn -B -o -f build/pom.xml -pl :simpledbm-rss -am "-Dtest=TestWalCrash" "-Dsurefire.failIfNoSpecifiedTests=false" test
```

| Finding | Crash point | Result on `c2958f94` |
| --- | --- | --- |
| WAL-001 | Take the synchronous image at the paused header write. The control files already select the successor. | Restart rejects the old header of `./a.1` with `SIMPLEDBM-ERW00013`. Even the previously acknowledged first record is inaccessible through normal startup. |
| WAL-003 | Start from a synchronously formatted log, reopen with buffered writes, append three bytes and flush through `(1, 17)`. | The manager reports `(1, 17)` durable. Restart returns `(0, 0)`. No switch or archive work is required to lose this record. |

## WAL-005 Honour explicit flush requests

On `5e98df0a`, with `log.disableFlushRequests=true` and no pending
checkpoint, eviction wrote a page at LSN (1,17) while the recovered WAL
was empty. Cleaning bypassed an injected force failure and returned
success. Both paths already called `flush(pageLsn)` before storing the
page. The WAL silently skipped the request.

The same public method serves page writes, transaction barriers and
checkpoint publication. Always honour the request. Existing configurations
still load and a true value generates a warning. The deprecated
`getDisableExplicitFlushRequests()` reports false. Deployments that
previously skipped forces may see higher commit latency. A future
relaxed commit policy would need separate recovery tests, especially
for a durable prepare without an end record.

`TestWalCrash` uses a one-frame buffer pool and the real page manager
with synchronous page storage and a buffered WAL. Eviction must leave
the page's record readable on restart. A failed force during cleaning
must leave the page dirty and issue no page write. Retrying must make
both the page and its record recoverable.

All 33 crash tests passed 20 consecutive runs with assertions enabled
and two active processors on JDK 25. Maven passed 9 common and 283 RSS
tests. The storage test skipped its symbolic link check because Windows
denied the required privilege.

For a native port, propagate force errors to the buffer manager before
starting the page write. Keep the dirty frame available for retry.
The storage layer must honour the force. Buffered storage with
`noforce` remains a separate risk.

## WAL-008 Force the log before format writes

On `218f11ba` the free space manager stored newly formatted pages
directly while their log records could still be in memory. The buffer
manager's WAL check happens too late for these writes. Deferring them
until eviction or cleaning would delay allocation errors beyond the
operation that requested the space.

Keep each immediate write and call `flush(formatLsn)` first. A failed
flush prevents the store. Both failures propagate to the caller. This
can cost one WAL force per new page. A future batching scheme must
preserve error reporting during allocation and protect the frames until
the writes complete. The [FSM tests](fsm.md#immediate-page-formatting)
cover ordering, failure, abort, retry and restart.

## WAL-009 Flush interval and buffer threshold

On `76cc8f4a` the scheduler received 60,000 seconds (16 hours and
40 minutes). The factory also calculated the flush threshold before
parsing the group size, so it stayed at 20 for a three-file group.
The [original developer guide](../html/_sources/developerguide.txt)
and [database API guide](../html/_sources/database-api.txt) specify
six seconds and ten buffers per file in a group.

Both the writer and archive cleaner now use a six-second initial delay
and repeat delay by default. An explicit positive `log.flush.interval`
still uses seconds. Upgrading with no override can therefore make
eligible archives disappear sooner. The checkpoint retention rule
is unchanged.

At startup, use ten times the file count in the validated control
file unless the caller supplied `log.buffer.limit`. Two groups of three
files share one buffer pool with a default threshold of 30. The caller
can omit the creation settings on reopen. The obsolete version 1
interval and buffer count fields remain in place for compatibility.
Neither controls runtime policy.

The existing pressure check runs before insertion. With one record
per buffer, a threshold of 20 allows 21 buffers and the next insert
requests a flush. Zero requests a flush before every insert. The
factory rejects negative thresholds and non-positive delays before
creating files. [WAL-014](#wal-014-bounded-append-buffers) bounds the excess.
For a native port, resolve the policy before publishing the manager,
keep time units explicit and release the append lock before waiting
for a pressure flush.

`TestWalCrash` records both scheduler registrations and invokes the
writer directly. Tests cover default and overridden delays, invalid
inputs, two-file and mirrored three-file logs, and explicit thresholds
of zero and two. Each pressure test fits all records in one file so
a switch cannot account for the observed force. Both default tests
that exposed the bugs failed before the fix. All 41 crash tests passed
20 consecutive runs with assertions and two active processors. The
isolated JDK 25 build passed 9 common and 295 RSS tests. Windows denied
symbolic link creation, so the storage test skipped that check internally.

## WAL-010 Repeated buffer scans

The concurrent B-tree tests use a 5 MiB buffer and previously suppressed
transaction flushes. At `764737e9` each targeted flush walked the oldest
buffer's ordered map from the beginning, skipping records below
`durableCurrentLsn` while holding the buffer and anchor locks. Flushing
after every insert visits n(n+1)/2 entries as a single buffer fills.

On this Windows machine, `TestBTreeManager` took 1,793 seconds after
WAL-005 compared with 69.5 seconds in the preceding run. The three
concurrent workloads took 570, 592 and 619 seconds respectively.
This comparison includes the additional physical writes and forces as
well as the scans. It cannot isolate their individual costs.

A local JDK 25 timing probe used two active processors, a fresh
`TreeMap<Lsn, LogRecordBuffer>` per run and consecutive 100-byte records
starting at (1,17). After each insert, sum the lengths from the current
record inclusive, checking the final total equals 100n. Compare filtering
the full map with iterating `tailMap(durableCurrentLsn, true).values()`.
After 100 alternating warm-up runs of 1,000 records, the median of five
runs per method was as follows.

| Records | Full scan | Start at cursor |
| ---: | ---: | ---: |
| 160 | 0.060 ms | 0.020 ms |
| 10,000 | 294 ms | 1.66 ms |
| 50,000 | 25,011 ms | 10.0 ms |

This measures insertion and traversal alone, with the Maven suite running
concurrently.

### File-backed benchmark

[WalFlushBenchmark](../../projects/simpledbm-rss/src/test/java/org/simpledbm/rss/impl/wal/WalFlushBenchmark.java)
times 20,000 successive insert and flush calls on a fresh WAL per trial.
Each 72-byte payload occupies 100 bytes in a 5 MiB file, keeping switches
out of the measurement. Both versions used `rws` and `force.true` on the
same Windows filesystem, JDK 25.0.1, assertions and two active processors.
Run the benchmark's `main` on the RSS test classpath with
`-ea -XX:ActiveProcessorCount=2`. Use the same benchmark source on both
revisions. The harness warms up with 2,000 records and alternates the two
buffer sizes for three trials each. No Maven suite ran during these trials.

| Buffer | Full scan, median (range) | Start at cursor, median (range) |
| --- | ---: | ---: |
| 16 KiB | 9.656 s (9.354–9.879) | 9.624 s (9.438–9.650) |
| 5 MiB | 19.349 s (18.616–19.519) | 9.662 s (9.581–9.758) |

The large-buffer median fell by 50%. The small-buffer difference was
within run-to-run variation. The storage and transaction protocols are
unchanged.

### Cursor and retry rules

The existing ordered map provides an inclusive lower bound. Seeking
to `durableCurrentLsn` costs O(log n) before visiting the new records.
The cursor is the next physical byte after the forced prefix. An exact
match is the first record to write. After a forced end marker the next
key may be in the successor file. A fully forced older buffer yields an
empty view and remains eligible for release. The flush still checks the
requested upper bound and publishes any eligible checkpoint.

The view stays inside the buffer and anchor locks. A native port can
use a lower-bound search or a buffer offset with the same semantics.
Advance the cursor only after all required forces succeed. Keep the
buffer alive until its writes complete.

`testFlushResumesAtCursorAcrossBuffers` verifies the write offsets and
forces with a queued second buffer and a repeated older target. Existing
tests cover retries after a successor force fails in the same buffer,
sealed tails and checkpoint publication with already durable records.
All 44 focused tests passed. The 34 crash tests passed 20 consecutive
runs with assertions and two active processors.

### Full regression run

With the cursor change, all 43 `TestBTreeManager` tests took 444 seconds
compared with 1,793 seconds at `764737e9` on the same machine. The three
concurrent workloads took 125, 123 and 185 seconds in the same order as
above. Both runs honoured explicit flushes. This is a single suite run
per version, so use the repeated file-backed trials for the more
controlled comparison.

Maven passed 9 common and 284 RSS tests on JDK 25. Windows denied
symbolic link creation, so the storage test skipped that check internally.

## WAL-006 Publish only complete checkpoints

On `af817353`, a switch between checkpoint begin B and end E wrote B to
the control files before E reached disk. Losing the force of E made
restart select (2,17) instead of the complete checkpoint at (1,17).
The cleaner could also delete file 1 as soon as the setter advanced the
oldest interesting LSN, even before the flush started.

The [transaction manager](tx.md#checkpoint-record-ordering) excludes
other inserts while it appends B and E and registers the checkpoint.
The WAL captures the last inserted LSN at registration. It keeps this
target, B and the recovery low water mark together in memory. Switch
and archive snapshots continue to use the published pair.

A flush checks the durable record position against the target, including
when another flush already forced E. Under the control writer lock it
encodes the proposed pair, forces each control copy and then installs
both values under the anchor lock. A failure leaves the previous live
pair and the pending request available for retry. If only the first copy
reached disk, version 1 restart may already select the new checkpoint.
Both records are then durable and the older history is still available.

For a native port, keep the three pending LSNs by value under the control
writer lock. Only the presence flag needs an atomic read outside that
lock. The flusher owns the encoded bytes until all writes complete.
The anchor lock is released during I/O. No disk fields were added.

`TestWalCrash` checks a failed end force across a two-slot switch, cleanup
before and after retry, a short flush with the legacy setting enabled,
a recovery file older than B, and failure of the second control force
after E was already durable. These cases cover checkpoint retention.
[WAL-013](#wal-013-reader-lifetime-and-cleanup) also protects independent readers.

All 31 crash tests passed 20 consecutive runs with assertions enabled
and two active processors on JDK 25. Maven passed 9 common and 281 RSS
tests. Windows denied symbolic link creation, so the storage test
skipped that check internally.

## WAL-001 Prepare the successor before publication

On `441fe0d9` the interrupted-header test still reproduced
`SIMPLEDBM-ERW00013`. The writer now reserves a particular unused slot
under the mapping lock, then releases the lock. In every group it
writes the 17-byte header and clears the 12 bytes for the first record
length and LSN in the same operation. Each copy is forced before any
control file can name the successor. This adds one force per group per
switch. The layout and first record offset are unchanged.

The control writer serializes a proposed mapping without exposing it to
readers. After forcing every control copy it installs only the slot and
index changes. Appends made during publication retain their positions.
Archive and checkpoint writers take the control-write lock before the
short mapping lock. A failed switch stops the writer. A queued archive
update must not overwrite a partially published control image.

The flush writer owns the reserved slot until publication or failure.
The reservation is volatile. If the old control copy survives, restart
ignores the prepared bytes. If the new one survives, the successor has
a valid header and can be empty. No recovery path guesses how to repair
an already inconsistent database left by an older writer.

The regression tests cover the following cases.

- Pause at the header write and separately at the final control force.
  In both cases the old mapping stays visible and an inserter reaches
  logical file 4 without storage I/O.
- With two groups, two control copies and two slots, capture an image
  before each header, control and data write and force, plus one after
  acknowledgement. For both storage modes, reopen all 13 images, verify
  the first record, append the second if absent, switch to file 3 and
  restart again. Check forward and backward scans.
- Fail the second group's header force and reopen using the old mapping.
  In a one-slot pool verify that the first record prefix was cleared on
  reuse. Distinguish a failed first data force from a failed header force.

All 28 crash tests passed 30 consecutive runs on JDK 25 with assertions
enabled and two active processors. The full Maven build passed 9 common
and 277 RSS tests. Windows denied symbolic link creation, so the storage
test skipped that check internally. The crash tests exercise startup using the
first control copy and data group. They do not establish mirror repair,
atomic sector writes, or safe publication of a pending checkpoint
(WAL-006).

## WAL-002 Resume archiving after restart

On `f5061b60`, the two-slot test crashed after the writer forced the
successor but before the worker forced archive 1. Startup counted the
full slot against capacity and never resubmitted its job. The test
timed out waiting for the archive to resume. A later archive could
also have skipped the missing file because the first job established
its own starting index.

Startup now checks the online range against the published archive
boundary before scanning can rewrite the controls. A gap, duplicate
index or inconsistent slot mapping fails startup. The single worker
receives the reconstructed requests in logical order before new
switches are admitted. An unpublished archive can be copied again
from its full slot even if the archive name already exists.

The writer waits on a condition for a specific reusable slot or an
error. The worker drains online readers under the slot lock, redirects
reads to the forced archive and adds the slot to the free queue only
after forcing all control copies. The live `UNUSED` flag alone does
not confer ownership. A failed archive control update stops a queued
control writer and wakes a writer waiting for capacity. A checkpoint
force failure now releases the control-write lock in a `finally` block.
Retrying on another thread exercises that cleanup.

For a native port, use a bounded queue of slot numbers under the mapping
lock. A queued archive request owns its slot and logical index until
the worker completes or the manager stops. Only the flush writer removes
free slots. In a one-slot or legacy archive-first handoff, require the
outgoing marker before resuming without a current slot.

The tests cover the default two slots, wrapped full files 3 and 4 in a
three-slot pool, a second crash after the next switch, an unpublished
archive, a control image with a gap, worker failure with and without a
spare slot, and a crash after releasing the sole slot. All 15 regular
`TestWalCrash` cases passed 60 consecutive runs with assertions enabled
and two active processors. The full JDK 25 Maven run passed 9 common
and 264 RSS tests. Windows denied symbolic link creation, so the storage
test skipped that check internally. The optional interrupted-header
probe reproduced only WAL-001.

The condition handles reported worker failures. It cannot interrupt
a storage call that never returns.

## Recovery at a file boundary

On `78f07ac2`, both an unmapped successor and an empty mapped successor
made restart return the internal marker at `(1, 1345)` as the last record.
An injected read error also allowed startup to succeed with a shorter
history. The three regression tests failed before the fix.

For a 1,300-byte record in a 2,048-byte file the positions after restart
are now as follows.

| Position | Example | Purpose |
| --- | --- | --- |
| Last data record | `(1, 17)` | Public maximum and durable LSN at restart. |
| Physical predecessor | `(1, 1345)` | Link from the next append to the end marker, which links back to the data record. |
| Next append | `(2, 17)` | First record after the successor header. The writer switches on flush if file 2 is unmapped. |

The physical predecessor is a value reconstructed during startup. It
requires no on-disk field or reference to a live buffer. Older control
copies that name a marker are handled by checking its predecessor.
The scanner stops immediately after a marker in the last mapped file.
If the successor is mapped it continues there. Tests restart twice,
append again, check the physical link, force, restart and scan both ways.

Only the active file beyond the recorded prefix can end in empty space.
An all-zero prefix, physical EOF after a record or confirmed short zero
padding can terminate the scan. After slot reuse a shorter logical file
can also leave arbitrary old bytes after its first record. A different
logical index there is treated as stale. A matching record with
a bad checksum, a required but missing record or a storage exception
stops startup before it rewrites controls. A damaged final record with
a matching identity therefore requires investigation even when its
append may have been unacknowledged.

Zero data bytes denote an internal marker. Validate the supplied prefix
before changing positions, including when a bad length would cause a
switch. Limit disk reads by the remaining file space and reserve room
for a marker. Only new appends must fit the current buffer. Allocate new
files to the configured file size. An older 512-byte allocation for a
2,048-byte file can leave seven padding bytes at offset 505. Tests cover
that exact case, reopening with smaller buffers and stale bytes after
reuse of a two-slot log.

On 14 December 2026 all 24 regular crash tests passed 60 consecutive
runs with assertions enabled. The JDK 25 Maven build passed 9 common
and 273 RSS tests. Windows denied symbolic link creation, so the storage
test skipped that check internally. Only WAL-001 failed with the extra
interrupted-header probe enabled.

### WAL-004 Reused slot recovery

At `b7f5ea59`, force file 1 and then file 2 in a single physical slot.
The switch controls name file 2 but do not yet cover its first data
record. Change only that record's index from 2 to 1. Restart accepted
an empty file 2 and rewrote controls despite the successful force.

**First record.** Current writers clear the 12-byte length and LSN at
offset 17 before publishing the slot. Earlier version 1 writers replaced
only the file header. An untouched old body therefore starts at a known
record boundary. For a different index at this offset, require a positive
archived index, the correct offset, a bounded nonempty record and a valid
checksum under the stored identity. Only then treat it as an empty
successor. Invalid candidates fail before control publication.
`testDamagedFirstIndexInReusedSlotStopsRestart` covers old, zero and
future indexes. `testLegacyEmptySlotWithIntactOldFirstRecord` restores
the previous body and verifies restart, append and reverse traversal.
An all-zero first prefix still denotes an empty file. Damage that
reproduces that prefix can remain undetected.

**Later records.** `testVersionOneCanHaveIdenticalShortAndDamagedTails`
constructs two histories using the same one-slot WAL.

1. File 1 contains a 1,300-byte payload. Reuse its slot for file 2 and
   force an 800-byte payload at (2,17). Capture the durable files.
   Offset 845 now falls inside file 1's old payload.
2. Append and force a one-byte record at (2,845). In a second crash
   image flip one index bit from 2 to 3. The original payload was chosen
   to contain exactly these 29 bytes, including the original checksum.

The test compares every durable file name and byte, including the archive
and controls. The images differ before the bit flip and match afterwards.
Even reconstructing the expected index and checking the checksum would
flag the valid shorter log. Rejecting every such suffix would prevent
some valid databases from reopening. The existing later-tail rule remains
in place, with a risk of silently losing acknowledged work after corruption.

**Design decision deferred.** To detect this loss while accepting valid
shorter logs, preserve independent durable evidence of the required prefix.
One option is to publish the existing control positions after forcing each
batch and before acknowledging it. That adds control I/O and requires a
policy for torn or divergent control copies. A native port must order
publication and acknowledgement explicitly. No new writes, file format
or control selection rules are introduced here.

The 65 WAL crash tests passed 20 consecutive runs with assertions enabled
on JDK 25. The targeted Maven run passed 150 RSS tests.

## WAL-003 Force data and control files

The writer groups consecutive records from one buffer by logical file.
It writes the group to every configured copy, then calls `flush()` on each
copy before publishing progress. The writer holds the flush lock during
I/O and takes the anchor lock only to publish the result. An outgoing
file has already been forced when the switch starts. There is no second
force at that boundary. A large flush spanning buffers can still require
several forces per file. Measure this cost before changing the batching.

Two positions matter during a retry. The physical cursor
(`durableCurrentLsn`) points just past the forced bytes, including any
end marker. The published `durableLsn` advances to the last data record
in the successful write. If forcing a successor fails, the buffer stays
available. Retrying skips the completed portion even when the two files
share one buffer. Keep both positions and the buffer lifetime explicit
in a native implementation.

The first full regression run captured an archive update between the
separate writes of a control header and body. The first control copy had
a new checksum and an old body. Restart failed with `SIMPLEDBM-ERW00011`.
The writer now submits both parts in one write with the existing layout
and flushes each copy. This closes that gap in the model. A real device
can still tear a write and startup still reads only the first copy.

A failed checkpoint control force leaves the update pending,
even if the end record was already forced. An exception during the
physical switch can leave a partially changed mapping. The manager then
rejects further flushes, including queued requests. This does not repair
the restart window in WAL-001 or establish checkpoint ordering in WAL-006.

Before the fix, tests on `fd2d8052` reproduced loss of a buffered record,
missing forces on a second group and a successor, and an unreadable
control header after buffered creation. Regression tests cover those
cases, retry of the second checkpoint control copy and failure of a
control force during the switch. The tests model storage calls. They
cannot provide durability with buffered `noforce`. [WAL-005](wal.md#wal-005-honour-explicit-flush-requests)
covers the separate issue of skipped flush requests.

All eight regular `TestWalCrash` cases passed 100 consecutive runs with
assertions enabled on JDK 25. With the additional crash probe enabled
only WAL-001 failed, reporting `SIMPLEDBM-ERW00013`.
The full Maven rerun passed 9 common and 257 RSS tests. Windows denied
symbolic link creation, so the storage test skipped that check internally.

## Candidate design

See [WAL-DESIGN.md](WAL-DESIGN.md) for the proposed native implementation,
open durability decisions, milestones and effort estimate.

**Recommendation for the eventual rewrite.** Allocate a fresh file for
each successive logical file index in each group. Keep the existing
file-index and offset LSN. Assign LSNs in memory and allocate space on
demand as the writer creates or extends files. The [replacement interface](WAL-INTERFACE.md)
requires no preallocation. Measure rollover latency on the intended NVMe
storage before adding a reserve.

The [WAL-004 paired images](#wal-004-reused-slot-recovery) give a
correctness reason to prefer this design. Allow files to grow as written.
Any unwritten regions within a file must read as zeros. No previous generation can leave
payload bytes at the tail. An unexpected file index in a nonzero record
header must stop recovery. A torn append can still look like corruption,
and an acknowledged record lost to zeros can still look unwritten.
Distinguishing those cases reliably requires independent durable evidence.

Stable names eliminate circular slot tracking, logical-to-physical
remapping and the need to copy a sealed file just to free a slot. A newly
created file alone cannot establish a valid continuation after restart.
Define how the header, end marker, directory entry and control state
become durable before relying on the successor. Test every intermediate state.

Seal completed segments in place. Readers can locate them by LSN throughout
their lifetime. Keep optional copies to separate archive storage independent
of the normal switch. Retire a segment only after a durable checkpoint and
recovery low-water mark allow it, active readers have released it and any
required archive copy is safe. Specify the disk budget, space exhaustion,
allocation failure and shutdown behaviour. A slow archive can still exert
backpressure when retention or capacity requires it.

Keep existing storage groups in the Java reference. Start the native
prototype with one local copy. Decide how to support mirrored groups and
migrate old control files and partially filled circular logs before replacing
an existing deployment. A stable LSN encoding alone does not make the two
layouts interchangeable.

## Evaluation and portability

Use the same replayable append, flush, scan and crash scenarios for both
implementations. Start with tiny segments and a deliberately stalled archive
worker. Check forward scans, direct reads for undo, durable prefixes and
repeated restart. Backward scans remain a Java compatibility test only.
Identify expected outcomes independently of the current code.

Benchmark the existing and candidate implementations with identical storage
and durability settings before replacing the current one. Measure commit
latency at rollover (including p99 and worst case), throughput, bytes written,
space retained and restart time. Compare on-demand allocation with background
preparation to determine whether the reserve pays for itself.

For the future native port, specify who owns buffers and file handles, how a
reader pins a segment, and how shutdown cancels or drains outstanding I/O.
Record byte order, checksum coverage and persistence ordering independently
of JVM or filesystem-specific behaviour.
