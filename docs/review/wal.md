# Write-ahead log review

[Review plan](REVIEW-PLAN.md) | Consumer review complete, redesign after `tuple`

## Boundary

The [WAL API](../../projects/simpledbm-rss/src/main/java/org/simpledbm/rss/api/wal/)
exposes a logical stream. Its 13 `LogManager` methods cover lifecycle, append,
read, scans, flushing, checkpoints and LSN queries. The server constructs
`LogFactoryImpl`. Callers do not need to know a physical slot number.
An LSN stores a logical file index and offset as two integers. Preserve this
representation, the record format and the public contracts during the review.

## What callers rely on

These observations guide the remaining package reviews. The transaction
protocol and the physical layout are separate decisions.

| Caller | Current behaviour | Check during package review |
| --- | --- | --- |
| `Server` | Starts the log before buffers and transactions, shuts them down in reverse order and exposes `getLogManager()`. | Keep WAL available through final page writes. Drain background work before closing storage. |
| `pm`, `sp` | `Page` stores an eight-byte LSN in the page header. Slotted pages inherit it. | Round-trip the LSN through page I/O and compare by value after reopening. |
| `BufferManagerImpl` | An update or exclusive fix can capture `getMaxLsn()` before the page changes. A page write calls `flush(pageLsn)` first. | Return a complete published record for the recovery starting point. A failed force must prevent the page write. |
| `TransactionManagerImpl` | `doLogInsert` serialises a record and assigns the returned LSN. `BaseLoggable` stores previous-transaction and undo-next LSNs separately from the WAL's physical predecessor. | Interleave two transactions across rollover and follow both undo chains, including compensation records. |
| `FreeSpaceManagerImpl` | Logs page changes via transactions and container opens via `logNonTransactionRelatedOperation`. The constructor accepts a log manager but does not use it directly. | Replay container opens before operations that need those containers. |
| `BTreeIndexManagerImpl` | A structural change such as a split can stamp several pages with one LSN. | Persist only a subset of the pages, restart and repeat redo. Check the LSN reference comparison in `undoDelete` with separately deserialised equal values. |
| `TupleManagerImpl` | Logs a redo-only map adjustment before the data page compensation record during undo. Scans recheck the slot after a lock wait even if the page LSN is unchanged. | Force rollover between the map adjustment and compensation append. Repeat the [tuple restart tests](tuple.md#restart-coverage) and verify payload, links and map entries. |
| `DatabaseImpl` outside RSS | Table creation uses virtual page (0, 0) for logging. | Include table creation in integration tests. Avoid assuming every record corresponds to a distinct physical data page. |

For a transaction with logged updates, `prepare` normally requests a flush
of `TrxPrepare`, then `endTransaction` requests another for `TrxEnd`. A
read-only transaction without pending actions avoids this work. Abort forces
`TrxAbort` before undo. Savepoint rollback requests a flush through the
transaction's last LSN.

Group commit can share work across callers. The second request from one
commit follows completion of the first. Measure physical forces per commit
alongside latency. The [transaction review](tx.md#follow-ups-and-portability)
retained both barriers pending a restart test between prepare and end.
Commit holds the transaction manager latch in shared mode, so the writer
must be able to finish without taking that latch exclusively.

## Requirements for the replacement

### Buffered append and group commit

- Keep the normal append path in memory. Assign an LSN, copy the variable-length
  record into WAL-owned storage and publish the complete record in order.
  The caller may reuse its input array on return. File allocation, archive
  work and disk waits must stay outside the append lock.
- Wake the writer on buffer pressure, a periodic deadline or an explicit
  flush request. Bound memory use. If the writer falls behind, wait for
  sufficient free space without holding locks needed by the writer. The
  current `insert` calls a full foreground flush when over the buffer limit.
- Track the last completely published record, highest requested flush target
  and last durable record separately. A record LSN names its start. Durability
  through that LSN requires the entire record and all preceding records.
- Let concurrent callers share a flush. Capture a finite batch, write and
  force it, then advance the durable LSN and wake all satisfied waiters.
  A request arriving during I/O must remain pending if the batch did not
  cover it. Fail affected waiters on I/O error. Never report an unforced
  record as durable. Test that appends can continue while a force is stalled
  and buffer space remains.
- `flush(lsn)` is also the buffer manager's write-ahead barrier before
  `pageFactory.store(page)`. If relaxed commit is supported, keep it separate
  from that barrier. The existing `log.disableFlushRequests` option can skip
  both callers' requests when the anchor is clean. Test this explicitly.

The [buffer review](bm.md) exercised failed flushes and stores with an
instrumented log and page manager. If `flush(pageLsn)` throws, the page
must remain dirty and no data write may start. A later write attempt must
request the barrier again. BM-004 and BM-007 also affect retention. Include
a pinned dirty page at checkpoint and a clean update fix followed by a much
later modification in the rollover and restart tests. The buffer tests
cannot establish physical durability or rule out WAL-005.

### Recovery scans and direct reads

Recovery is a primary consumer of the WAL. Preserve these access patterns in
[TransactionManagerImpl](../../projects/simpledbm-rss/src/main/java/org/simpledbm/rss/impl/tx/TransactionManagerImpl.java).

| Operation | Required behaviour |
| --- | --- |
| Checkpoint and analysis | Start a forward scan at the checkpoint LSN, inclusive. Read the begin and end records and continue with the same reader. |
| Redo | Open a separate forward scan at the minimum recovery LSN of dirty pages. This can precede the checkpoint. |
| Restart undo | Read individual records by LSN, following transaction and compensation links across segments. |
| Normal rollback | Read records by LSN even if they are still buffered and have never been forced. |

Analysis and redo each capture a durable upper bound. Honour that bound
even if recovery appends new records. Keep backward scanning available
through the public API. Restart undo does not use a sequential reverse scan.
Both scan directions must hide physical end markers and cross segment
boundaries without skipping or duplicating logical records.

The checkpoint retention boundary accounts for the checkpoint begin record,
dirty page recovery LSNs and the first LSN of each live transaction. Do not
retire older segments on the strength of a pending checkpoint. The checkpoint
end record and the control state selecting that checkpoint must be durable
before the new boundary takes effect.

The current readers have empty `close()` methods. Analysis and redo do not
close them. Before introducing reader-owned buffers, file handles or segment
pins, define the release protocol and update those callers to close readers
on success and failure, including failures while reading the checkpoint.

Test a long transaction and a dirty page that both predate a checkpoint.
Force rollover between checkpoint begin and end, crash and restart. Verify
that redo can start in the older segment, undo can reach the transaction's
earlier records and a second restart produces the same logical state.

### Record boundaries

Today the encoded record must fit both one log buffer and one segment's
usable space. The writer leaves an EOF marker and advances to the next
segment if the remaining space is insufficient.

Treat the two limits independently. First allow a record to occupy multiple
memory buffers while preserving the existing disk format and one logical LSN.
Specify how an append larger than the whole buffer pool is rejected or
handled without waiting for space that can never become available. Measure
unused segment tails and actual record sizes before deciding on disk spanning.
If spanning is needed, specify continuation framing, checksums, backward
scans, retention of the first fragment and recovery after a partial write.
Test exact fits, one-byte overflow, rollover and interrupted writes.

### Retention, archiving and replication

Local recovery must work without an archive service or remote replica.
Retain every segment needed by recovery and active readers. The current
archive copy is part of normal slot reuse and historical reads. Its existence
alone does not establish a requirement for long-term archival.

| Capability | Purpose | Decision before implementation |
| --- | --- | --- |
| Local log groups | Multiple storage copies of active WAL | Which copies must be durable, and what happens if one fails? |
| Archive | Preserve history beyond local retention, for example to replay from a backup | Which backup or recovery point sets the retention boundary? |
| Asynchronous replica | Maintain a second copy without delaying normal commits for remote I/O | How much lag is acceptable, and how does a replica catch up after local deletion? |
| Synchronous replica | Require a remote acknowledgement before reporting commit success | Must the remote copy be received, forced or applied? What happens during an outage? |

For the first implementation, keep the local durability
contract and existing log groups. Defer remote replication and optional
archive export until the recovery objectives are defined. If a future
consumer needs old WAL, track its progress separately from local durability
and define a bounded retention or resynchronisation policy.

## Existing switch protocol

In [LogManagerImpl](../../projects/simpledbm-rss/src/main/java/org/simpledbm/rss/impl/wal/LogManagerImpl.java),
`insert` assigns LSNs and inserts an end marker when the next record will
not fit. The flush path performs the physical switch later. It flushes the
current groups, marks the slot full, submits an archive request and waits
for a free slot. It persists the new mapping and rewrites the slot header.
The archive worker copies group zero into a numbered file, flushes it,
updates the mapping and releases a permit. Reads use the archive boundary
to choose between a numbered archive file and a mapped slot.

Preallocation keeps file creation off the normal switch path. The fixed pool
also makes flush progress depend on the archive worker when the pool fills.

## Risks to reproduce

These are source inspection findings. No fault-injection tests have run yet.

| ID | Priority | Evidence and proposed test |
| --- | --- | --- |
| WAL-001 | High | `logSwitch` calls `updateLogAnchors` before `resetLogFiles`. Stop between the two. Check whether `openLogFile` rejects the old header and prevents restart. Repeat between header writes in mirrored groups. |
| WAL-002 | High | `setupBackgroundThreads` deducts permits for persisted FULL slots but does not resubmit their archive jobs. Restart with two slots, one FULL and one CURRENT. Force another switch under a deadline and verify every retained LSN remains readable. A later archive must never advance the archive boundary over a missing file. |
| WAL-003 | High | `handleFlushRequest_` advances the durable LSN after writes. The ordinary write path does not explicitly flush the active containers. Use a storage double that distinguishes written and forced bytes, with buffered writes and explicit forcing configured. After a successful flush, simulate losing all unforced writes. Check control files too. |
| WAL-004 | High | `scanToEof` treats every exception from `read` as end of log and writes the resulting anchor. Inject a read failure in a known durable record. Distinguish that error from an incomplete final append and verify that recovery does not silently shorten the log. |
| WAL-005 | High | With `log.disableFlushRequests=true` and a clean anchor, dirty-page eviction can bypass the requested WAL force. Use a storage double to check whether a data page can reach persistent storage before its log record. |
| WAL-006 | High | The transaction manager calls `setCheckpointLsn(begin, lowWaterMark)` before `flush(end)`. This updates the live anchor seen by the cleaner. A switch can also persist the anchor. Force rollover between begin and end, pause before forcing the end and run cleanup. Crash after the anchor write. Verify that restart can still select a complete checkpoint and read all required older records. |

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

## Candidate design

Keep one stable segment name per logical file index per group. Prepare the
next segment in the background, with a small configurable reserve. A prepared
segment is empty and must never be mistaken for a valid continuation after
restart. Define how the header, end marker, directory entry and control state
become durable before relying on the successor. Test every intermediate state.

Seal completed segments in place. Readers can locate them by LSN throughout
their lifetime. Keep optional copies to separate archive storage independent
of the normal switch. Retire a segment only after a durable checkpoint and
recovery low-water mark allow it, active readers have released it and any
required archive copy is safe. Specify the disk budget, reserve exhaustion,
allocation failure and shutdown behaviour. A slow archive can still exert
backpressure when retention or capacity requires it.

Preserve existing storage groups. Decide how old control files and partially
filled circular logs are opened before changing the layout. A stable LSN
encoding alone does not make the two layouts interchangeable.

## Evaluation and portability

Use the same replayable append, flush, scan and crash scenarios for both
implementations. Start with tiny segments and a deliberately stalled archive
worker. Check forward and backward scans, durable prefixes and repeated
restart. Identify expected outcomes independently of the current code.

Benchmark the existing and candidate implementations with identical storage
and durability settings before replacing the current one. Measure commit
latency at rollover (including p99 and worst case), throughput, bytes written,
space retained and restart time. Compare on-demand allocation with background
preparation to determine whether the reserve pays for itself.

For the future native port, specify who owns buffers and file handles, how a
reader pins a segment, and how shutdown cancels or drains outstanding I/O.
Record byte order, checksum coverage and persistence ordering independently
of JVM or filesystem-specific behaviour.
