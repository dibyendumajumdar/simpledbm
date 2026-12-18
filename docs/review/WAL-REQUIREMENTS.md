# Write-ahead log requirements

[RSS review plan](REVIEW-PLAN.md) | [WAL findings and design options](wal.md)

Use [WAL-INTERFACE.md](WAL-INTERFACE.md) for the replacement contract.
[R1-R7](#contract) below document the Java baseline and version 1
compatibility requirements. Backward scans, physical predecessor links
and implicit checkpoint-end registration are specific to that baseline.

**The essential guarantee is a recoverable prefix of complete records.**
A transaction can append quickly and request durability through a specific
log sequence number (LSN). A page writer can rely on the same guarantee.
After a crash, recovery must find every acknowledged record still needed
for restart, in order, even across a file switch.

## Remaining work

**Keep the Java WAL as the reference for the port.** Carry the remaining
storage decisions into the replacement design.
An inserter can already assign the next logical file index and offset
while the writer is switching physical files, provided buffer capacity
remains. The [switch tests](wal.md#wal-001-prepare-the-successor-before-publication)
demonstrate this at two I/O boundaries. Preserve that progress guarantee
when the writer allocates a fresh file on demand.

### What the first pass established

| Preserve | Evidence and limits |
| --- | --- |
| Stable LSNs, variable-length records, forward scans and direct reads for undo | [WAL-004 and WAL-007](wal.md#recovery-at-a-file-boundary) cover framing, sealed tails and read errors. Damage beyond the saved prefix can remain ambiguous. |
| File preparation, publication and reuse | [WAL-001](wal.md#wal-001-prepare-the-successor-before-publication) and [WAL-002](wal.md#wal-002-resume-archiving-after-restart) cover interrupted switches and rebuilding archive work. The storage model assumes persistent file names. |
| Forces before acknowledgement or page writes | [WAL-003](wal.md#wal-003-force-data-and-control-files), [WAL-005](wal.md#wal-005-honour-explicit-flush-requests) and [WAL-008](wal.md#wal-008-force-the-log-before-format-writes) cover local copies, eviction, cleaning and immediate FSM format writes. Keep allocation errors visible to the caller. |
| Checkpoint publication and the recovery retention limit | [WAL-006](wal.md#wal-006-publish-only-complete-checkpoints) protects the previous checkpoint until publication succeeds. [WAL-013](wal.md#wal-013-reader-lifetime-and-cleanup) protects active readers. |
| Background progress and efficient targeted flushes | [WAL-009](wal.md#wal-009-flush-interval-and-buffer-threshold) and [WAL-010](wal.md#wal-010-repeated-buffer-scans) restore the defaults and avoid rescanning forced records. [WAL-014](wal.md#wal-014-bounded-append-buffers) bounds live buffers including writes in flight. |

### Next correctness pass

[WAL-011](wal.md#wal-011-flush-completion) covers flush completion,
[WAL-012](wal.md#wal-012-shutdown-and-failure-reporting) covers shutdown
and [WAL-013](wal.md#wal-013-reader-lifetime-and-cleanup) covers reader
retention. Keep public signatures and version 1 files compatible.

[WAL-014](wal.md#wal-014-bounded-append-buffers) bounds append memory.
Storage stalls and fairness remain open. Define a deadline or cancellation
policy if a caller must have a bounded wait even when storage stops making
progress.

**Transaction recovery (R4-R6).** [TX-006](tx.md#tx-006-incomplete-local-prepare)
covers the local commit decision, archive cleanup during a long transaction,
and repeated restart during undo. Both commit forces remain in place.
Any relaxed commit mode needs a separate policy and recovery tests.

### Recovery limits and storage decisions

These questions affect what durability can be promised even if the
current switch algorithm is retained. Investigate them alongside the
correctness pass before selecting a new layout.

| Boundary | Evidence needed and decision |
| --- | --- |
| Reused tail (WAL-004) | [Paired images](wal.md#wal-004-reused-slot-recovery) prove that a shorter log and a damaged acknowledged record can have identical durable bytes. Reject invalid first-record candidates. Reliable detection later requires independent durable evidence of the required prefix. Evaluate publication cost and control-copy safety together. |
| Control copies and mirrored groups | Restart uses the first control copy and reads data from group zero. Tear a control write, lose the first copy and diverge two otherwise valid copies. A checksum alone cannot prove freshness. Define required copies, failure policy and evidence needed for safe selection or repair. |
| Archive and file-name persistence | Model loss of a newly created archive name after file force and before or after slot release. Test short writes, disk exhaustion and interruption during reuse. Specify what each supported storage backend guarantees before releasing the only remaining source. Include actual process interruption tests and state which power-loss cases remain unverified. |
| Limits and compatibility | Exercise index and offset exhaustion before publication. Preserve fixtures for existing partially filled logs, one-slot logs, archived records and repeated restart. Any new on-disk evidence or record fragmentation needs a separate compatibility and migration decision. |

### When to reconsider the design

For the eventual rewrite, [prefer fresh, monotonically numbered files](wal.md#candidate-design)
and allocate space when the writer needs it. Preallocation is optional.
Fresh files eliminate the stale payload ambiguity demonstrated by
WAL-004. Keep torn writes and loss of acknowledged data to zeros in the
recovery tests. The current version 1 layout remains in use.

First measure concurrent commit latency and physical forces with the
current transaction barriers. Evaluate group commit independently of
file layout. A read cache needs evidence of repeated reads after buffer
reuse. Compare the circular pool with [fresh files allocated on demand](wal.md#candidate-design)
only under the same durability policy, including stalled archiving,
disk exhaustion and the [measurements below](#benchmark-criteria).
Consider a layout change if the recovery guarantees require new metadata
or the existing pool fails agreed latency, throughput or space goals.
No numerical goals have been agreed yet.

Measure checkpoint, tuple and structural record sizes and unused file
tails before lifting size limits. Supporting a record across memory
buffers can preserve disk framing. Crossing files requires rules for
fragment checksums, reverse traversal, partial tails and retention.
Keep long-term export, backup replay and replication outside the local durability contract.
Define separate backup horizons, replica lag and acknowledgement
semantics if those features are requested. The current archive may
hold the only copy of required history after slot reuse. Removing that copy requires another local retention scheme.

## Scope and compatibility

Keep the [LogManager API](../../projects/simpledbm-rss/src/main/java/org/simpledbm/rss/api/wal/LogManager.java),
`LogFactory`, `LogReader`, `LogRecord`, page LSNs and existing database
formats stable. The WAL owns framing, ordering, persistence and retention.
The transaction manager owns the contents of records, transaction outcome,
checkpoint contents, analysis, redo and undo.

Local recovery must be self-contained. Support existing local groups,
control files and reads of retained legacy archives. A fixed pool of online
files and copying every full file are implementation choices. Optional
long-term archive export, backup replay and remote replication need
separate recovery objectives. None is a prerequisite for local commit.

## Contract

### R1. Identity and framing

- An LSN identifies the start of one record. Compare the signed 32-bit
  logical file index, then the signed 32-bit byte offset, by value.
  `(0, 0)` denotes no record. Java `null` has specific reader semantics
  below. Physical slot reuse must never alias an old LSN to new data.
  Detect index, offset and size overflow before changing state.
- Preserve the existing big-endian encoding. A version 1 file starts with
  the seven bytes `SDBMWLF`, a four-byte version, a two-byte group ID
  and a four-byte logical index. The first record starts at `(1, 17)`.
- A record contains a four-byte total length, its eight-byte LSN, the
  eight-byte physical predecessor LSN, payload, then an eight-byte field
  containing Adler-32 over everything before the checksum in that record.
  Zero payload denotes a physical end marker. Reject an empty user append
  before publication since it cannot round-trip through these readers.
  Check lengths, bounds, identity and checksum before accepting a record.
- Support variable-length payloads. For the current single-buffer format
  the payload limit is `min(bufferBytes, fileBytes - 17 - 28) - 28`.
  Reserve 28 bytes for the end marker. With both sizes at 2,048 bytes the
  largest payload is 1,975 bytes. The **disk** limit is independent of
  buffer size. Reopening with smaller buffers must read existing valid
  records or fail explicitly before modifying recovery state.

See [Lsn](../../projects/simpledbm-rss/src/main/java/org/simpledbm/rss/api/wal/Lsn.java),
[LogManagerImpl](../../projects/simpledbm-rss/src/main/java/org/simpledbm/rss/impl/wal/LogManagerImpl.java)
and the [page review](pm.md). Distinguish the physical predecessor from
the previous-transaction and undo-next LSNs in the opaque payload.

### R2. Append and publication

- `insert(data, length)` copies exactly the requested prefix. The caller
  may reuse the array on return. Reject invalid ranges and unsupported
  sizes before reserving space or moving the log position.
- Concurrent successful appends have a single order and unique increasing
  LSNs. Publish only complete records in that order. On return the record
  is readable by LSN, including during rollback before the first flush.
  Publication alone promises no persistence.
- Keep normal append in memory. File allocation, disk I/O, archive work
  and waiting for capacity must leave the append critical section free.
  While space remains, a stalled force must allow other appends. Bound
  memory use and apply backpressure when full. Never wait for a record
  that cannot fit even in an empty pool. With threshold T the Java WAL
  permits at most `max(1, T) + 2` live log buffers, including the current
  buffer, the file marker, its successor and any buffers under I/O.

### R3. Flush and progress

| Position | Meaning |
| --- | --- |
| Published, `getMaxLsn()` | Last complete logical record visible to readers. A reservation or next free byte is unsafe as a recovery start. |
| Requested | Highest unsatisfied flush target. A later request must survive completion of an earlier batch. |
| Durable, `getDurableLsn()` | Last complete record in the contiguous prefix recoverable from stable storage under the configured durability policy. |

The durable position never exceeds the published position. Both advance
monotonically during operation. Empty logs return the null LSN. Physical
end markers must stay out of the logical stream.

- `flush(target)` must wait until the **whole** target record and every
  preceding record are durable. An already satisfied target succeeds
  without regressing the durable position. `flush()` covers at least
  the published prefix at invocation. In a quiescent log the two getters
  then agree. Reject future targets, impossible file
  positions and invalid record boundaries in indexed buffers. For older
  history, callers must supply an issued LSN. Success guarantees prefix
  coverage even if the archive has expired.
- Allow a finite batch to satisfy multiple callers. For example, if A
  and B are in the batch and C arrives during its force, wake waiters
  for A and B on success. C waits until its own bytes are covered.
  Continuous appends must not postpone an earlier request indefinitely.
- Make progress on periodic deadlines, buffer pressure and explicit
  requests. [WAL-009](wal.md#wal-009-flush-interval-and-buffer-threshold)
  gives the current writer a six-second default delay and a default
  flush threshold of ten buffers per file in one group. A caller can
  hold page latches or the transaction manager's
  shared latch while waiting. The writer must finish without acquiring
  those latches or waiting for the caller to free a buffer.
- A completed write may still be volatile. Include required file contents,
  headers, control state and file discovery metadata in the persistence
  argument. On failure, preserve the last proven prefix and wake affected
  waiters with errors. A failed request may have reached storage. Never
  infer a transaction outcome solely from that error.

### R4. Page and transaction ordering

- A logged page change needs a WAL record before the in-memory change.
  Before storing a page with a non-null LSN, ensure WAL durability through
  that LSN. A failed barrier must prevent the store and leave the page
  available for retry. Cover eviction, cleaning, shutdown and direct
  format writes. [WAL-008](wal.md#wal-008-force-the-log-before-format-writes)
  preserves immediate writes to detect allocation failures during
  creation and extension. Relaxing transaction acknowledgement cannot relax this
  barrier. [WAL-005](wal.md#wal-005-honour-explicit-flush-requests) treats the legacy
  `log.disableFlushRequests` option as a no-op and warns on true.
- Preserve the current transaction protocol. A logged commit normally
  forces prepare and then end. A local prepare without a decision is
  rolled back on restart. Recovery logs abort before any compensation
  or rollback end so another restart cannot commit abandoned actions.
  A live abort forces its abort record before undo.
  Partial rollback requests a flush through the last transaction
  record. Read-only transactions without pending actions avoid commit
  logging. Group commit can share forces across transactions. Combining
  one transaction's two barriers requires separate recovery evidence.
- A structural record can stamp several pages. Any subset may reach
  disk. Recovery must read the same record and redo each required page
  independently. Container operations, completion records and virtual
  page (0, 0) also require ordered replay.

### R5. Reads and recovery

`read(lsn)` must return the exact logical payload from memory, active
files or retained history. Protect the transition between them. Returned
data must remain valid after buffer reuse. Report missing, expired or
corrupt requested records distinctly from normal end of scan.

| Caller | Required sequence |
| --- | --- |
| Public readers | Start inclusively at a supplied LSN. A Java `null` start selects the beginning for forward scans and the current end for backward scans. Both cross files and hide end markers. `getNext()` returns `null` at normal exhaustion. |
| Checkpoint and analysis | Start at the selected checkpoint begin. Read begin and end as the next two logical records, then continue with the same reader. |
| Redo | Start a separate inclusive scan at the earlier required page or non-page LSN. This may precede the checkpoint. Non-page work alone can require redo. |
| Restart undo | Read individual records by LSN across files. Follow transaction and compensation links, which can skip intervening records from other transactions. |
| Live rollback | Read published records before they reach disk, even during a concurrent flush or switch. |

Analysis and redo each capture a durable upper bound. Recovery checks
that bound even if more records appear. A public scan need not impose a
recovery snapshot on all callers. Both recovery paths close their readers
in `finally`. Forward scans remain live at the tail and retain the file
of the next record or marker. Backward scans retain all earlier history
until the beginning. Closing or failing a scan releases its claim.
A default forward start still means the original beginning. Missing
archives produce a read error when reached. Direct reads exclude deletion
through handle close. Archive space has no configured limit.

### R6. Checkpoint publication and retention

[TransactionManagerImpl](../../projects/simpledbm-rss/src/main/java/org/simpledbm/rss/impl/tx/TransactionManagerImpl.java)
appends checkpoint begin B and end E, then calls
`setCheckpointLsn(B, L)` followed by `flush(E)`. The setter supplies
no end LSN. [WAL-006](wal.md#wal-006-publish-only-complete-checkpoints) captures
the last inserted LSN at registration without interpreting the payload.
The transaction manager excludes concurrent inserts, including container
opens, through registration so the captured position is E.

1. Compute L as the minimum of B, each live transaction's first non-null
   LSN and each relevant page's real recovery LSN. Include pinned pages
   that may have logged a change before `setDirty`.
2. Treat B and L as pending. A switch, background flush or cleaner must
   not make an incomplete pair authoritative. Keep the previous checkpoint
   and all records it needs recoverable.
3. Make the complete pair durable, then reliably persist the control state
   selecting B and L. A successful checkpoint flush covers both obligations,
   including when another writer already forced E before registration.
4. Only then allow cleanup using L. Keep the file containing L, all later
   files and any earlier history still needed by readers. A crash during
   publication must leave a complete selectable checkpoint and its history.
   Never interpret a damaged existing database as a fresh empty log.

The checkpoint getters expose the published selection. A failed end
force or interrupted control update leaves both pending values private
and available for retry. If the first control copy was forced before
the interruption, restart can already select the new, complete pair.

### R7. Switching, restart and shutdown

A switch must preserve record order and identity across all required local
copies. At every interruption point, restart must either recover a valid
prefix covering acknowledged work or report an integrity or storage error.
A stale header, preallocated file or gap in archived history must never be
accepted as a continuation. Resume outstanding work needed for progress.
A full disk or failed worker must produce bounded backpressure or an
observable failure, without indefinitely stranding waiters.

Distinguish a provably incomplete final append from corruption inside
required history. Never convert arbitrary read failures into EOF or publish
a shortened checkpoint on that basis. Repeat restart after recovery has
itself written compensation records.

Start WAL before recovery. On clean shutdown, keep it available through
the final checkpoint and page writes. Stop accepting new work, drain the
accepted prefix, resolve waiters, join workers and close storage in that
order. Report failure if the drain cannot be confirmed. For the
[native port](PORT-STRATEGY.md), specify buffer ownership through I/O,
reader pins, file handle lifetime and cleanup on every failure path.

## Acceptance tests

Use the same observable outcomes for the existing log and any candidate.
The existing [WAL tests](wal.md#first-pass-tests) check logical behaviour.
The restart suites discard the cache after making the WAL durable.
Neither proves the physical ordering of writes and forces.

Extend [CrashStorage](../../projects/simpledbm-rss/src/test/java/org/simpledbm/rss/impl/wal/CrashStorage.java),
which distinguishes written bytes from forced bytes and records
operation order per file. Its current model assumes atomic individual
writes and immediately persistent file names.
Model synchronous writes separately. Stop at named boundaries, discard
volatile state **without calling clean shutdown**, reopen on the durable
image, and repeat recovery. Compare against an independent list of
acknowledged records. A complete unacknowledged suffix may survive.
Use explicit events and bounded waits for concurrency tests. Include
the default synchronous file mode and buffered `rw` with explicit force.
Keep `noforce` out of durability claims unless the storage mode itself
provides the required guarantees.

| Test family | Required observation | Coverage to reuse or extend |
| --- | --- | --- |
| Framing and reads, R1–R2 | Mutate input after return. Check empty log, invalid ranges, exact fit, one byte over, marker in a separate buffer, reopen with smaller buffers, and both scan directions across several switches. | `TestWalContract`, `TestLsn`, `TestLogManager`, WAL-007 |
| Concurrent force, R2–R3 | Pause before force, append another batch, fill the pool and fail or complete I/O. Only satisfied waiters succeed. Reopen after each successful barrier. | WAL-003, WAL-009, WAL-011, WAL-014 |
| Page ordering, R3–R4 | Stall or fail a force before eviction, cleaning and direct formatting. Test allocation errors and restart with a missing extent. No dependent page can reach durable storage first, including with explicit flush suppression configured. | [BM-001](bm.md), [PM](pm.md), [FSM](fsm.md), WAL-005, WAL-008 |
| Transaction history, R4–R5 | Interleave transactions, rollback before force, switch between prepare and end, and restart during undo. Verify predecessor chains and deferred actions. | [TX-006](tx.md#tx-006-incomplete-local-prepare), [TX-002 and TX-003](tx.md), [container drop and ID reuse](fsm.md#container-recovery) |
| Checkpoint, R5–R6 | Keep a long transaction and an older dirty page. Switch between B and E. Run cleanup before and after publication, including E already forced. Test pinned clean and dirty pages and redo with no dirty pages. | [BM-004 and BM-007](bm.md), [TX-001](tx.md), WAL-006 |
| Partial writes, R4–R7 | Write selected siblings or maps, switch at allocation or link boundaries, and restart twice. Check keys, row bytes, slot reuse, allocation and compensation. | [B-tree restart](im.md#restart-coverage), [tuple restart](tuple.md#restart-coverage), [FSM extension](fsm.md) |
| Switch and corruption, R5–R7 | Interrupt each header, control copy and archive transition. Restart with no free slot. Stall a reader across cleanup. Inject short reads, stale checksums, missing files and failure in one group. No silent truncation or reuse of required history. | WAL-001, WAL-002, WAL-004, WAL-013 |
| Lifecycle, R2–R7 | Stop with queued flushes, blocked appenders and outstanding I/O. Verify a clean reopen or explicit failure, no stranded callers and no access after close. | `TestServer`, [buffer shutdown](bm.md), WAL-009, WAL-012 |

## Benchmark criteria

Before replacement, benchmark equivalent durability settings on the same
storage. Measure append throughput and latency, commit latency including
p99 and worst case during switches, records per force, forces per commit,
bytes written, retained space and restart time. Include a stalled archive
worker, tiny files and realistic workloads. Compare on-demand allocation
with background preparation. Use the [port strategy](PORT-STRATEGY.md)
to preserve fixtures and expected outcomes independently of Java.
