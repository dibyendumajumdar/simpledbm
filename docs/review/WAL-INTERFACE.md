# WAL interface for the replacement design

[Proposed implementation, milestones and effort estimate](WAL-DESIGN.md)

The WAL provides an ordered sequence of opaque records. A successful
flush guarantees a recoverable prefix of complete records. The transaction
manager interprets the payloads and decides which transactions to redo or
undo. The buffer manager relies on the same flush guarantee before writing
pages.

This is the proposed contract for a new implementation in C or Laser-D.
Operation names below describe behaviour. The [Java contract and version 1
format](WAL-REQUIREMENTS.md) remain unchanged.

## Operations

| Operation | Caller-visible result |
| --- | --- |
| `create` | Initialise a new empty log. Refuse to overwrite an existing database. |
| `open` | Recover the log and checkpoint before admitting requests. Fail explicitly if required history cannot be established. |
| `maxRecordSize()` | Maximum payload bytes accepted under the current configuration, excluding framing. |
| `insert(bytes, length)` | Copy a positive-length payload, publish the complete record and return its stable LSN. |
| `published()` | LSN of the last complete record visible to readers. |
| `durable()` | LSN through which the contiguous prefix is known durable. |
| `flush(target)` | Block until the durable prefix covers the issued target LSN, or report failure. |
| `flushAll()` | Capture the published position on entry and flush through it. Later appends cannot extend this obligation. |
| `read(lsn)` | Return the record at an issued, retained LSN, including an unflushed record. |
| `openForward(start)` | Open an inclusive forward scan at a supplied LSN or the original beginning. |
| `next(reader)`, `closeReader(reader)` | Return the next record or end-of-log status. Close releases retained history. |
| `publishCheckpoint(begin, end, oldest)` | Force through end and durably publish the checkpoint and recovery retention limit together. |
| `checkpoint()` | Return the published begin and oldest LSNs as one consistent pair. |
| `shutdown()` | Stop admission, drain accepted work, join workers, close storage and report failures. |

## LSNs and ARIES redo

An LSN identifies the start of a record in one log. Support equality,
total ordering, copying and stable serialisation. Preserve the existing
eight-byte encoding for compatibility with page and transaction records.
The zero LSN denotes no record. It sorts before all issued LSNs and is
the initial value of both positions and both checkpoint fields. Flushing
it succeeds without requiring any data. Reject exhaustion before wrapping
or reusing an identity.

The transaction manager needs two kinds of **per-page redo bound**.
[Mohan et al., ARIES](../references/Aries.pdf), figure 11, printed page 125,
uses `Page.LSN + 1` to advance the dirty-page table entry when the page
already includes the update. Preserve that optimisation with comparisons.

| State for this page | Consider a record at LSN R when |
| --- | --- |
| Initial recovery LSN C from analysis | `R >= C` |
| A fetched page already reflects changes through P | `R > P` |

For example, if redo encounters 100 and finds page LSN 150, it can skip
further records for that page through 150 without fetching the page again.
The next eligible record could be in another log file. Other pages touched
by the same record have independent bounds.

Store the bound as an actual LSN plus an inclusive or exclusive flag in
the redo state. Keep an actual recovery LSN for checkpointing, retention
and positioning a scan. Never manufacture an address by incrementing a byte
offset. The WAL needs no arithmetic successor operation. The Java
[redo implementation](../../projects/simpledbm-rss/src/main/java/org/simpledbm/rss/impl/tx/TransactionManagerImpl.java)
already separates its synthetic comparison value from the real recovery LSN.

## Publication, durability and progress

- Concurrent inserts publish in one order with unique increasing LSNs.
  Validate lengths before reserving space. A returned record is immediately
  readable. The caller can reuse its input on return.
- Bound memory, including writes in flight. Keep allocation, storage I/O
  and capacity waits outside the append critical section. While capacity
  remains, a stalled writer must allow publication. Recheck capacity after
  waking. Reject records that can never fit.
- Support background flushing and explicit requests. A batch may satisfy
  several callers. Advance durability only through complete records forced
  on all required copies. Reject future targets. An older satisfied target
  requires no archive read and gives no promise of continued retention.
- A page write must wait for its page LSN. A caller can hold a page or
  transaction latch during a flush. The writer must make progress without
  acquiring those latches. Preserve the [local commit decision](tx.md#tx-006-incomplete-local-prepare)
  and both transaction forces until separately reviewed.

## Reading and ownership

Analysis and redo each open a forward scan and capture a durable upper
bound. Live scans can poll again after reaching the published tail.
Hide physical file boundaries and internal markers. Distinguish normal
exhaustion from missing, expired or corrupt history. An expired default
start must fail rather than silently starting at a later file.

**No backward scan is required.** Only Java WAL tests call that operation
in this repository. Live rollback and restart undo use direct reads,
following previous-transaction and undo-next LSNs in the payload. These
links can skip unrelated records. A physical predecessor field is optional
in a new format.

The caller owns each returned record and releases it explicitly. Its bytes
remain valid across buffer reuse, subsequent reads and reader close. The
WAL protects a direct read until the data has been copied. A scan protects
its unread range from registration until advancement, failure or close.
Close is idempotent. Close live scans even at the current tail. The owner
must join callers and release readers before freeing the manager.

## Checkpoints and reclamation

The transaction manager appends consecutive begin and end records while
excluding other inserts between them. It computes the oldest required LSN
from checkpoint begin, active transactions and dirty or potentially dirty
pages. Supply all three LSNs explicitly. The WAL must never infer end from
the current tail.

Serialise publications. Require `oldest <= begin <= end` and issued record
addresses. Force through end, then durably publish the selection even if
end was already durable. Only then expose the new pair and permit cleanup.
Retain all history needed by the previous selection until publication is
safe. An interrupted publication must recover a complete selection and its
history. Respect active readers before deleting any file.

The current Java sequence `setCheckpointLsn(begin, oldest)` followed by
`flush(end)` relies on exclusion through registration. Explicit end removes
that hidden dependency for the replacement.

## File allocation and failures

Start with fresh, monotonically numbered files. Assign logical positions
in memory. **Allocate storage on demand when the writer first needs it.**
No preallocated pool, spare file or background allocator is required.
Seal files in place. Avoiding slot reuse removes the stale payload case
demonstrated by [WAL-004](wal.md#wal-004-reused-slot-recovery).

An insert can succeed before disk space exists. File creation, extension,
write, force and file-name persistence must all succeed as required before
acknowledging the affected prefix. On failure, preserve the last proven
durable position, report the failure to affected waiters and prevent
dependent page writes. A failed force alone cannot establish transaction
outcome. If safe retry cannot be established, stop accepting work and
require recovery. Shutdown must report an incomplete drain.

Measure rollover latency on the target NVMe system under concurrent commit
load. Consider preparing files ahead only if measurements justify it.
The format must still define evidence for detecting lost or torn writes,
how to select control copies and which mirrors are required. A fresh file
alone cannot prove that an acknowledged tail was preserved.

## Acceptance tests

Carry these observable outcomes into the port alongside the
[existing test matrix](WAL-REQUIREMENTS.md#acceptance-tests).

1. Append variable-length records across a file boundary. Reuse the input,
   read before flush, then keep returned bytes across buffer and file retirement.
2. Stall file creation. Append until the memory bound, then inject disk
   exhaustion. Verify failure propagation and page ordering. Repeat with
   successful allocation and restart after each acknowledged flush.
3. Exercise equality at both redo bounds, a later record in another file,
   and a multi-page update with different page LSNs. Verify the skipped
   range avoids page fetches and persisted recovery positions remain valid.
4. Interleave two transactions. Scan forwards, undo by transaction links,
   interrupt after compensation and restart again without a reverse scan.
5. Publish a checkpoint after a later unrelated insert. Repeat with end
   already durable. Interrupt publication and race cleanup with a live scan.
6. Stop with queued producers and flushes. Verify that each caller completes
   or receives an error and no worker accesses a closed handle.
