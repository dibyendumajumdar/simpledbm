# Replacement WAL design

**Status on 18 December 2026.** Ready to design and prototype. The persistent
format and crash recovery protocol still need review before they can be
relied on for durable commits.

Use [WAL-INTERFACE.md](WAL-INTERFACE.md) as the contract. Keep the reviewed
Java WAL as a behavioural reference. Once the language-independent design
is settled, implement the replacement directly in C or Laser-D as an early
component of the [native port](PORT-STRATEGY.md). The language choice is
open. There is no planned intermediate Java rewrite.

## Recommended first implementation

Use one local log, a bounded pool of memory buffers and one background
writer. Concurrent callers append in memory and share flushes. Assign LSNs
before doing file I/O. Create fresh, monotonically numbered files on demand,
seal them in place and delete them when recovery and readers release them.

This removes circular slot allocation, logical-to-physical remapping and
the copy to an archive on every switch. It also eliminates the old payload
bytes that made the [WAL-004 crash images](wal.md#wal-004-reused-slot-recovery)
indistinguishable. Keep long-term archive export, local mirroring and remote
replication outside the first implementation. A single copy cannot tolerate
loss of its storage device.

## Persistent layout and rollover

Keep the existing eight-byte LSN encoding and compare positions by logical
file index and byte offset. The first byte of a record identifies it. Check
length and position arithmetic before changing state. A shared LSN encoding
does not make the new files compatible with version 1.

| Object | Proposed contents and checks |
| --- | --- |
| File header | Format version, log identity, logical file index and header checksum. Reject a file from a different log or position. |
| Record | Bounded length, record identity, opaque payload and checksum covering framing and payload. Transaction and undo links belong to the payload. |
| Sealed file | An unambiguous end position and a rule for locating the successor. File existence alone cannot establish continuity. |
| Recovery metadata | A validated publication generation, checkpoint begin and end, retention limit and evidence of the required durable prefix. |

Start the prototype with whole records in each file. If the next record
will not fit, account for the seal and assign it a position in the next
file while holding the append mutex. Reserve sufficient space for both
before publishing either. Reject payloads larger than `maxRecordSize()`
before waiting. Measure the largest checkpoint and structural updates
and space wasted at rollover before deciding whether to support records
spanning files. Spanning would require fragment framing, reconstruction,
retention and a crash rule for a missing final fragment.

The writer creates and extends files as needed. Require unwritten regions
within a file to read as zeros. Make the header, data and file name durable
before acknowledging records that depend on them. Specify the required
filesystem operations for each supported platform. Test a crash during
each step, including immediately after creation and before first use.
Preallocation is optional. Measure rollover latency under concurrent commits
on the target NVMe system before introducing a background reserve.

## Memory ownership and append

| State | Ownership and lifetime |
| --- | --- |
| Active buffer | Appenders copy into the unused suffix under the append mutex. Published bytes are immutable. |
| Issued write | The writer holds a reference to each selected byte range through I/O. Charge it against the pool until it can be reused. |
| Read | Pin the buffer or file before leaving the lookup critical section. Copy the record into caller-owned memory and release the pin on every exit. |
| Forward scan | The manager tracks the first unread file. Advance retention only after copying the record and resolving the next position. Unregister on failure or close. |
| Waiter | The requesting thread owns its target until success, failure or cancellation. Never retain a pointer into a departed caller's stack. |

Validate the input, calculate the complete space requirement and check
capacity under the append mutex. If space is unavailable, request a flush
and wait on a condition that releases the mutex. Recheck capacity, manager
state and rollover position after waking. Once admitted, copy the payload,
finish its framing and publish the LSN in a single append order. A caller
can immediately reuse its input and read the record back.

## Writer and group commit

Track three positions under the mutex. `published` is the last complete
record visible to readers. `requested` is the highest outstanding flush
target. `durable` is the last record in the proven recoverable prefix.
Maintain `durable <= published`. A reservation never advances either.

1. A flush caller validates its target and raises `requested` if necessary.
   A full flush captures `published` once at entry. Wake the writer and
   wait until the durable prefix covers the target or an error occurs.
2. On a request, buffer pressure or a periodic deadline, the writer
   captures a finite batch of published records and pins its buffers.
3. Release the mutex. Write the batch in order, including any file switch.
   Force the data and persist the recovery evidence required for the batch.
4. Reacquire the mutex. Advance durability only through the proven prefix,
   release eligible buffers and notify waiters. Preserve requests beyond
   the batch and repeat while work remains.

If A and B are in flight and C arrives, completing the batch can release
A and B. C may be readable but its flush must still wait. A failed force
cannot establish a transaction outcome. Keep the existing prepare and end
barriers and the [TX-006 recovery decision](tx.md#tx-006-incomplete-local-prepare).

## Reads, checkpointing and reclamation

Provide direct reads by LSN and inclusive forward scans. Analysis and redo
capture a durable upper bound. Undo follows transaction and compensation
links using direct reads. No production caller in the repository requires
backward scanning or a physical predecessor link.

Preserve the [ARIES redo optimisation](WAL-INTERFACE.md#lsns-and-aries-redo).
Initially consider records at or above the recovery LSN. After discovering
that a page already reflects updates through P, consider only records
strictly greater than P for that page. Retain a real LSN for restart.

Serialise `publishCheckpoint(begin, end, oldest)` through the writer.
Force through the explicit end, then durably publish the checkpoint and
retention limit together. Perform the metadata step even if end was already
durable. Keep the previous selection usable until publication succeeds.

Delete only sealed files strictly before the earliest file needed by the
published checkpoint or an active scan. Under the retention lock, check
pins and mark the file retiring so a new reader cannot acquire it during
deletion. Delete outside the lock. On failure keep sufficient state to
retry safely. A live scan at the tail can observe later appends. A long
scan may exhaust disk space, so disk-full handling must preserve its history.

## Restart and durability decisions

The proposed starting point is two alternating, checksummed metadata
copies with increasing generations. Treat this as a design to test.
A valid older copy can still omit acknowledged work. Before adopting it,
define how to distinguish an interrupted publication from loss of the
newest acknowledged copy, or specify when the available evidence requires
startup to fail.

1. Validate log identity, format, control generations and required files.
   Refuse to initialise over an unreadable existing log.
2. Check continuity and record integrity from the earliest required
   position through the proven durable boundary. Fail on missing or
   corrupt required history before modifying recovery metadata.
3. Inspect the remaining tail. Recover complete valid records in order.
   Discard a partial append only where the format proves it was outside
   acknowledged history. Fail closed when that distinction is unsafe.
4. Reconstruct the published and durable positions, stabilise any recovered
   suffix before treating it as durable and establish the next append
   position. Expose the selected checkpoint before transaction recovery.

Fresh files remove stale generations. They cannot distinguish every torn
write or an acknowledged tail lost to zeros. Evaluate forcing a durable
position after each data batch against other ways to preserve independent
evidence. Include the additional force in group commit measurements.

Before freezing the format, specify field widths, byte order, checksum
coverage, seal encoding, generation exhaustion, publication order and
the supported failure model. Decide separately how to migrate existing
databases and how mirrored copies would be selected or repaired.

## Locking, failures and shutdown

Keep append state and writer conditions under one mutex. Prefer disjoint
critical sections. If a lookup requires both the lifecycle and retention
locks, acquire lifecycle first. Never wait for storage, buffer capacity
or a worker while holding a lock it needs. The writer must not acquire
page or transaction latches held by flush callers.

On allocation, write or force failure, preserve the last proven prefix,
wake affected producers and flush waiters and prevent dependent page
writes. Retry only when the write position and file ownership are known
to be safe. Otherwise reject new work and require recovery.

At shutdown, stop admission, capture the accepted tail and wake blocked
callers. Drain the tail, resolve waiters and join workers before closing
files. Report an incomplete drain and preserve the original failure through
cleanup. Release the manager only after outstanding callers and readers
have relinquished their references.

## Milestones and acceptance

1. **Design review.** Resolve the persistent format and crash rules above.
   Choose C or Laser-D and identify the required native support libraries.
2. **Standalone prototype.** Append, force, reopen, read and scan across
   tiny files. Verify input and result lifetimes. A basic prototype may
   take about a week within the estimate below.
3. **Concurrent writer.** Stall allocation and force, fill the pool, append
   beyond a captured batch and interrupt waiters. Verify bounded memory,
   progress with free capacity and no premature acknowledgement.
4. **Recovery and cleanup.** Interrupt every publication step, race reads
   with deletion, inject disk exhaustion and repeat restart. Require a
   recoverable acknowledged prefix or an explicit integrity failure.
5. **RSS integration.** Replay the [interface tests](WAL-INTERFACE.md#acceptance-tests)
   and [integration matrix](WAL-REQUIREMENTS.md#acceptance-tests), including
   page ordering, checkpoint retention and repeated restart during undo.
   Compare outcomes against independent expectations and the Java reference.

## Preliminary effort estimate

Focused engineering days for one engineer with working storage, threading
and test primitives. These ranges describe the first native implementation.
They are planning estimates, not measured delivery times.

| Work | Days |
| --- | ---: |
| Detailed design and invariants | 2–3 |
| Record and file formats | 2–3 |
| Buffer management and append | 2–3 |
| Background writer and group commit | 3–5 |
| Direct reads and forward scans | 2–3 |
| Checkpoint publication and retention | 2–3 |
| Startup and crash recovery | 3–5 |
| Error handling and shutdown | 2–3 |
| Fault injection and concurrency tests | 4–7 |
| Transaction manager integration | 2–4 |
| **Total** | **24–39** |

The integration estimate assumes a compatible transaction manager or test
harness is available. It excludes porting the rest of RSS, building native
support libraries, legacy migration, replication, mirroring and performance
tuning. Revisit the estimate if recovery needs a more complex publication
protocol or the first release requires records spanning files.
