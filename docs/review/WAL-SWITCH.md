# Crash-safe WAL file switching

[WAL review](wal.md) | [Requirements](WAL-REQUIREMENTS.md#r7-switching-restart-and-shutdown)

Original proposal against `6e9d9c3f`. WAL-001 concerns publication of the
successor. WAL-002 concerns progress when restart finds full slots. The
two cases meet at the same crash boundary. No change to the public API,
LSN encoding, record framing or version 1 control layout is proposed.

**Implementation status.** [WAL-002](wal.md#wal-002-resume-archiving-after-restart)
implements restart of pending archives, specific slot ownership and
failure notification. For multi-slot pools the writer now queues the
outgoing job after switching. [Sealed-tail recovery](wal.md#recovery-at-a-file-boundary)
retains the physical link without exposing the marker. [WAL-001](wal.md#wal-001-prepare-the-successor-before-publication)
forces the successor headers before publishing the new mapping.
[WAL-006](wal.md#wal-006-publish-only-complete-checkpoints) keeps pending checkpoints
out of switch and archive snapshots.

## Decision

**Prepare the successor while the old mapping remains authoritative.
Publish both slot changes together. Only then allow the outgoing slot
to be archived.** Use the same ordering if we later replace reusable
slots with permanent segment names.

Keep the existing in-memory switch. Given the logical index, offset,
record size and file size, an inserter can place the end marker and
assign the next record `(index + 1, 17)`. It needs no slot, archive
permit or filesystem operation. A caller can immediately read that
record from the buffer. A caller requesting durability must wait for
the writer. Bounded buffer capacity still limits how far inserts can
run ahead. [The concurrency tests](wal.md#wal-001-prepare-the-successor-before-publication)
pause at the successor header write and at the final control force.

## Original failure modes

In the original [LogManagerImpl](../../projects/simpledbm-rss/src/main/java/org/simpledbm/rss/impl/wal/LogManagerImpl.java),
`logSwitch` marked the outgoing slot full and submitted its archive job
before choosing a successor. It then persisted the new mapping before
`resetLogFiles` wrote the new header. A crash in that interval left
`openLogFile` expecting an index absent from the header. The WAL-001
test reproduced this even on synchronous storage.

Moving the header write earlier addresses only part of the problem.

- The archive worker could publish the outgoing slot as unused before
  there was a new current slot. That left no current slot on restart.
- `handleNextArchiveRequest_` changes the live slot to `UNUSED` before
  forcing the control copies. The old semaphore counted available slots
  without identifying them. With three slots, A could be current, B awaiting
  its release force and C durably unused. A writer holding C's permit
  could find B first. Overwriting B could invalidate the old control image.
  WAL-002 now tracks specific reusable slots.
- `setupBackgroundThreads` accounted for persisted full slots without
  recreating their jobs. With one full slot and one current slot, the
  next switch could wait forever.

## Two-slot example

Assume slot A contains logical file 41 and B is durably unused. File 41
ends with an internal marker. The first user record in file 42 may
already be visible in memory. The table shows **durable** state.

| Last completed step | A | B | Recovery obligation |
| --- | --- | --- | --- |
| Force the end of 41 in every group | Current 41 | Unused | Keep 41 readable. Resume the switch when a write needs 42. |
| Prepare and force B in every group | Current 41 | Unused | Ignore B even if its header says 42. Preparation is repeatable. |
| Publish the switch | Full 41 | Current 42 | Accept an empty 42. Requeue archive 41. |
| Force the first batch in 42 | Full 41 | Current 42 | Recover the acknowledged prefix in 42 even if control still points into 41. |
| Force archive 41 | Full 41 | Current 42 | A remains the source until the archive mapping is durable. |
| Publish the archive mapping | Unused | Current 42 | Read 41 from the archive. A can now be prepared for 43. |

The last two steps can run concurrently with writes to 42. If 43 is
needed before A is released, the writer waits for archive 41, which
must be able to finish without the flush lock. Inserts continue while
buffers remain. If the archive fails, wake the writer with an error.

## Writer and archive protocol

1. **Seal.** Force all writes through the marker in every required
   group. Keep the last user LSN separate from the physical write
   position, as in [WAL-003](wal.md#wal-003-force-data-and-control-files).
   Leave the outgoing file current and readable.
2. **Reserve.** Take a specific durably unused slot from a free list
   under a short lock. Only the single flush writer can reserve it.
   Its reservation is volatile. Its persisted state stays unused.
   Wait on a condition that also observes failure and shutdown. Never
   wait while holding a lock needed by the archive worker or inserters.
3. **Prepare.** Write each group's header using the proposed index and
   its own group ID. Clear the first record length and LSN at offset 17
   so an empty successor has an explicit empty start. Force every copy.
   Leave the live mapping untouched throughout I/O. Check index overflow
   before reservation. No successor records may be written yet.
4. **Publish.** Build a control image from the latest committed mapping.
   Change A to full and B to current together, including both indexes
   and the current slot pointer. Keep the last durable checkpoint and
   retention limit. Write and force every configured control copy.
   Install the new live mapping after success. On an ambiguous control
   failure stop the writer and require restart. Never roll back by
   reusing a slot that a surviving control copy might select.
5. **Continue.** Queue A for archiving in logical order. Write buffered
   records to B and force all groups before advancing the durable LSN.
   Keep the buffers available for reads until the disk mapping and data
   can satisfy those reads. A crash before enqueue is covered by restart.
6. **Retire.** Copy and force archive 41. Establish that the archive
   name will survive restart before relying on it. Publish the contiguous
   archive boundary and the release of A together. Redirect new readers
   to the archive, drain readers already using A, then return A to the
   free list and signal waiters. A partial archive with no published
   mapping can be rebuilt from A. Never overwrite a published archive.

Serialize switch, archive and checkpoint control updates. Each writer
must take its snapshot **after** entering that serialization point,
otherwise a delayed snapshot can undo another writer's committed update.
Keep the serializer separate from the short lock protecting the live
mapping. No path may wait for the serializer while holding the append
or mapping lock. Capture only the needed fields, release short locks,
perform I/O, then install the committed fields. Never replace a newer
append position with the position in an older snapshot. Switch publication
now follows this lock order. Checkpoint publication uses the same serializer
and installs the new retention limit after forcing every control copy.

## Restart rules

- Version 1 opens the first control copy and has no generation number.
  Keep that copy authoritative for this change. During a partial update
  either complete image must be safe. If the first copy is invalid, fail
  explicitly. A valid checksum on another copy cannot establish freshness.
  Reconcile the remaining copies before permitting slot reuse. Recovery
  from torn control writes needs a separate selection protocol.
- Validate slot indexes, current ownership, the contiguous full range
  after the archive boundary and headers of all mapped groups. Ignore
  unused headers. A missing or mismatched required header is an error.
  Do not repair an old WAL-001 failure by blindly resetting a mapped slot.
- If scanning finds a valid marker at the end of the current file with
  no mapped successor, stop there. Set the next append to the next index
  at offset 17. Keep the marker as the physical predecessor of that
  append and the last user record as the public maximum and durable LSN.
  The next flush performs the switch. With a mapped successor, continue
  scanning it. An empty successor has the same predecessor requirement.
  Test a second restart before and after the first new append.
- `scanToEof` now tracks the physical predecessor separately from
  `maxLsn`. It propagates failed reads before rewriting controls
  ([WAL-004](wal.md#wal-004-reused-slot-recovery)). At the first record
  offset a different index requires a complete, checksum-valid record
  from an archived file. Later offsets can fall inside old payload bytes
  indistinguishable from damage beyond the recorded prefix.
- Rebuild the free list from unused slots. Requeue every full slot in
  increasing logical index starting at `archivedLogIndex + 1` before
  admitting new switches. Reject gaps. Never infer archive completion
  from the existence of a file. Restore progress without a foreground
  append or a timer. On failure or shutdown wake all capacity waiters
  and drain or cancel jobs before closing their file handles.

## Implementation and test order

Use [CrashStorage](../../projects/simpledbm-rss/src/test/java/org/simpledbm/rss/impl/wal/CrashStorage.java)
to capture independent images at each boundary. For every valid image,
verify all required acknowledged records, scan both ways, append and
force across the next switch, then restart again. Compare payloads and
LSNs with the original inputs. A valid unacknowledged suffix may survive.
Use bounded waits and explicit events.

| Order | Change | Decisive test |
| --- | --- | --- |
| 1 | Completed in WAL-002. Recover full slots and identify durable free slots. | Restart with two slots and no free slot. Force the next switch. Pause B's release in the three-slot case and prove only C is eligible. Fail the worker and check waiters exit. |
| 2 | Completed. Separate the restart positions and handle a sealed tail. | Crash with only the marker durable, then with an empty mapped successor. Check the next LSN, reverse traversal and repeated restart. Inject a read failure in required history. |
| 3 | Completed in WAL-001. Prepare before publication and defer archive submission. | The interrupted-header test runs unconditionally. Capture each group write and force, each control copy and the first successor force. Repeat with synchronous and buffered storage. |
| 4 | Completed in WAL-006. Stage the checkpoint and retention limit together. | Switch between checkpoint begin and end, fail the end force and run the cleaner. Recover the previous checkpoint, retry the flush and verify cleanup. |

### Compatibility questions

The default two-slot pool can use this protocol. A one-slot pool cannot
reserve a distinct successor. WAL-002 preserves its archive-first handoff.
After the release is durable, the archive alone owns the sealed file.
Restart must find its end marker before continuing. The one-slot tests
exercise this intermediate state and a newly published empty successor.

The storage interface also needs an explicit contract for persistence of
new archive names. The test model assumes persistent names. A file force
alone is insufficient evidence for that assumption across platforms.
Keep the current slot until the storage implementation can meet the
required guarantee. Benchmark switch latency and force counts before
selecting this design over [stable segment names](wal.md#candidate-design).
