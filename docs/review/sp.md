# Slotted page review (`sp`)

[RSS review plan](REVIEW-PLAN.md) | First pass, 12 December 2026

## Scope and invariants

The [API](../../projects/simpledbm-rss/src/main/java/org/simpledbm/rss/api/sp/SlottedPage.java)
and [implementation](../../projects/simpledbm-rss/src/main/java/org/simpledbm/rss/impl/sp/SlottedPageImpl.java)
support two different uses. The B-tree shifts ordered keys using insertion
and purge. Tuple storage uses specific slot numbers and needs other records
to keep their positions when a record is deleted or replaced. Compaction
can move bytes while preserving slot numbers and flags.

For the default page, 8192 minus 36 header bytes leaves 8156 bytes.
Every slot consumes six directory bytes, even when deleted. The sum of
directory size, live record lengths and free space must equal this capacity.
The high water mark separates the contiguous gap from the region containing
records and holes. A deleted slot has length zero.

## Findings and fixes

| ID | Severity | Evidence and change | Tests |
| --- | --- | --- | --- |
| SP-001 | High | The search for a deleted slot raised error 6 on finding one. Corrected the inverted end-of-search check. | `testReuseFirstDeletedSlot`, `testPurgeAndReuseAfterReload` |
| SP-002 | High | Failed serialization after deleting a live record and updating the slot table left a full page reporting 189 bytes free. Serialize into unused space or the new compaction buffer before publishing the slot. Give serializers and readers a view limited to their record. | `testFailedReplacement`, `testFailedInsertAndSlotBounds` |
| SP-003 | Medium | Zero length was accepted as a live record despite encoding deletion. Negative lengths and overflow in length plus overhead could bypass capacity checks. Compare the positive length directly with available bytes after accounting for directory growth and reclaimed data. | `testInvalidLengths`, `testExactFitAndReload` |
| SP-004 | High | A false deleted count passed validation. The old total-length check also allowed overlapping or misplaced records. Validate directory bounds before decoding, then check live ranges, overlap, deleted count and total length. Report error 5 using the page ID so invalid counts cannot trigger a dump of an incomplete directory. | `testInvalidDirectory` |

The [developer guide](../developerguide.rst#page-layout-and-free-space)
and API Javadoc document these rules. Public signatures and disk encoding
are unchanged. A custom serializer or factory now sees position zero and
capacity equal to the record length. Code relying on absolute page offsets
in those callbacks needs review. Callbacks must respect the supplied view
and must not retain or alter the backing array directly.

## Caller and portability notes

- During `im`, check space estimates for splits and redistribution against
  the six-byte cost of each new directory entry. During `tuple`, verify
  rollback and reuse with fragmented pages and stable tuple identifiers.
- The common page LSN and WAL barrier remain as described in [pm.md](pm.md).
  Compaction is local to an insertion and introduces no new WAL operation.
- For C or Laser-D, use signed 16-bit offsets and lengths and wider arithmetic
  for bounds checks. The directory owns offsets into the page's data array.
  Record views are borrowed. Release the old array only after successful
  compaction and discard the new array on serialization failure. Preserve
  the original directory if allocation fails.
- The overlap check uses a temporary bitmap on reload for pages with multiple
  slots. Measure allocation and reload costs before optimizing it. No performance
  comparison was made in this pass.

## Verification

The single original [TestSlottedPage](../../projects/simpledbm-rss/src/test/java/org/simpledbm/rss/impl/sp/TestSlottedPage.java)
test passed. Four new tests failed against the original implementation,
one for each finding. The fixture now uses a 236-byte page with 200 usable
bytes instead of changing the global testing flag. It releases the exclusive
latch and shuts down storage during teardown.

All eight slotted-page tests and 93 related tests passed on JDK 25 in an
isolated build. The storage suite skipped its symbolic-link check internally
because Windows denied link creation. Maven reported zero skipped tests.

```powershell
mvn -B -o -f build/pom.xml -pl :simpledbm-rss -am "-Dtest=TestSlottedPage,TestPage,TestBufferManager,TestFreeSpaceManager,TestBTreeManager,TestTupleManager,TestTransactionManager2,TestServer,TestWalContract,TestStorageContainer" "-Dsurefire.failIfNoSpecifiedTests=false" test
```
