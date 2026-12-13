# Index manager (im)

The first pass covers index entry identity, encoding, search within a
node and the interaction between a unique lookup and deletion. Public
signatures, page and log formats, and ordering within an index are unchanged.

## Design references

The main reference is Jaluta, Sippu and Soisalon-Soininen,
[Concurrency control and recovery for balanced B-link trees](../references/vldb-2004-jaluta-cc-reco-btree.pdf),
pp. 259–261. The upper bound is inclusive. A parent entry can cover a
direct child and indirect children reached by following right links.
The [page-server variant](../references/JalutaBtree.pdf) uses a different
boundary convention. Importing its strict upper bound would send a search
equal to a separator to the wrong child.

The [developer guide](../developerguide.rst) describes SimpleDBM's extensions
for secondary indexes, duplicate keys and dynamic space maps. See the
[tree](../blink-tree-1.dot), [leaf](../leaf-node.dot) and
[internal node](../index-node.dot) diagrams. SimpleDBM starts with a
container header at page 0, a space map at page 1 and a root at page 2.

## Findings and fixes

### A unique delete could remove a different row

With only `(a, 1)` present, a caller holding an exclusive lock on location
2 could delete `(a, 2)`. The key matched, so the tree removed row 1's entry
and logged the caller's pair. Aborting then restored `(a, 2)`.

`doDelete` now checks the stored location before next-key locking and
deletion. A mismatch raises the existing missing-entry error (4).
Successful deletes log the stored item so undo preserves its key even
when the search key has a different but order-equivalent encoding.

### The logical maximum could enter the index

The old guard used object equality. A separately constructed key could
compare equal to infinity and pass that guard. Insert and delete now use
the index order and reject the reserved value with error 13.

### Empty leaf bounds and delete undo

An empty root leaf has a header in slot 0 and an extra high key in slot 1.
`covers` tried to decode those slots as the first and last data entries.
It now returns false before reading either. Undo compares the page LSN
and delete LSN by value so independently reconstructed LSNs can establish
that the page is unchanged.

### Entry equality and hashing

The [location review](loc.md) found equal unique entries with different
hashes. Child page and leaf status describe storage and do not participate
in equality. Mixing modes also broke transitivity because a unique item
could compare equal to two distinct non-unique items. Equal keys now
sort by uniqueness mode first, then by location for non-unique entries.

`IndexKey` provides no hash consistent with its ordering. Unique items
therefore use a constant hash and non-unique items hash their location.
This trades hash distribution for correctness. Tree search uses comparisons.
Avoid large hash tables of unique items without a compatible key hash.

## Tests

`TestIndexItems` adds seven tests for unique and non-unique identity,
mixed modes, four storage layouts, wrong-location delete, empty-root
rollback and the maximum key. The empty-root check fails on any attempt
to decode a data key. The file-backed tests use isolated temporary stores.

Registered two omitted JUnit 3 cases in `TestBTreeManager`. The repaired
`testNodeSearch` uses sorted duplicate keys with distinct locations and
checks exact, intermediate and past-end searches. `testSearchIssue64`
exercises the existing past-end fixture.

Java 25 verification with `mvn -B -o -f build/pom.xml -pl :simpledbm-rss -am test`
passed 9 common and 209 RSS tests, including 39 manager and 7 entry tests.
The storage symbolic-link check returned early because Windows denied
link creation.

## Port to C or Laser-D

| Item | Stored fields in order |
| --- | --- |
| Leaf, either mode | Key, location |
| Unique internal | 32-bit child page number, key |
| Non-unique internal | 32-bit child page number, key, location |

Use the page kind and uniqueness mode to decode these fields. Count the
extra leaf high key in the header and exclude it from data searches.
An internal node's last separator doubles as its high key. Keep the
stored entry alive through log serialization. Copy any borrowed page
bytes before modifying the slot or releasing the page.

## Second pass – structural changes

The [leaf split](../split-leaf.dot) and [internal split](../split-nonleaf.dot)
publish a right link before a parent link is needed. Link gives the new
right child the old parent bound and installs the left child's own bound.
Unlink transfers the right bound back to the left child. This leaves the
right child reachable through the left during merge or redistribution.
Only the forward link is authoritative. Splitting a page does not repair
the former right neighbour's left pointer.

### Redistribution used the wrong recovery decoder

The four omitted `testNewRedistribute` cases passed with their original XML
fixtures. A clean shutdown could persist the correct pages without replaying
the record. Reading the actual WAL through the registered factory exposed
the defect in all four cases. The single-entry decoder interpreted the
two-byte count as part of an item.

The writer now uses the existing `TYPE_NEWREDISTRIBUTE_OPERATION` for
counted lists. The old type remains registered for genuine single-entry
records. The layouts are unchanged. This fix cannot reliably distinguish
previously mistagged records from genuine old records.

The active suite now moves entries in both directions on leaves and internal
pages. It checks which sibling stays latched at the inclusive boundary
`(d2, 11)` and just beyond it at `(d2, 12)`. It replays the decoded record
on independent copies of the original pages and compares the serialized
results with both live pages. The XML checks after abort and reopen also
compare child pointers explicitly because entry equality ignores them.

### Root contraction omitted a recovery target

The [space management design](../btree-space-management.rst) discusses
several ways to shorten map latch lifetimes. Split and root growth log
an undoable allocation, release the map and log a compensation record
that skips the allocation on rollback. Tests check the new page number,
allocation bit and undo pointer against the preceding WAL record.

At the time of this pass, merge and root contraction marked the retired
node deallocated and logged a separate map update. The contraction
record already stored the map number and had a redo branch to clear the
bit, but its page list excluded the map. Restart could never invoke that
branch. The list now includes the map just as merge does. The tests read
both kinds of log record and apply redo to an allocated bit on a detached
map page. They do not simulate a process crash.

This left a possible space leak if an unrelated change advanced the
map's on-disk LSN past the structural record. The fourth pass below
reproduced the leak and replaced the separate release.

For a native port, preserve the order and lifetime of moved entries through
logging and both page updates. After redistribution the cursor owns only
the selected sibling's update latch and pin. Keep the map page number and
retired page number by value across release of the retired page.

Java 25 Maven verification passed 9 common and 213 RSS tests. The same
Windows symbolic-link limitation applied. After adding the allocation
chain assertions, all 50 B-tree tests passed under JUnit with `-ea`.

## Third pass – scans, isolation and next-key locks

The [reference manual](../referencemanual.tex) describes next-key locking.
The [developer guide](../developerguide.rst) now records how the forward
scan handles the four supported locking modes. A first fetch searches
inclusively. Subsequent fetches advance strictly past the last entry.
An unchanged page LSN permits reuse of the saved slot. After a change
the cursor checks page coverage or traverses from the root again.

### Waiting for a unique row

A reader waiting for `(a, 1)` could find `(a, 2)` after a concurrent
replacement and return it with no lock on row 2. Entry equality on a
unique index checks only the key. After waiting, the scan now checks
both the entry and its location. A mismatch rolls back the attempt and
retries. The regression checks both the new shared lock and release of
the old one.

An inserter waiting on an existing unique entry fixed the root before
calling a traversal that fixes it again. This failed the cursor's
single-owner assertion and could leak a pin with assertions disabled.
The traversal now owns the root fix. The test requires a duplicate-key
exception after the blocking writer commits.

### Cursor lifetime

Closing an unpositioned scan could release a lock the caller held on
the starting location. Closing twice could consume another reference.
The cursor now records whether a successful fetch has a position to
finish. Advancing, closing or reaching the end completes it once.
Previously the end lock could stay in update mode until close or even
transaction end. Only serializable scans retain shared protection on
the end marker. The deprecated completion callback remains a no-op.

Rollback to a cursor-saving savepoint had no saved state for scans
opened later and dereferenced a null value. Such scans now become
exhausted. Tests cover rollback before opening, before fetching, on
a returned row and at the end. Callers must still close the scan.

The [third tuple pass](tuple.md) found that closing an update scan
could downgrade a row still needed by another updater. Tuple and index
scans now share the same [transaction-level rule](tx.md#tx-005-overlapping-update-requests).
`TestIndexItems.testOverlappingUpdateScans` reproduced the premature
downgrade. `TestTupleManager.testTupleAndIndexUpdateScans` checks both
scan types on one row. End marker retention is unchanged.

### Coordinated concurrency tests

Removed the production thread-name delay and the sleeps in the B-tree
tests. Lock wait listeners match the expected location and mode.
Workers propagate errors through futures. Timeouts bound the waits.
The phantom test queues inserts of `x1` and `x` behind a serializable
scan's lock on `y`. It keeps `x1` uncommitted until the inserter of
`x` actually waits on its new successor. Scan fixtures check the full
row count and the final sentinel, including after delete commit or abort.
The delete/reinsert tests take the caller's exclusive row lock before
modifying the index. The scan/delete tests separately check the wait on
the deleted entry's successor.

Java 25 Maven verification passed 9 common and 218 RSS tests, including
55 B-tree tests. The Windows symbolic-link check again returned early.
The seven coordinated concurrency tests and twelve `TestIndexItems`
cases passed five consecutive runs with assertions enabled (95 executions).

For C or Laser-D, keep the candidate key and location valid across
unlatch and wait. The initial search location is borrowed. Track the
scan's lock reference separately from its key and release page pins
before blocking. A stale slot or a matching unique key alone cannot
establish ownership of a row lock.

## Fourth pass – restart and logical undo

### A newer map LSN could hide an incomplete release

The original merge and root contraction paths could stop after retiring
the tree page but before logging its release. A different allocation on
the same map could then reach disk. Restart correctly skipped redo on
that newer map. The old allocation bit remained set for page 3 after
merge and page 4 after root contraction. Both failures reproduced even
though the tree returned the right rows.

Both paths now acquire the map latch last, with the two tree pages
already latched exclusively. They fix the map before logging and apply
the existing three-page redo operation to all three buffers. Release of
the map follows the last dirty mark. This follows the three-page approach
discussed in the [space management design](../btree-space-management.rst).
Allocation for split and root growth still uses a separate undoable
reservation. It releases the map before fixing the new tree page.

This change removes a log insertion and keeps the page and log layouts
unchanged. Previously leaked pages require separate diagnosis.
Clearing bits unconditionally
during recovery could invalidate a later reuse.

Releasing the page through the buffer manager also leaves the free-space
cursor at its last allocation. In the Figure 14 fixture the parent split
uses page 14, the merge frees page 6 and the next split uses page 15.
The updated XML checks the sibling link and contents. The test separately
checks that 6 is free and 15 allocated. A fresh cursor can still reuse 6.

### Open follow-up – improve concurrency during page reclamation

Commit `efb218b6` holds the space-map latch exclusively while applying a
merge or root contraction. Unrelated splits and merges that need the same
map must wait. The goal is to shorten that wait while keeping page
reclamation safe across crashes.

Revisit deferred reclamation in the [space management design](../btree-space-management.rst).
One option is to retire the page during the tree operation, leave its bit
allocated and reclaim it later. Restart must be able to find unfinished
work even if an in-memory queue is lost. Repeating a reclamation request
must never free a page that has since been reused.

Benchmark concurrent splits and merges sharing a map against the current
implementation. Compare throughput and map latch wait times. Test crashes
between retirement and reclamation, including a newer update to the same
map, repeated restart and page reuse.

### Undo could leave a one-entry non-root leaf

A transaction inserted key 7. A second transaction deleted keys 4 and 5
and committed, leaving 6 and 7 on the right leaf. Undo counted the high
key as a third entry and removed 7 in place. The direct undo path now
counts data entries and falls back to update traversal at the minimum.
In this fixture traversal merges the pages and frees the right leaf.
Both logical undo paths release all cursor pins even if traversal fails.

### Restart coverage

[TestBTreeRecovery](../../projects/simpledbm-rss/src/test/java/org/simpledbm/rss/impl/im/btree/TestBTreeRecovery.java)
uses real page files, WAL and restart, with automatic page writes disabled.
Each test discards the cache without a shutdown checkpoint and checks
two successive restarts without flushing the first recovery's buffers.

| Interruption or disk state | Expected result |
| --- | --- |
| Durable allocation before split logging | Undo frees the reservation |
| Checkpoint between split dirty marks, only left or only right written | Both siblings and all six entries survive |
| Checkpoint after both merge dirty marks, before the map dirty mark | Redo frees the retired page |
| Merge or root contraction interrupted at latch downgrade, newer map written | Retired page free, unrelated allocation preserved |
| Merge then split reuses page 3, newer map and sibling written | Redo preserves the reused page and its allocation |
| Uncommitted insert at the leaf minimum | Underflow repaired before removal |
| Uncommitted delete followed by a split | Entry restored in order on the correct leaf |

Java 25 Maven verification passed 9 common and 227 RSS tests including
64 B-tree tests. Windows denied symbolic-link creation, so the storage
test skipped that check internally. All nine restart tests passed three
consecutive runs with Java assertions enabled.

For C or Laser-D, keep all three pins alive from before logging until
their updates have been marked dirty. Release the map first on all exits.
Keep the compensation record independent of the old page's memory.
The tests model lost cache contents with durable log records. Physical
flush ordering, torn writes and checkpoint publication remain in the
[WAL review](wal.md).
