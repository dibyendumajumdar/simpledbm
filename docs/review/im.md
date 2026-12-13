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

Merge and root contraction mark the retired node deallocated, release
its latch and separately log a redo-only map update. The contraction
record already stored the map number and had a redo branch to clear the
bit, but its page list excluded the map. Restart could never invoke that
branch. The list now includes the map just as merge does. The tests read
both kinds of log record and apply redo to an allocated bit on a detached
map page. They do not simulate a process crash.

There is still a possible space leak. If the separate update is lost and
an unrelated change has advanced the map's on-disk LSN past the structural
record, restart can skip the bit clear. Reproduce this interleaving during
the recovery pass with the [FSM review](fsm.md). Never unconditionally
clear an old allocation bit because the page may have been reused.

For a native port, preserve the order and lifetime of moved entries through
logging and both page updates. After redistribution the cursor owns only
the selected sibling's update latch and pin. Keep the map page number and
retired page number by value across release of the retired page.

Java 25 Maven verification passed 9 common and 213 RSS tests. The same
Windows symbolic-link limitation applied. After adding the allocation
chain assertions, all 50 B-tree tests passed under JUnit with `-ea`.

## Remaining passes

1. Check scan positioning, isolation, next-key locks and retries against
   the [reference manual](../referencemanual.tex). Replace timing assumptions
   with explicit coordination where possible.
2. Test redo, logical undo and restart at partial multi-page writes,
   including failures between dirty-page updates. Cross-check the
   [transaction](tx.md) and [WAL](wal.md) reviews.
