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

## Remaining passes

1. Trace [leaf splits](../split-leaf.dot), [internal splits](../split-nonleaf.dot),
   linking, unlinking, redistribution, merge and root height changes.
   Check allocation and failure cleanup against the
   [space management design](../btree-space-management.rst) and [FSM review](fsm.md).
   Validate the four unregistered `testNewRedistribute` fixtures before enabling them.
2. Check scan positioning, isolation, next-key locks and retries against
   the [reference manual](../referencemanual.tex). Replace timing assumptions
   with explicit coordination where possible.
3. Test redo, logical undo and restart at partial multi-page writes,
   including failures between dirty-page updates. Cross-check the
   [transaction](tx.md) and [WAL](wal.md) reviews.
