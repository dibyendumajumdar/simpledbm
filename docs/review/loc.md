# Location review (`loc`)

[RSS review plan](REVIEW-PLAN.md) | First pass, 13 December 2026

## Scope and identity

The [location API](../../projects/simpledbm-rss/src/main/java/org/simpledbm/rss/api/loc/)
defines `Location` and `LocationFactory`. The tuple manager supplies
[TupleId](../../projects/simpledbm-rss/src/main/java/org/simpledbm/rss/impl/tuple/TupleId.java)
and registers its [factory](../../projects/simpledbm-rss/src/main/java/org/simpledbm/rss/impl/tuple/TupleIdFactory.java).
There is no separate RSS implementation package for locations.

A location identifies the first slot of a tuple. The lock manager needs
stable equality and hashing across independently decoded instances.
Non-unique index entries use location order to break ties between equal
keys. B-tree scans use the factory default when no starting location
is supplied. The tuple default has container, page and slot all set
to -1 and sorts before ordinary tuple IDs. A slot can eventually be
reused, so the location alone cannot distinguish successive occupants.

## Findings

| ID | Impact and evidence | Change |
|---|---|---|
| LOC-001 High | Construction accepted slot 65536. Narrowing to a signed short stored 0, so decoding could identify a different row. A null page reference also failed only on later access. | Validate the page reference and slot on construction. Retain -1 for null and 0 through 32767 for representable slots. Binary and text readers use the same checks. |
| LOC-002 Medium | `TupleIdFactory.newLocation(String)` threw `UnsupportedOperationException` for its own diagnostic output. The B-tree XML loader delegates location parsing to this method. | Parse the existing tuple representation and check the namespace and numeric fields. Preserve the original output and binary format. |
| LOC-003 Test fixture | The RSS B-tree test location ordered the smallest integer after the largest through subtraction overflow. Equality cast null and unrelated objects without checking their type. | Use `Integer.compare` and type-checked equality in the fixture. |

The [developer guide](../developerguide.rst) and Javadocs describe the
identity, ordering, ownership and factory contracts. Public signatures
are unchanged. Previously truncated slot numbers cannot be distinguished
from legitimate stored values. The tuple manager must still validate
slot existence against the page.

## Verification

The existing B-tree and tuple suites passed before this review. There
was no dedicated location suite. Of seven new [location tests](../../projects/simpledbm-rss/src/test/java/org/simpledbm/rss/impl/tuple/TestLocation.java),
three failed before the fixes. All seven passed with assertions enabled.

- `testSlotBounds` and `testTextRoundTrip` exercise invalid inputs,
  the sentinel, numeric limits and the diagnostic format.
- `testBinaryLayout` checks the exact bytes at a nonzero buffer offset,
  the next unread byte and independence from later buffer changes.
- `testTupleOrderAndSentinel` checks ordering and binary round trips.
  `testDecodedLockKey` finds and releases a real lock after decoding and
  distinguishes the same page and slot in a different container.
- `testDuplicateKeyOrdering` reconstructs a non-unique B-tree leaf item.
  `testBTreeFixtureOrder` covers the fixture's integer limits and equality.

An additional check using seed 20261213 passed 10,000 binary and text
round trips with a reused direct buffer. The isolated JDK 25 build
passed 200 RSS and nine common tests. Windows denied symbolic link
creation, so the storage suite skipped that check internally.

```powershell
mvn -B -o -f build/pom.xml -pl :simpledbm-rss -am test
```

## Portability

Encode signed big-endian container and page numbers at offsets 0 and 4,
and a signed 16-bit slot at offset 8. The ten-byte value has no padding
or stored lock namespace. Decode to an owned value before releasing the
source page or log buffer. Copies of index entries share the immutable
location in Java. A native port can copy the three fields by value.
Compare each field numerically because bytewise ordering would place
the negative sentinel after non-negative IDs.

## Follow-up for the index review

Two unique leaf `IndexItem` instances with the same key and different
tuple slots compared equal but had different hash codes in a direct
check. `IndexItem.equals` uses comparison, which ignores the location
for unique keys. Its hash includes location, child page and flags.
Check the equality and hashing rules across leaf and internal items
in `im`. This is distinct from the tuple ID's own value equality.
