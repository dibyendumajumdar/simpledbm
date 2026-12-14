# Page manager review (`pm`)

[RSS review plan](REVIEW-PLAN.md) | First pass, 12 December 2026

## Scope and invariants

The [page API](../../projects/simpledbm-rss/src/main/java/org/simpledbm/rss/api/pm/)
identifies a page by container ID and page number. `PageId` compares these
signed integers in that order and uses (-1, -1) as the null ID. Its eight-byte
encoding is separate from the common page header. The manager supplies the
requested identity when reconstructing a page. A valid checksum cannot detect
an intact page read from the wrong address.

## Findings and changes

All three defects were reproduced in
[PageManagerImpl](../../projects/simpledbm-rss/src/main/java/org/simpledbm/rss/impl/pm/PageManagerImpl.java)
before the fixes.

| ID | Severity | Evidence and fix | Regression test |
| --- | --- | --- | --- |
| PM-001 | High | Multiplication overflowed before conversion to long. With 8192-byte pages, page 262144 produced -2147483648 instead of 2147483648. Page 524288 would alias page zero, risking overwrite. Both I/O paths now widen before multiplying. | `testLargeOffsets` checks 2 GiB, 4 GiB and the largest signed page number using a single in-memory page. |
| PM-002 | Medium | A legal first read of 137 bytes triggered error 1 despite more data being available. Advance both offsets on positive progress. Reject zero or negative returns before completion and report the total bytes read. | `testPartialReads`, `testInvalidPageImages` |
| PM-003 | Medium | A custom serializer setting its own buffer mark moved the checksum write and left zero in the header. Restore the full buffer range and big-endian order before writing at offset zero. | `testPageHeaderWithSerializerMark` checks the checksum independently, plus type, LSN and payload. |

Corrected the missing-container diagnostic in `store`. Updated the
[developer guide](../developerguide.rst#page-layout-and-checksum) and
[PageManager Javadoc](../../projects/simpledbm-rss/src/main/java/org/simpledbm/rss/api/pm/PageManager.java).
Public signatures and disk layout are unchanged. PM-001 prevents future
misaddressed writes. It cannot reconstruct previously overwritten data.

## Concurrency and recovery follow-ups

Each page has its own latch. The volatile LSN alone cannot keep the page
contents stable while they are serialized. The buffer manager must prevent
concurrent modification from the time it samples the LSN through completion
of the write. Its `flushUsingWriteAheadLogProtocol` requests a WAL flush
before calling `store` for a logged page. See [WAL-005](wal.md#wal-005-honour-explicit-flush-requests).

During `bm`, inject failures in both the WAL flush and page write. Check
that `cleanBCB` releases the being-written flag, retains the dirty page
and unblocks waiters. During `sp`, check page size limits against slot
offsets and the 18 bytes reserved for the common header.

## Portability

Use signed 64-bit byte offsets and explicit big-endian field encoding.
The eight-byte checksum field holds a zero-extended Adler-32 value over
the remainder of the page. Preserve the two 32-bit LSN fields by value.
Storage owns the registered container. A native page factory must copy
any retained bytes or explicitly take ownership of the backing buffer.
Release temporary buffers on I/O, checksum and factory errors.

## Verification

The three original [TestPage](../../projects/simpledbm-rss/src/test/java/org/simpledbm/rss/impl/pm/TestPage.java)
tests passed on JDK 25. With five new tests, three failed before the fixes
and all eight passed afterwards. The additional checks cover page identity,
truncated input and corruption of the final byte. The suite now discovers
all test methods automatically.

The focused regression run passed all 94 tests with no skips in an
isolated build directory. Run from the repository root with

```powershell
mvn -B -o -f build/pom.xml -pl :simpledbm-rss -am "-Dtest=TestPage,TestStorageContainer,TestSlottedPage,TestBufferManager,TestTransactionManager2,TestFreeSpaceManager,TestBTreeManager,TestTupleManager,TestServer,TestWalContract" "-Dsurefire.failIfNoSpecifiedTests=false" test
```
