# Storage review (`st`)

[RSS review plan](REVIEW-PLAN.md) | First pass, 12 December 2026

## Scope

- [Storage API](../../projects/simpledbm-rss/src/main/java/org/simpledbm/rss/api/st/)
- [Storage implementation](../../projects/simpledbm-rss/src/main/java/org/simpledbm/rss/impl/st/)
  covering `FileStorageContainer`, `FileStorageContainerFactory` and `StorageManagerImpl`
- [TestStorageContainer](../../projects/simpledbm-rss/src/test/java/org/simpledbm/rss/impl/st/TestStorageContainer.java)

## Contracts and invariants

Page retrieval and fixed-size WAL reads check returned lengths. WAL archiving
loops over partial reads. No change to read semantics was needed. Recovery in
`TransactionManagerImpl.reopenActiveContainers()` relies on a missing container
ID returning null. The manager owns registered handles.

## Findings and changes

| ID | Severity | Evidence and fix | Test |
| --- | --- | --- | --- |
| ST-001 | High | Unknown flush modes silently disabled forcing. Invalid create modes could fail after deleting an existing file. Validate all modes at construction before file operations, raising storage error 25. | `testInvalidModes` |
| ST-002 | Medium | Cached validation prevented `init()` recreating the base after `drop()`. Recheck the directory and tolerate another creator winning the directory creation race. | `testReinitializeAfterDrop` |
| ST-003 | Low | `exists()` counted directories as containers. Require a regular file as in `open()`. | `testDirectoryIsNotContainer` |
| ST-004 | Medium | Replacement lost the previous handle without closing it. Close it under the registry lock before replacement. Re-registering the same instance leaves it open. | `testReplacementClosesPreviousContainer` |
| ST-005 | High | Recursive deletion followed directory links and accepted the default working directory. Check the real path, reject roots, the working directory, its ancestors and symbolic-link bases. Walk without following symbolic links. | `testDropTargetValidation`, `testDropLeavesLinkTargetIntact` |
| ST-006 | Medium | Exclusive locking on a read-only handle leaked `NonWritableChannelException`. Translate to storage error 8, correct unlock diagnostics and allow read-only opens without file write permission. | `testReadOnlyLock`, `testExclusiveLock` |

## Documentation

Updated the [developer guide](../developerguide.rst) for all six findings,
including the actual default of `force.true`. Updated [database API](../database-api.rst)
and [user manual](../usermanual.rst) settings for ST-001 and ST-005. Updated
factory and API Javadoc for modes, exclusive creation, drop, flush, replacement
and missing IDs. The lock API already requires a storage exception.

## Tests and verification

The three original tests passed. ST-001 through ST-004 failed against the original
code. ST-006 failed separately before its fix. ST-005 tests unsafe paths through
validation alone to avoid risking the working tree. Actual deletion tests use
temporary directories. The disabled lock test never started its worker. Its
replacement checks contention and retry with two handles in one JVM.
`testPositionedRead` checks offsets, short reads and EOF.

Offline Maven could not resolve `maven-scm-plugin`. Used JDK 17 on Windows,
`javac --release 8 -encoding UTF-8` with common and RSS main sources and RSS
test sources, then `java -ea -cp <classpath> org.junit.runner.JUnitCore` in
a temporary directory with compiled classes, RSS resources, JUnit 4.13.1 and
Hamcrest Core 1.3. Suites relative to `org.simpledbm.rss.impl` were
`st.TestStorageContainer`, `pm.TestPage`, `wal.TestLsn`, `wal.TestLogManager`,
`tx.TestTransactionManager2` and `fsm.TestFreeSpaceManager`.

JUnit reported 38 tests and zero failures. 37 executed their checks. The
symbolic-link test returned early because Windows denied link creation.

## Outstanding work

- Rerun the link test where supported. Windows junctions, concurrent filesystem
  changes, cross-process locking and crash durability remain untested.
- Check callers in buffer and transaction reviews. Registry synchronization
  does not protect a handle already returned against concurrent removal,
  replacement or shutdown.
- An I/O failure opening a newly created file can leave an empty file.
  Cleanup must avoid deleting a file another caller has since replaced.
