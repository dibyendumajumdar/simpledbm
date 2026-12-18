# RSS server review

## Shutdown after a WAL failure

Scope is limited to [WAL-012](wal.md#wal-012-shutdown-and-failure-reporting).
The server owns the database lock until its components have shut down.
An exception from a final checkpoint, page write or WAL drain used to skip
the rest of the shutdown sequence.

Server.shutdown now attempts each step in dependency order, preserves the
first runtime failure and attaches later failures as suppressed exceptions.
Only a server that allocated its platform shuts that platform down.
The server attempts to release the database lock last. Repeated calls
skip cleanup because another server may already own the database.

TestServer.testFailedCheckpointReleasesServerLock closes the WAL before
the final checkpoint. It checks that the error reaches the caller, opens a
fresh server on the same database and repeats shutdown on the old instance.

In a native port, retain ownership information until cleanup completes.
Attempt each release once and preserve the primary error across cleanup.
