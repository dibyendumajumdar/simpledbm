# SimpleDBM port strategy

Complete the Java correctness review before starting a port to C or Laser-D.
Use the corrected Java implementation, documented component contracts and
repeatable tests as the reference for the port.

Developing both implementations in parallel would make a discrepancy harder
to diagnose. Either implementation could contain a defect, or the expected
behaviour could still be changing. A reviewed Java baseline gives us a stable
comparison point. It can still contain bugs, so check both implementations
against independently stated expectations.

## Phase 1 — Review and correct the Java implementation

Follow the [RSS review plan](REVIEW-PLAN.md) in dependency order. Fix defects
and add regression tests in Java 25. Keep the existing public APIs and database
formats stable during this work. Avoid rewriting working code solely to make
a future translation easier.

For each package, record the following in its review document where relevant.

- Describe the algorithm, invariants, failure modes and guarantees callers rely on.
- Identify who owns each resource, how long references remain valid and who
  releases the resource on success, failure, cancellation or shutdown.
- Document assumptions about garbage collection, object identity, integer
  overflow, memory visibility, synchronisation and exception handling.
- Specify persistent layouts independently of Java objects, including field
  widths, byte order, encodings, reserved values and checksum coverage.
- Link each confirmed defect to a regression test. Record unresolved questions
  and any behaviour that should remain implementation-specific.

Design new tests for replay where practical. For a randomised B-tree failure,
save the actual insert, delete and scan operations with their keys and values.
A seed alone requires another language to reproduce the Java generator and
every call made to it. For recovery tests, name the crash point and specify
which writes were durable at that point.

This phase produces a reviewed Java revision with passing tests, documented
contracts and a list of known limitations. Record the revision, build environment and
test configuration so the same baseline can be reproduced later.

## Phase 2 — Establish a language-independent conformance suite

Extract reusable scenarios from the Java tests. Each scenario should describe
the initial state, ordered operations, expected results or permitted outcomes,
and final invariants. Keep inputs and expected results in a versioned form
that both implementations can read. Run the suite against the Java baseline
before using it to assess the port.

| Component | What to replay and verify |
| --- | --- |
| Storage | Positioned writes, short reads, EOF, close and reopen. Compare byte counts, contents and error conditions. |
| Latches | Control the order of requests, grants, interruptions and releases. Check ownership, compatibility, hold counts and progress after cancellation. |
| Write-ahead log | Append, flush, roll over and restart. Check record boundaries, log sequence numbers, checksums and the durable prefix. |
| Pages and slotted pages | Load fixed byte sequences, modify slots and serialise again. Check field offsets, free space, checksums and all specified bytes. |
| Lock manager | Replay compatibility, conversion and deadlock scenarios. Verify that incompatible grants never coexist and that surviving transactions can proceed. |
| Buffer manager | Pin, dirty, evict and flush pages. Verify that pinned pages remain valid and the log is durable through the page LSN before a dirty page reaches storage. |
| Transactions and recovery | Commit, roll back, checkpoint and crash at defined points. Check recovered state and repeat recovery to detect duplicate effects. |
| Free space and locations | Allocate, release and reuse pages. Check allocation maps, location encodings and the absence of duplicate live allocations. |
| B-tree indexes | Replay saved operations against a simple ordered model. Compare lookups, range scans, duplicate handling and structural invariants after splits and merges. |
| Tuples | Insert, update, delete and scan records. Compare visible contents and location behaviour across rollback and restart. |

For concurrent tests, use explicit coordination points instead of sleeps.
Compare the guarantees of the algorithm. For example, if either transaction
may be chosen as a deadlock victim, check that the cycle is broken and the
survivor progresses. Requiring the same victim would make a scheduling
choice part of the specification.

**Example recovery scenario.** Start with two committed rows. Transaction A
updates the first row, commits and waits for its commit record to become
durable. Transaction B updates the second row and remains uncommitted.
Flush B's log record and dirty page, then stop without a clean shutdown.
After recovery, A's update must be visible and the second row must have its
original value. Restart again and verify the same result. This exercises
undo of an uncommitted change that actually reached the database file.

This phase produces a suite that can run independently of JUnit, with a Java
runner, reusable inputs and explicit comparison rules. Keep Java-specific
unit tests for internal details that have no equivalent in the port.

## Phase 3 — Port and verify incrementally

Choose the target language and use the same dependency order as the Java
review. Start with the common facilities required by storage and latches.
For each component, carry out the following steps.

1. Translate the contract into explicit ownership, lifetime, error handling
   and synchronisation rules for the target language.
2. Implement the component and run its conformance scenarios against both
   the recorded Java revision and the port.
3. Check native failure modes, including leaks, invalid memory access,
   use after release and data races. Use appropriate diagnostics for the
   target toolchain.
4. Reduce discrepancies to small, replayable cases. Decide whether the
   defect lies in the port, Java or the specification. If Java is wrong,
   fix it with a regression test and record the revised baseline.
5. Rerun dependent scenarios as each layer becomes available. Revisit
   cross-component invariants such as write-ahead ordering during recovery.

Treat a component as ready when it satisfies the agreed scenarios and
invariants, and any intentional differences are documented. Compare
performance separately using equivalent workloads and durability settings.

## Open decision — Database file compatibility

Decide before implementing persistent storage whether Java and the port must
be able to exchange database files. Logical agreement alone cannot establish
file compatibility.

If bidirectional compatibility is required, test both directions. Create and
populate a database in Java, open and modify it in the port, then reopen it in
Java. Repeat starting with the port. Check page and log encodings against
fixed binary fixtures. Decide separately whether one implementation must
recover the other's unclean shutdown, since that also requires compatible
log records, checkpoints and recovery semantics.

If the formats may differ, define a migration path and verify that it
preserves logical contents and constraints.
