# Guidelines

* Do not commit or push changes
* External docs are in docs/references
* Project docs are in docs
* When reviewing and fixing issues, create a doc per package in the source under docs/review.

## Java Modernisation

- Target Java 25.
- Avoid gratuitous changes.
- Leave existing working code alone unless there is a substantive reason to change it.
- Use modern language features where they improve correctness, clarity or maintainability.
- Preserve existing public APIs and database file formats.
- Avoid preview and incubator features.
- Require benchmarks before replacing existing performance-sensitive implementations with newer alternatives.
- Retain the zero external runtime dependency philosophy.
- Avoid wholesale conversions to records, streams, lambdas or newer concurrency primitives simply because they are available.

## Future Port to C or Laser-D

SimpleDBM may eventually be ported to C or Laser-D, where memory and resource lifetimes must be managed without a garbage collector.

- Make ownership, lifetimes and cleanup responsibilities explicit, including on error paths.
- Favour clear data structures, documented invariants and straightforward control flow.
- Avoid unnecessary allocations and temporary objects.
- Prefer concurrency algorithms that can be expressed using native synchronisation primitives.
- Keep persistent data layouts and serialisation rules explicit and independent of Java object representation.
- Use Java 25 features where they improve the implementation. Avoid unnecessary reliance on JVM-specific behaviour, and do not rewrite working code solely for a future port.
- Record significant portability considerations in each package's review document under `docs/review/`.
