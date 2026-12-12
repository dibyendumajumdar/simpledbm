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