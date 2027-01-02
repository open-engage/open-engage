# Test strategy

The repository follows the unit-only policy in the root `AGENTS.md`.

## Allowed tests

Keep small, deterministic unit tests for business rules, algorithms, important
invariants, and edge cases. Prefer pure functions and in-process fakes. Tests must
not require PostgreSQL, another external service, a container, network access, or
large fixtures. Remove trivial checks and tests that only mirror implementation
details.

Runtime input validation and production API descriptions remain in the product.
Removing OpenAPI validation tests does not remove `crates/contracts/openapi.json`,
runtime validation, or the documented API surface.

## Validation for a change

Run only the unit tests directly affected by a change. Use a targeted compile or
static check when the edit needs it. Do not run full-workspace suites or builds,
database-backed test harnesses, browser/device end-to-end flows, contract or
OpenAPI validators, fault-injection suites, benchmarks, or load tests.

CI may run the retained lightweight unit tests and static checks. It must not
start PostgreSQL or other test services, build disposable infrastructure, or
publish benchmark artifacts.

## Claims and evidence

Tests establish only the behavior they exercise. Do not infer distributed
failure recovery, integration compatibility, restore readiness, or capacity
from unit tests. Performance and restore objectives without current direct
evidence remain unverified and must be described that way.

Historical test reports are records of earlier work. Their commands and results
do not authorize restoring removed test categories or count as current-tree
verification.
