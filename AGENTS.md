# Repository development policy

## Testing and validation

- Keep only meaningful, lightweight, deterministic unit tests for business logic,
  algorithms, critical invariants, and edge cases. Prefer pure functions and
  in-process fakes; avoid trivial assertions and tests coupled to implementation
  details.
- Do not add or restore integration, end-to-end, contract, OpenAPI validation,
  performance, load, or benchmark tests. Do not add dedicated infrastructure,
  scripts, dependencies, fixtures, or CI steps for those categories unless the
  user explicitly requests them.
- Tests must not require databases, external services, containers, network
  access, or heavyweight fixtures. Runtime validation and production API
  specifications remain part of the product and must be preserved.
- Run only affected unit tests and targeted compilation or static checks when
  needed to validate a change. Avoid repeated full-workspace builds, exhaustive
  validation loops, and unnecessary build artifacts.
- Report only evidence actually collected. Do not claim integration,
  reliability-under-failure, or performance guarantees without direct evidence.
- Do not reintroduce removed testing categories based on historical docs,
  scripts, or CI workflows. Ask for explicit user direction before changing this
  policy.
