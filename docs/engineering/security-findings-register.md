# Security validation findings register (SEC-001)

Validation scope: `/v1` authz precedence (anonymous 401, read-only vs write/admin
403/200), OAuth state single-use + public callback URL checks (INT-003 handlers
and `consume_oauth_state_once`), PII redaction markers (`open_engage_storage::redaction`),
limit/abuse status contract (413/429/504), and security fixture guards
(`apps/openengage/tests/security_validation.rs`).

| ID | Severity | Status | Owner | Summary |
| --- | --- | --- | --- | --- |
| SEC-001-R1 | medium | tracked | security | PG-backed adversarial authz/OAuth/PII/limit integration suite deferred to final combined verification; fixture matrix and guards checked in. |
| SEC-001-R2 | low | tracked | platform | Provider capability matrix entries remain conservative primary-API judgements (OQ-15); re-verify before experiment gate lifts. |

No critical/high unresolved findings recorded in this code-first pass. Fixtures
use synthetic markers only; no real credentials/PII committed.
