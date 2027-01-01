# Security incident / audit / key runbook

Symptoms: suspected secret exposure, audit chain tamper alert, unauthorized
scope attempts, stuck/failed erasure verification (`verification_failed` evidence).
Steps: identify actor/API key and revoke via console/API; rotate master/PII hash
keys per crypto migration procedure; verify audit chain (`audit_log` hash chain
check) and preserve evidence; for erasure failures inspect
`deletion_request_steps` error and `ops.erasure_evidence`; re-run failed step
only through durable saga (never fake completion); remote deletion responses are
reported honestly per capability matrix. Escalate critical events to security
owner; record findings in `docs/engineering/security-findings-register.md`.
