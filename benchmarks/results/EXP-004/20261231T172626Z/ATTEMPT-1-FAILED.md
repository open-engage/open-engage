# Attempt 1 — FAILED before digest fix (do not cite numbers)

This directory is the partial raw output of the first full-run attempt launched 2026-12-31
17:26 UTC against pre-fix `experiments/EXP-004/exp004/blocks.py`. It was stopped during the
hybrid stage on 2026-12-31 18:12 UTC after required correctness checks failed:

- 10 required `decode_digest_rows` failures for `block_direct_external_1m_reference_r0..r4`
  and `block_direct_extended_1m_reference_r0..r4` (one block-5 digest mismatch each);
- the same failure on `hybrid_seal_1m_reference_r0`.

Root cause: EXP-002's `_hash_chunk` hashed raw value-buffer bytes including uninitialized
null-slot bytes for nullable fixed-width (`promoted_quantity`) arrays. The fix normalizes
null slots and preserves canonical validity in EXP-004's `blocks.logical_digest` wrapper.
This partial directory has no finalized summary, no SHA256SUMS and is not a valid result;
the clean fixed rerun is the authoritative artifact. Raw files are kept only as an honest
record of the failed attempt.
