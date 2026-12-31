"""Errors for the EXP-002 block-format harness."""


class CodecError(Exception):
    """Base error for codec/block failures."""


class ChecksumMismatch(CodecError):
    """Block checksum does not match expected SHA-256."""


class CorruptBlock(CodecError):
    """Encoded bytes are malformed, truncated or fail integrity checks."""
