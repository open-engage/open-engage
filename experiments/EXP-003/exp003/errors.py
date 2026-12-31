"""Errors for the EXP-003 block-vs-column-chunks harness."""


class CodecError(Exception):
    """Base error for codec/block failures."""


class ChecksumMismatch(CodecError):
    """Encoded bytes do not match the expected SHA-256."""


class CorruptChunk(CodecError):
    """Encoded bytes or a wire COPY stream are malformed/truncated."""


class MissingChunk(CodecError):
    """A required column chunk is absent from a chunked block."""
