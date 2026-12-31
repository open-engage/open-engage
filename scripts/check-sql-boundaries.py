#!/usr/bin/env python3
"""Enforce the SQL boundary (CORE-004 / ADR-016 + ADR-022).

Production SQL belongs in crates/storage or crates/migrators. Any approved
legacy exceptions outside those crates would be pinned by exact per-file
counts in scripts/legacy-sql-allowlist.txt (empty since CORE-004); new sites,
growth, or stale entries fail. Test-only code (inline #[cfg(test)] items,
tests/examples dirs, tests.rs and *_tests.rs files) and the test-only
crates/testkit fixture crate are excluded.
"""

from __future__ import annotations

import argparse
import pathlib
import re
import sys

SQL_NAMES = (
    "query_file_scalar_unchecked",
    "query_file_as_unchecked",
    "query_file_unchecked",
    "query_scalar_unchecked",
    "query_as_unchecked",
    "query_unchecked",
    "query_file_scalar",
    "query_file_as",
    "query_file",
    "query_scalar",
    "query_as",
    "query",
    "raw_sql",
    "Executor",
    "QueryBuilder",
)
SQL_NAMES_ALT = "|".join(SQL_NAMES)
DIRECT_SQLX = re.compile(rf"\bsqlx\s*::\s*(?:{SQL_NAMES_ALT})\b")
USE_STMT = re.compile(r"\b(?:pub(?:\s*\([^)]*\))?\s+)?use\s+[^;]+;", re.S)
SQLX_PATH = re.compile(r"\bsqlx\s*::")
SQL_IMPORT_NAME = re.compile(rf"\b(?:{SQL_NAMES_ALT}|prelude)\b")
SQLX_GLOB = re.compile(r"\bsqlx\s*::\s*\*")
CRATE_ALIAS_PATTERNS = (
    re.compile(r"\buse\s+sqlx\s+as\s+([A-Za-z_][A-Za-z0-9_]*)\s*;"),
    re.compile(r"\buse\s+sqlx\s*::\s*\{\s*self\s+as\s+([A-Za-z_][A-Za-z0-9_]*)\s*\}\s*;"),
    re.compile(r"\bextern\s+crate\s+sqlx\s+as\s+([A-Za-z_][A-Za-z0-9_]*)\s*;"),
)
EXTERN_CRATE_STMT = re.compile(r"\bextern\s+crate\s+[^;]+;")
IMPORT_NAME_PATTERN = re.compile(
    rf"\b({SQL_NAMES_ALT})\b(?:\s+as\s+([A-Za-z_][A-Za-z0-9_]*))?"
)
CFG_CALL = re.compile(r"#\s*\[\s*cfg\s*\(")

SCAN_ROOTS = ("crates", "apps", "sdks")
EXEMPT_PACKAGES = {("crates", "storage"), ("crates", "migrators"), ("crates", "testkit")}
SKIP_PARTS = {"tests", "examples", "target"}
ITEM_KEYWORDS = {
    "mod",
    "fn",
    "struct",
    "enum",
    "union",
    "trait",
    "impl",
    "use",
    "const",
    "static",
    "type",
    "extern",
    "macro",
    "macro_rules",
    "auto",
    "default",
}
ITEM_PREFIXES = {"unsafe", "async", "extern", "default", "auto"}

DEFAULT_ALLOWLIST = "scripts/legacy-sql-allowlist.txt"


def _is_ident_char(ch: str) -> bool:
    return ch.isalnum() or ch == "_"


def _string_end(text: str, i: int) -> int:
    """text[i] is '\"'; return index after the closing quote."""
    n = len(text)
    j = i + 1
    while j < n:
        if text[j] == "\\":
            j += 2
        elif text[j] == '"':
            return j + 1
        else:
            j += 1
    return n


def _char_literal_end(text: str, i: int) -> int | None:
    """text[i] is '\''; return end if it is a char literal, else None (lifetime)."""
    n = len(text)
    if i + 1 >= n:
        return None
    if text[i + 1] == "\\":
        j = i + 1
        while j < n and text[j] != "\n":
            if text[j] == "\\":
                j += 2
            elif text[j] == "'":
                return j + 1
            else:
                j += 1
        return None
    if i + 2 < n and text[i + 2] == "'" and text[i + 1] != "\n":
        return i + 3
    return None


def _raw_string_end(text: str, i: int) -> int | None:
    """Raw string (r/br/cr + hashes + quote) at token start; None if not one."""
    n = len(text)
    if text.startswith(("br", "cr"), i):
        j = i + 2
    elif text[i] == "r":
        j = i + 1
    else:
        return None
    hashes = 0
    while j < n and text[j] == "#":
        hashes += 1
        j += 1
    if j < n and text[j] == '"':
        closing = '"' + "#" * hashes
        end = text.find(closing, j + 1)
        return n if end == -1 else end + len(closing)
    return None


def mask_non_code(text: str) -> str:
    """Blank comments and string/char/byte/C literals while preserving offsets."""
    out = list(text)
    n = len(text)

    def blank(start: int, end: int) -> None:
        for k in range(start, min(end, n)):
            if out[k] not in "\r\n":
                out[k] = " "

    i = 0
    while i < n:
        if text.startswith("//", i):
            end = text.find("\n", i)
            if end == -1:
                end = n
            blank(i, end)
            i = end
            continue
        if text.startswith("/*", i):
            depth = 1
            j = i + 2
            while j < n and depth:
                if text.startswith("/*", j):
                    depth += 1
                    j += 2
                elif text.startswith("*/", j):
                    depth -= 1
                    j += 2
                else:
                    j += 1
            blank(i, j)
            i = j
            continue
        token_start = i == 0 or not _is_ident_char(text[i - 1])
        if token_start:
            if text.startswith(("r", "br", "cr"), i):
                end = _raw_string_end(text, i)
                if end is not None:
                    blank(i, end)
                    i = end
                    continue
            if text.startswith(('b"', 'c"'), i):
                end = _string_end(text, i + 1)
                blank(i, end)
                i = end
                continue
            if text.startswith("b'", i):
                end = _char_literal_end(text, i + 1)
                if end is not None:
                    blank(i, end)
                    i = end
                    continue
        if text[i] == '"':
            end = _string_end(text, i)
            blank(i, end)
            i = end
            continue
        if text[i] == "'":
            end = _char_literal_end(text, i)
            if end is not None:
                blank(i, end)
                i = end
                continue
        i += 1
    return "".join(out)


def _skip_ws(text: str, i: int) -> int:
    n = len(text)
    while i < n and text[i].isspace():
        i += 1
    return i


def _attribute_end(text: str, i: int) -> int | None:
    """text[i] == '#'; return index after the closing ']' of `#[...]`."""
    n = len(text)
    j = _skip_ws(text, i + 1)
    if j >= n or text[j] != "[":
        return None
    depth = 0
    while j < n:
        if text[j] == "[":
            depth += 1
        elif text[j] == "]":
            depth -= 1
            if depth == 0:
                return j + 1
        j += 1
    return n


def _strip_outer_parens(expr: str) -> str:
    expr = expr.strip()
    while expr.startswith("(") and expr.endswith(")"):
        depth = 0
        whole = True
        for idx, ch in enumerate(expr):
            if ch == "(":
                depth += 1
            elif ch == ")":
                depth -= 1
                if depth == 0 and idx != len(expr) - 1:
                    whole = False
                    break
        if not whole:
            break
        expr = expr[1:-1].strip()
    return expr


def _parse_cfg_call(expr: str) -> tuple[str, list[str]] | None:
    match = re.match(r"(all|any)\s*\(", expr)
    if not match or not expr.endswith(")"):
        return None
    depth = 0
    parts: list[str] = []
    last = match.end()
    for idx in range(match.end() - 1, len(expr)):
        ch = expr[idx]
        if ch == "(":
            depth += 1
        elif ch == ")":
            depth -= 1
            if depth == 0:
                if expr[idx + 1 :].strip():
                    return None
                parts.append(expr[last:idx])
                return match.group(1), [p.strip() for p in parts if p.strip()]
        elif ch == "," and depth == 1:
            parts.append(expr[last:idx])
            last = idx + 1
    return None


def _cfg_condition_implies_test(expr: str) -> bool:
    expr = _strip_outer_parens(expr)
    if expr == "test":
        return True
    call = _parse_cfg_call(expr)
    if call is None:
        return False
    name, args = call
    if name == "all":
        return any(_cfg_condition_implies_test(arg) for arg in args)
    if name == "any":
        return bool(args) and all(_cfg_condition_implies_test(arg) for arg in args)
    return False


def _attribute_is_test_only(attr: str) -> bool:
    inner = attr[attr.find("[") + 1 : attr.rfind("]")].strip()
    match = re.match(r"cfg\s*\(", inner)
    if not match or not inner.endswith(")"):
        return False
    return _cfg_condition_implies_test(inner[match.end() : -1])


def _read_ident(text: str, i: int) -> tuple[str | None, bool, int]:
    """Return (identifier, was_raw, end_index)."""
    n = len(text)
    if i >= n:
        return None, False, i
    raw = text.startswith("r#", i)
    j = i + 2 if raw else i
    if j >= n or not (text[j].isalpha() or text[j] == "_"):
        return None, False, i
    j += 1
    while j < n and _is_ident_char(text[j]):
        j += 1
    return text[i:j], raw, j


def _balanced_paren_end(text: str, i: int) -> int:
    depth = 0
    n = len(text)
    j = i
    while j < n:
        if text[j] == "(":
            depth += 1
        elif text[j] == ")":
            depth -= 1
            if depth == 0:
                return j + 1
        j += 1
    return n


def _starts_item(text: str, i: int) -> bool:
    i = _skip_ws(text, i)
    ident, raw, end = _read_ident(text, i)
    if ident == "pub" and not raw:
        i = _skip_ws(text, end)
        if i < len(text) and text[i] == "(":
            i = _skip_ws(text, _balanced_paren_end(text, i))
        ident, raw, end = _read_ident(text, i)
    while ident in ITEM_PREFIXES and not raw:
        i = _skip_ws(text, end)
        ident, raw, end = _read_ident(text, i)
    return ident in ITEM_KEYWORDS and not raw


def _skip_braces(text: str, i: int) -> int:
    depth = 0
    n = len(text)
    j = i
    while j < n:
        if text[j] == "{":
            depth += 1
        elif text[j] == "}":
            depth -= 1
            if depth == 0:
                return j + 1
        j += 1
    return n


def _skip_cfg_item(text: str, i: int) -> int:
    n = len(text)
    parens = 0
    brackets = 0
    j = i
    while j < n:
        ch = text[j]
        if ch == "(":
            parens += 1
        elif ch == ")":
            parens = max(0, parens - 1)
        elif ch == "[":
            brackets += 1
        elif ch == "]":
            brackets = max(0, brackets - 1)
        elif parens == 0 and brackets == 0:
            if ch == "{":
                return _skip_braces(text, j)
            if ch == ";":
                return j + 1
        j += 1
    return n


def strip_cfg_test_items(masked: str) -> str:
    out: list[str] = []
    cursor = 0
    search = 0
    n = len(masked)
    while True:
        match = CFG_CALL.search(masked, search)
        if match is None:
            out.append(masked[cursor:])
            return "".join(out)
        start = match.start()
        attr_end = _attribute_end(masked, start)
        if attr_end is None:
            search = match.end()
            continue
        if not _attribute_is_test_only(masked[start:attr_end]):
            search = attr_end
            continue
        i = attr_end
        while True:
            j = _skip_ws(masked, i)
            if j < n and masked[j] == "#":
                end = _attribute_end(masked, j)
                if end is not None:
                    i = end
                    continue
            break
        item_start = _skip_ws(masked, i)
        if not _starts_item(masked, item_start):
            # Field/variant/statement attribute: leaving it visible cannot hide
            # production code (unlike skipping to the next `;` or `{`).
            search = attr_end
            continue
        end = _skip_cfg_item(masked, item_start)
        out.append(masked[cursor:start])
        cursor = end
        search = end


def blank_ranges(text: str, ranges: list[tuple[int, int]]) -> str:
    if not ranges:
        return text
    out = list(text)
    for start, end in ranges:
        for k in range(start, end):
            if out[k] not in "\r\n":
                out[k] = " "
    return "".join(out)


def _imports_sqlx(stmt: str, aliases: set[str]) -> bool:
    if SQLX_PATH.search(stmt):
        return True
    return any(re.search(rf"\b{re.escape(alias)}\s*::", stmt) for alias in aliases)


def _is_reexport(stmt: str) -> bool:
    return bool(re.match(r"\s*pub\b", stmt))


def count_sql_sites(prod: str) -> int:
    hits = 0
    aliases: set[str] = set()
    covered: list[tuple[int, int]] = []
    use_matches = list(USE_STMT.finditer(prod))
    for match in use_matches:
        for pattern in CRATE_ALIAS_PATTERNS:
            aliases.update(pattern.findall(match.group(0)))
    alias_statements = list(EXTERN_CRATE_STMT.finditer(prod))
    for match in alias_statements:
        for pattern in CRATE_ALIAS_PATTERNS:
            aliases.update(pattern.findall(match.group(0)))
        if "sqlx" in match.group(0):
            covered.append((match.start(), match.end()))

    imported_locals: set[str] = set()
    wildcard_sql = False
    for match in use_matches:
        stmt = match.group(0)
        is_sqlx_use = _imports_sqlx(stmt, aliases)
        bindings: list[tuple[str, bool]] = []
        for name_match in IMPORT_NAME_PATTERN.finditer(stmt):
            alias = name_match.group(2)
            bindings.append((alias or name_match.group(1), alias == "_"))
        if not is_sqlx_use and not bindings:
            continue
        covered.append((match.start(), match.end()))
        if is_sqlx_use and ("*" in stmt or re.search(r"\bprelude\b", stmt)):
            # A wildcard/prelude import exposes SQL calls/traits without
            # naming them; count the import and every unqualified SQL call.
            hits += 1
            wildcard_sql = True
        if _is_reexport(stmt) and bindings:
            # Re-exported SQL API is a site even without a call in this file.
            hits += 1
        for local, anonymous in bindings:
            if anonymous:
                # `as _` has no usable local name; count the import once
                # instead of letting `_` bindings inflate counts.
                hits += 1
            else:
                imported_locals.add(local)

    remaining = blank_ranges(prod, covered)
    hits += len(DIRECT_SQLX.findall(remaining))
    for alias in sorted(aliases):
        alias_path = re.compile(rf"\b{re.escape(alias)}\s*::\s*(?:{SQL_NAMES_ALT})\b")
        hits += len(alias_path.findall(remaining))
    for local in sorted(imported_locals):
        local_ref = re.compile(rf"(?<![:\w.]){re.escape(local)}\b")
        hits += len(local_ref.findall(remaining))
    if wildcard_sql:
        unqualified = re.compile(rf"(?<![:\w.])(?:{SQL_NAMES_ALT})\b")
        hits += len(unqualified.findall(remaining))
        methods = re.compile(
            r"\.\s*(?:execute|execute_many|fetch|fetch_one|fetch_all|fetch_optional)\s*\("
        )
        hits += len(methods.findall(remaining))
    return hits


def production_sources(root: pathlib.Path):
    for top in SCAN_ROOTS:
        base = root / top
        if not base.is_dir():
            continue
        for path in sorted(base.rglob("*.rs")):
            rel = path.relative_to(root)
            parts = rel.parts
            if "src" not in parts[:-1]:
                continue
            if any(part in SKIP_PARTS for part in parts):
                continue
            if path.name == "tests.rs" or path.name.endswith("_tests.rs"):
                continue
            if parts[:2] in EXEMPT_PACKAGES:
                continue
            yield path, rel.as_posix()


def inventory(root: pathlib.Path) -> tuple[dict[str, int], set[str]]:
    hits: dict[str, int] = {}
    seen: set[str] = set()
    for path, rel in production_sources(root):
        seen.add(rel)
        text = path.read_text(errors="ignore")
        masked = mask_non_code(text)
        prod = strip_cfg_test_items(masked)
        count = count_sql_sites(prod)
        if count:
            hits[rel] = count
    return hits, seen


def parse_allowlist(path: pathlib.Path) -> tuple[dict[str, int], list[str]]:
    entries: dict[str, int] = {}
    errors: list[str] = []
    if not path.is_file():
        # Absent allowlist behaves as empty: any production SQL still fails as unlisted.
        return entries, []
    for lineno, raw in enumerate(path.read_text().splitlines(), start=1):
        line = raw.split("#", 1)[0].strip()
        if not line:
            continue
        fields = line.split()
        if len(fields) != 2:
            errors.append(f"malformed allowlist line {lineno}: {raw.strip()!r}")
            continue
        rel, count_text = fields
        try:
            count = int(count_text)
        except ValueError:
            errors.append(f"malformed allowlist count on line {lineno}: {raw.strip()!r}")
            continue
        if count < 0:
            errors.append(f"malformed allowlist negative count on line {lineno}: {raw.strip()!r}")
            continue
        if rel in entries:
            errors.append(f"malformed allowlist duplicate path on line {lineno}: {rel}")
            continue
        entries[rel] = count
    return entries, errors


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=pathlib.Path, default=pathlib.Path(__file__).resolve().parent.parent)
    parser.add_argument("--allowlist", type=pathlib.Path)
    args = parser.parse_args()
    root = args.root.resolve()
    allowlist_path = args.allowlist or (root / DEFAULT_ALLOWLIST)

    hits, seen = inventory(root)
    allowed, errors = parse_allowlist(allowlist_path)

    allowlisted_sites = 0
    for rel in sorted(hits):
        if rel not in allowed:
            errors.append(
                f"production SQL outside storage/migrators: {rel} ({hits[rel]} site(s)); "
                "new SQL must live in crates/storage or crates/migrators "
                "(or be explicitly allowlisted per ADR-022)"
            )

    for rel, allowed_count in sorted(allowed.items()):
        actual = hits.get(rel, 0)
        if rel not in seen:
            errors.append(f"stale allowlist entry: {rel} is not a scanned production source")
        elif actual > allowed_count:
            errors.append(f"allowlisted SQL sites grew: {rel}: {actual} > {allowed_count}")
        elif actual < allowed_count:
            errors.append(
                f"stale allowlist entry: {rel}: {actual} < {allowed_count}; update the allowlist"
            )
        else:
            allowlisted_sites += actual

    if errors:
        for line in sorted(set(errors)):
            print(f"error: {line}", file=sys.stderr)
        return 1
    print(
        f"sql boundary check ok: {allowlisted_sites} allowlisted legacy production SQL "
        f"site(s) across {len(allowed)} file(s); 0 unallowlisted"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
