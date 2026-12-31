#!/usr/bin/env python3
"""Self-tests for scripts/check-sql-boundaries.py (CORE-004)."""

import pathlib
import subprocess
import sys
import tempfile
import unittest

SCRIPT = pathlib.Path(__file__).resolve().with_name("check-sql-boundaries.py")


def write(root: pathlib.Path, rel: str, content: str) -> pathlib.Path:
    path = root / rel
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(content)
    return path


def run_checker(root: pathlib.Path, allowlist: pathlib.Path | None = None):
    cmd = [sys.executable, str(SCRIPT), "--root", str(root)]
    if allowlist is not None:
        cmd += ["--allowlist", str(allowlist)]
    return subprocess.run(cmd, capture_output=True, text=True)


class SqlBoundaryTests(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.root = pathlib.Path(self._tmp.name)
        self.addCleanup(self._tmp.cleanup)

    def test_clean_tree_passes(self):
        write(self.root, "apps/demo/src/lib.rs", "pub fn add(a: i32, b: i32) -> i32 { a + b }\n")
        write(self.root, "scripts/legacy-sql-allowlist.txt", "apps/demo/src/lib.rs 0\n")
        result = run_checker(self.root)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("sql boundary check ok", result.stdout)

    def test_new_production_sql_fails_without_allowlist(self):
        write(
            self.root,
            "apps/demo/src/handler.rs",
            'pub async fn load(pool: &sqlx::PgPool) { sqlx::query("SELECT 1").execute(pool).await; }\n',
        )
        result = run_checker(self.root)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("apps/demo/src/handler.rs", result.stderr)
        self.assertIn("allowlist", result.stderr)

    def test_all_flagged_sqlx_constructs_are_detected(self):
        sites = [
            'sqlx::query("SELECT 1")',
            'sqlx::query_as("SELECT 1")',
            'sqlx::query_scalar("SELECT 1")',
            'sqlx::query_file("q.sql")',
            'sqlx::query_file_as("q.sql")',
            'sqlx::query_file_scalar("q.sql")',
            'sqlx::query!("SELECT 1")',
            'sqlx::query_as!("SELECT 1")',
            'sqlx::raw_sql("SELECT 1")',
            'sqlx::raw_sql!("SELECT 1")',
            'sqlx::Executor::execute',
            'sqlx::QueryBuilder::new("SELECT 1")',
            'sqlx::query_unchecked!("SELECT 1")',
            'sqlx::query_as_unchecked!("SELECT 1")',
            'sqlx::query_scalar_unchecked!("SELECT 1")',
            'sqlx::query_file_unchecked!("q.sql")',
            'sqlx::query_file_as_unchecked!("q.sql")',
            'sqlx::query_file_scalar_unchecked!("q.sql")',
        ]
        body = "\n".join(f"pub fn f{i}() {{ let _ = {site}; }}" for i, site in enumerate(sites))
        write(self.root, "crates/engine/src/sql_sites.rs", body + "\n")
        result = run_checker(self.root)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("18 site(s)", result.stderr)

    def test_allowed_crates_are_exempt(self):
        write(self.root, "crates/storage/src/lib.rs", 'pub fn q() { sqlx::query("SELECT 1"); }\n')
        write(self.root, "crates/migrators/src/lib.rs", 'pub fn q() { sqlx::raw_sql("DDL"); }\n')
        write(self.root, "crates/testkit/src/lib.rs", 'pub fn q() { sqlx::query("CREATE DATABASE"); }\n')
        result = run_checker(self.root)
        self.assertEqual(result.returncode, 0, result.stderr)

    def test_inline_cfg_test_and_attributes_are_excluded(self):
        source = """
pub fn production() -> i32 { 1 }

#[cfg(test)]
mod tests {
    #[tokio::test]
    async fn uses_sql() {
        let _ = sqlx::query("SELECT '{ not a brace }'");
        let _ = sqlx::query_as("SELECT 1");
    }
}

#[cfg(test)]
use sqlx::query as _;
"""
        write(self.root, "crates/engine/src/service.rs", source)
        result = run_checker(self.root)
        self.assertEqual(result.returncode, 0, result.stderr)

    def test_test_directories_and_test_files_are_excluded(self):
        write(self.root, "crates/engine/tests/integration.rs", 'fn t() { sqlx::query("SELECT 1"); }\n')
        write(self.root, "crates/engine/src/examples/demo.rs", 'fn t() { sqlx::query("SELECT 1"); }\n')
        write(self.root, "crates/engine/src/tests.rs", 'fn t() { sqlx::query("SELECT 1"); }\n')
        write(self.root, "crates/engine/src/foo_tests.rs", 'fn t() { sqlx::query("SELECT 1"); }\n')
        write(self.root, "apps/demo/src/bar_test_support.rs", 'fn t() { sqlx::query("SELECT 1"); }\n')
        result = run_checker(self.root)
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertIn("bar_test_support.rs", result.stderr)
        self.assertNotIn("integration.rs", result.stderr)
        self.assertNotIn("examples/demo.rs", result.stderr)
        self.assertNotIn("src/tests.rs", result.stderr)
        self.assertNotIn("foo_tests.rs", result.stderr)

    def test_whitespace_and_word_boundaries(self):
        write(
            self.root,
            "apps/demo/src/space.rs",
            'pub fn q() { let _ = sqlx :: query ("SELECT 1"); }\n',
        )
        result = run_checker(self.root)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("apps/demo/src/space.rs (1 site(s))", result.stderr)

        clean = pathlib.Path(self._tmp.name + "-clean")
        clean.mkdir(parents=True, exist_ok=True)
        self.addCleanup(lambda: __import__("shutil").rmtree(clean, ignore_errors=True))
        write(
            clean,
            "apps/demo/src/helper.rs",
            'pub fn not_sql() { let _ = sqlx::query_helper("SELECT 1"); '
            'let _ = sqlx::QueryBuilderExtra::new("SELECT 1"); }\n',
        )
        clean_result = run_checker(clean)
        self.assertEqual(clean_result.returncode, 0, clean_result.stderr)

    def test_imported_and_aliased_sql_constructs_are_detected(self):
        cases = {
            "import_plain.rs": 'use sqlx::query;\npub fn q() { let _ = query("SELECT 1"); }\n',
            "import_alias.rs": 'use sqlx::query as q;\npub fn load() { let _ = q("SELECT 1"); }\n',
            "import_grouped.rs": (
                'use sqlx::{postgres::PgPool, query_as as qa};\n'
                'pub fn q() { let _ = qa("SELECT 1"); }\n'
            ),
            "import_prelude.rs": "use sqlx::prelude::*;\npub fn q() {}\n",
            "import_ws.rs": 'use sqlx :: { query };\npub fn load() { let _ = query("SELECT 1"); }\n',
        }
        for name, source in cases.items():
            write(self.root, f"apps/demo/src/{name}", source)
        result = run_checker(self.root)
        self.assertNotEqual(result.returncode, 0)
        for name in cases:
            self.assertIn(f"apps/demo/src/{name} (1 site(s))", result.stderr)

    def test_imported_and_aliased_calls_are_counted_per_call_site(self):
        write(
            self.root,
            "apps/demo/src/import_growth.rs",
            'use sqlx::query;\n'
            'pub fn one() { let _ = query("SELECT 1"); }\n'
            'pub fn two() { let _ = query("SELECT 2"); }\n',
        )
        result = run_checker(self.root)
        self.assertIn("apps/demo/src/import_growth.rs (2 site(s))", result.stderr)

        write(
            self.root,
            "scripts/legacy-sql-allowlist.txt",
            "apps/demo/src/import_growth.rs 1\n",
        )
        pinned = run_checker(self.root)
        self.assertNotEqual(pinned.returncode, 0)
        self.assertIn("grew", pinned.stderr)

    def test_extern_crate_alias_sql_is_detected(self):
        write(
            self.root,
            "apps/demo/src/extern_alias.rs",
            'extern crate sqlx as db;\n'
            'pub fn load() { let _ = db::query("SELECT 1"); let _ = db::query_unchecked!("SELECT 2"); }\n',
        )
        result = run_checker(self.root)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("apps/demo/src/extern_alias.rs (2 site(s))", result.stderr)

    def test_reexport_and_cross_module_sql_imports_are_detected(self):
        write(
            self.root,
            "apps/demo/src/reexport.rs",
            "pub use sqlx::query;\n",
        )
        write(
            self.root,
            "apps/demo/src/consumer.rs",
            'use crate::db::query;\n'
            'pub fn load(pool: &sqlx::PgPool) { let _ = query("SELECT 1").execute(pool); }\n',
        )
        result = run_checker(self.root)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("apps/demo/src/reexport.rs (1 site(s))", result.stderr)
        self.assertIn("apps/demo/src/consumer.rs (1 site(s))", result.stderr)

    def test_wildcard_and_grouped_wildcard_sql_calls_are_counted(self):
        write(
            self.root,
            "apps/demo/src/wildcard.rs",
            'use sqlx::*;\n'
            'pub fn a() { let _ = query("SELECT 1"); }\n'
            'pub fn b() { let _ = query("SELECT 2"); }\n'
            'pub fn c() { let _ = query("SELECT 3"); }\n',
        )
        write(
            self.root,
            "apps/demo/src/grouped_wildcard.rs",
            'use sqlx::{self, *};\n'
            'pub fn a() { let _ = query("SELECT 1"); }\n'
            'pub fn b() { let _ = query_as("SELECT 2"); }\n',
        )
        result = run_checker(self.root)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("apps/demo/src/wildcard.rs (4 site(s))", result.stderr)
        self.assertIn("apps/demo/src/grouped_wildcard.rs (3 site(s))", result.stderr)

    def test_anonymous_import_alias_ignores_underscore_bindings(self):
        write(
            self.root,
            "apps/demo/src/anonymous.rs",
            'use sqlx::query as _;\n'
            'pub fn a() { let _ = 1; let _ = 2; let _ = 3; }\n',
        )
        result = run_checker(self.root)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("apps/demo/src/anonymous.rs (1 site(s))", result.stderr)

    def test_non_sql_sqlx_imports_are_clean(self):
        write(
            self.root,
            "apps/demo/src/types.rs",
            "use sqlx::PgPool;\nuse sqlx::types::Json;\npub fn f(_p: PgPool) {}\n",
        )
        result = run_checker(self.root)
        self.assertEqual(result.returncode, 0, result.stderr)

    def test_cfg_test_in_comments_or_strings_does_not_hide_production_sql(self):
        cases = {
            "line_comment.rs": (
                "// #[cfg(test)]\n"
                'pub fn prod() { let _ = sqlx::query("SELECT 1"); }\n'
            ),
            "block_comment.rs": (
                "/* #[cfg(test)] */\n"
                'pub fn prod() { let _ = sqlx::query("SELECT 1"); }\n'
            ),
            "string_attr.rs": (
                '#[doc = "#[cfg(test)]"]\n'
                'pub fn prod() { let _ = sqlx::query("SELECT 1"); }\n'
            ),
            "raw_string_attr.rs": (
                '#[doc = r#"#[cfg(test)]"#]\n'
                'pub fn prod() { let _ = sqlx::query("SELECT 1"); }\n'
            ),
        }
        for name, source in cases.items():
            write(self.root, f"apps/demo/src/{name}", source)
        result = run_checker(self.root)
        self.assertNotEqual(result.returncode, 0)
        for name in cases:
            self.assertIn(f"apps/demo/src/{name} (1 site(s))", result.stderr)

    def test_cfg_test_byte_and_c_strings_do_not_hide_production_sql(self):
        source = r'''
#[cfg(test)]
mod tests {
    const A: &[u8] = b"{";
    const B: &str = br#"{"#;
    const C: &std::ffi::CStr = c"{";
    const D: char = '}';
}
pub fn prod() { let _ = sqlx::query("SELECT 1"); }
'''
        write(self.root, "apps/demo/src/bytes.rs", source)
        result = run_checker(self.root)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("apps/demo/src/bytes.rs (1 site(s))", result.stderr)

    def test_cfg_all_test_attribute_is_excluded(self):
        source = '''
#[cfg(all(test, feature = "extra"))]
mod first {
    fn t() { let _ = sqlx::query("SELECT 1"); }
}

#[cfg(all(feature = "extra", test))]
mod second {
    fn t() { let _ = sqlx::query_as("SELECT 1"); }
}

pub fn prod() -> i32 { 1 }
'''
        write(self.root, "apps/demo/src/cfg_all.rs", source)
        result = run_checker(self.root)
        self.assertEqual(result.returncode, 0, result.stderr)

    def test_cfg_not_test_production_sql_is_still_detected(self):
        source = '''
#[cfg(not(test))]
pub fn prod() { let _ = sqlx::query("SELECT 1"); }
'''
        write(self.root, "apps/demo/src/cfg_not.rs", source)
        result = run_checker(self.root)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("apps/demo/src/cfg_not.rs (1 site(s))", result.stderr)

    def test_cfg_test_field_attribute_does_not_hide_production_sql(self):
        source = '''
struct S {
    #[cfg(test)]
    test_only: i32,
}
pub fn prod() { let _ = sqlx::query("SELECT 1"); }
'''
        write(self.root, "apps/demo/src/field.rs", source)
        result = run_checker(self.root)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("apps/demo/src/field.rs (1 site(s))", result.stderr)

    def test_sqlx_text_inside_string_literals_is_not_a_sql_site(self):
        source = r'''
pub const DOC: &str = "sqlx::query(\"SELECT 1\")";
pub const RAW: &str = r#"sqlx::raw_sql("DDL")"#;
pub fn prod() {}
'''
        write(self.root, "apps/demo/src/doc.rs", source)
        result = run_checker(self.root)
        self.assertEqual(result.returncode, 0, result.stderr)

    def test_exact_allowlist_count_passes_and_growth_fails(self):
        rel = "crates/engine/src/legacy.rs"
        write(self.root, rel, 'pub fn q() { sqlx::query("SELECT 1"); }\n')
        write(self.root, "scripts/legacy-sql-allowlist.txt", f"# legacy\n{rel} 1\n")
        result = run_checker(self.root)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("1 allowlisted", result.stdout)

        write(
            self.root,
            rel,
            'pub fn q() { sqlx::query("SELECT 1"); sqlx::query("SELECT 2"); }\n',
        )
        grown = run_checker(self.root)
        self.assertNotEqual(grown.returncode, 0)
        self.assertIn("grew", grown.stderr)

    def test_allowlist_shrink_or_missing_file_is_stale(self):
        rel = "crates/engine/src/legacy.rs"
        write(self.root, rel, "")
        write(self.root, "scripts/legacy-sql-allowlist.txt", f"{rel} 1\n")
        result = run_checker(self.root)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("stale allowlist entry", result.stderr)

    def test_allowlisted_and_new_unlisted_file_coexist(self):
        legacy = "apps/demo/src/legacy.rs"
        new = "apps/demo/src/new.rs"
        write(self.root, legacy, 'pub fn q() { sqlx::query("SELECT 1"); }\n')
        write(self.root, new, 'pub fn q() { sqlx::query("SELECT 1"); }\n')
        write(self.root, "scripts/legacy-sql-allowlist.txt", f"{legacy} 1\n")
        result = run_checker(self.root)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn(new, result.stderr)
        self.assertNotIn(f"outside storage/migrators: {legacy}", result.stderr)

    def test_malformed_allowlist_fails_loudly(self):
        write(self.root, "scripts/legacy-sql-allowlist.txt", "not-a-valid-line\n")
        result = run_checker(self.root)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("malformed allowlist", result.stderr)


if __name__ == "__main__":
    unittest.main()
