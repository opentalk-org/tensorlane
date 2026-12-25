"""Regression cases for the public Rust API checks and the API index."""
from pathlib import Path
from unittest import TestCase

from scripts.api import Api, PARSER, ROOT, export_errors


class ExportTests(TestCase):
    def test_module_and_glob_exports(self):
        for source in (
            b"pub mod parser;",
            b"pub mod parser {}",
            b"mod inner { pub mod parser {} } pub use inner::parser as api;",
            b"pub use parser::*;",
            b"pub use parser::{Token, lexer::{Kind, *}};",
            b"pub use parser::{self as syntax, Token};",
            b"pub use chrono;",
        ):
            with self.subTest(source=source):
                self.assertTrue(list(export_errors(Path("lib.rs"), source)))

    def test_explicit_exports_and_source_examples(self):
        source = b'''
        mod parser;
        pub(crate) mod implementation;
        pub use parser::{Token, lexer::{Kind, lex as tokenize}};
        // pub mod example;
        const EXAMPLE: &str = r#"pub use syntax::*;"#;
        #[cfg(test)]
        mod tests { pub mod fixture {} }
        '''
        self.assertEqual(list(export_errors(Path("lib.rs"), source)), [])
        worker = ROOT / "crates/rs-worker/src/lib.rs"
        self.assertEqual(list(export_errors(worker, b"pub use chrono;")), [])

    def test_alias_does_not_rename_the_root_function(self):
        api = Api(Path("lib.rs"), "", set())
        root = b"pub fn parse() {} mod query; pub use query::parse as parse_sql;"
        api.scan(PARSER.parse(root).root_node.named_children)
        query = PARSER.parse(b"pub fn parse() {}").root_node
        api.declarations(query.named_children, Path("query.rs"))
        self.assertEqual(api.functions["parse"][0], Path("lib.rs"))
        self.assertEqual(api.functions["parse_sql"][0], Path("query.rs"))
