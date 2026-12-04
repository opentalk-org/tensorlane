//! `.tlane`/`.trun`/`.tvar` lexer, AST, parser, resolver, Python AST inspector, checker, and IR lowerer.

pub mod ast;
pub mod check;
pub mod codegen;
mod dag;
mod deploy;
pub mod deriv;
pub mod lexer;
pub mod lower;
pub mod lsp;
mod lsp_features;
mod parse_expr;
pub mod parser;
mod plan;
pub mod pyast;
pub mod resolve;
pub mod status;
pub mod tvar;
pub mod types;

pub use ast::{
    Arg, BinOp, ColDef, Expr, File, FromSource, Item, Lit, Pattern, PyImportItem, SchemaField, Span, SqlPart,
    TableBlock, Tier, TypeBody, TypeDecl, TypeExpr,
};
pub use check::{CheckReport, Diag, OpInfo, TableSchema, check};
pub use codegen::{CodegenError, CodegenReport, CodegenStyle, default_package_name, generate_python_package};
pub use deriv::{derivation_keys, is_derived_table};
pub use lexer::{LexError, Token, TokenKind, lex};
pub use lower::{
    Lowered, PlanEntry, PlanReport, PlanStatus, RunSpec, TableInit, lower, lower_with_vars, plan_diff,
};
pub use parser::{ParseError, parse};
pub use pyast::{
    PyAstError, PyClass, PyField, PyFunc, PyModule, PyParam, PyRecordKind, PySymbol, inspect_file, op_key,
    parse_python, resolve_py_source,
};
pub use resolve::{Error, Resolved, load_project, resolve_file};
pub use status::{
    DriftBucket, ExplainCause, ExplainReport, StatusReport, StoreTableInfo, TableStatusEntry,
    build_explain_report, build_status_report, classify_store_kind,
};
pub use tvar::{TableSeed, TvarBindings, load_tvar_file, parse_tvar};
pub use types::check_structural_compat;

#[cfg(test)]
#[path = "tests/check_lower.rs"]
mod check_lower_tests;

#[cfg(test)]
#[path = "tests/types_codegen.rs"]
mod types_codegen_tests;

#[cfg(test)]
#[path = "tests/status.rs"]
mod status_tests;

#[cfg(test)]
#[path = "tests/deriv.rs"]
mod deriv_tests;
