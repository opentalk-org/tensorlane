//! `.tlane`/`.trun`/`.tvar` lexer, AST, parser, resolver, Python AST inspector, checker, and IR lowerer.

pub mod ast;
pub mod check;
mod check_imports;
mod check_lint;
mod check_reads;
mod check_table;
pub mod codegen;
mod dag;
mod deploy;
mod deploy_check;
pub mod emit;
mod emit_expr;
pub mod fmt;
pub mod graph;
mod graph_edges;
pub mod inspect;
pub mod lexer;
pub mod lower;
mod lower_hash;
mod lower_sql;
mod lower_table;
pub mod lsp;
mod lsp_features;
mod lsp_nav;
pub mod manifest;
pub mod names;
mod parse_expr;
pub mod parser;
mod plan;
pub mod prune;
pub mod pyast;
pub mod pyast_deps;
mod pyast_parse;
pub mod resolve;
mod resolve_expand;
mod sql_arrow;
mod sql_types;
pub use sql_types::{set_base_state, warm_ctx};
pub mod status;
pub mod tvar;
pub mod types;
mod types_compat;

pub use ast::{
    Arg, BinOp, ColDef, Expr, File, FromSource, Item, Lit, Pattern, PyImportItem, SchemaField, Span, SqlPart,
    TableBlock, Tier, TypeBody, TypeDecl, TypeExpr,
};
pub use check::{CheckReport, Diag, OpInfo, TableSchema, check};
pub use codegen::{CodegenError, CodegenReport, CodegenStyle, generate_python_file};
pub use emit::{PrunedSnapshot, emit_pruned_snapshot};
pub use lexer::{LexError, Token, TokenKind, lex};
pub use lower::{
    Lowered, PlanEntry, PlanReport, PlanStatus, RunSpec, TableInit, lower, lower_with_keep,
    lower_with_project, lower_with_vars, plan_diff,
};
pub use lower_sql::sql_view_key_in_graph;
pub use manifest::{CodegenTarget, FgManifest, ProfileConfig};
pub use names::{BindingOrigin, ResolvedTarget, qualify_table, resolve_project, resolve_target};
pub use parser::{ParseError, parse};
pub use prune::{PrunedGraph, prune_graph_to_targets};
pub use pyast::{
    PyAstError, PyClass, PyField, PyFunc, PyModule, PyParam, PyRecordKind, PySymbol, inspect_file, op_key,
    op_key_for_path, parse_python, resolve_py_source,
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
#[path = "tests/names.rs"]
mod names_tests;

#[cfg(test)]
#[path = "tests/pyast_deps.rs"]
mod pyast_deps_tests;

#[cfg(test)]
#[path = "tests/manifest.rs"]
mod manifest_tests;

#[cfg(test)]
#[path = "tests/prune_emit.rs"]
mod prune_emit_tests;
