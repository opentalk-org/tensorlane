//! Global `<project>.<namespace>.<table>` naming, `namespace` extraction, Guard #1 collision checks,
//! and target resolution for `.tlane`/`.trun` projects.

use crate::ast::{Expr, Item, Span};
use crate::check::{CheckReport, Diag};
use crate::plan::Lowered;
use crate::resolve::Resolved;
use fg_logic::ir::{Name, Target};
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

/// Origin metadata of a top-level (or loop-body) `let` binding for global table naming.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BindingOrigin {
    pub namespace: String,
    pub raw_name: String,
    pub file: PathBuf,
    pub span: Span,
}

/// Extract a file's namespace from its `namespace <ident>` header, or default to the file stem.
/// Emits a diagnostic if multiple `namespace` headers appear in the same file.
pub(crate) fn extract_namespace(path: &Path, items: &[Item], diags: &mut Vec<Diag>) -> String {
    let mut explicit: Option<String> = None;
    for item in items {
        if let Item::Namespace { name, span } = item {
            if explicit.is_some() {
                diags.push(Diag {
                    span: *span,
                    message: "duplicate 'namespace' declaration — a file may declare at most one namespace"
                        .into(),
                });
            } else {
                explicit = Some(name.clone());
            }
        }
    }
    explicit.unwrap_or_else(|| default_namespace(path))
}

/// Default namespace from a file path stem (e.g. `hf.tlane` -> `"hf"`), or `"main"` for inline source.
pub(crate) fn default_namespace(path: &Path) -> String {
    path.file_stem()
        .and_then(|s| s.to_str())
        .filter(|s| !s.is_empty() && !s.starts_with('<'))
        .unwrap_or("main")
        .to_string()
}

/// Collect `BindingOrigin` entries for every `let` binding in `items` (including inside `loop` blocks).
pub(crate) fn collect_origins(
    items: &[Item],
    prefix: Option<&str>,
    ns: &str,
    path: &Path,
    out: &mut Vec<(String, BindingOrigin)>,
) {
    for item in items {
        if let Item::Let { pat, value, span, .. } = item {
            for raw in pat.bound_names() {
                let flat = match prefix {
                    Some(pfx) => format!("{pfx}.{raw}"),
                    None => raw.to_string(),
                };
                out.push((
                    flat,
                    BindingOrigin {
                        namespace: ns.to_string(),
                        raw_name: raw.to_string(),
                        file: path.to_path_buf(),
                        span: *span,
                    },
                ));
            }
            if let Expr::Loop { body, .. } = value {
                collect_origins(body, prefix, ns, path, out);
            }
        }
    }
}

/// Guard #1: fail fast in `fg check` if two non-ephemeral tables/views resolve to the same
/// `<namespace>.<table>` (and thus the same `<project>.<namespace>.<table>`).
pub(crate) fn check_global_collisions(resolved: &Resolved, report: &CheckReport, diags: &mut Vec<Diag>) {
    let is_named_table = |flat: &str| {
        report.tables.contains_key(flat)
            || report.views.contains(flat)
            || report.splits.contains(flat)
    };
    let mut seen: BTreeMap<(String, String), (&Path, Span)> = BTreeMap::new();
    for (flat, origin) in &resolved.origins {
        if !is_named_table(flat) {
            continue;
        }
        // Skip ephemeral bindings (they lower to internal hashes, not named global tables).
        if is_ephemeral_binding(&resolved.items, flat) {
            continue;
        }
        let key = (origin.namespace.clone(), origin.raw_name.clone());
        if let Some((prev_file, _)) = seen.get(&key) {
            let f1 = file_label(prev_file);
            let f2 = file_label(&origin.file);
            diags.push(Diag {
                span: origin.span,
                message: format!(
                    "duplicate global table name '{}.{}' (defined in {} and {}); add 'namespace <name>' to disambiguate",
                    origin.namespace, origin.raw_name, f1, f2
                ),
            });
        } else {
            seen.insert(key, (&origin.file, origin.span));
        }
    }
}

fn is_ephemeral_binding(items: &[Item], name: &str) -> bool {
    for item in items {
        if let Item::Let { pat, tier, value, .. } = item {
            if pat.bound_names().contains(&name) {
                return *tier == crate::ast::Tier::Ephemeral && !matches!(value, Expr::Sql { .. });
            }
            if let Expr::Loop { body, .. } = value
                && is_ephemeral_binding(body, name)
            {
                return true;
            }
        }
    }
    false
}

fn file_label(p: &Path) -> String {
    if p.as_os_str().is_empty() {
        "<inline>".into()
    } else {
        p.file_name().and_then(|s| s.to_str()).unwrap_or("<file>").to_string()
    }
}

/// Resolve the effective project name for global table qualification.
pub fn resolve_project(explicit: Option<&str>, override_proj: Option<&str>, entry: &Path) -> String {
    explicit
        .or(override_proj)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .unwrap_or_else(|| default_namespace(entry))
}

/// Format the global store name `<project>.<namespace>.<table>`.
pub fn qualify_table(project: &str, ns: &str, raw_name: &str) -> String {
    format!("{project}.{ns}.{raw_name}")
}

/// Resolved target from a CLI/Python target string (run name, local or global table, column, or value).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ResolvedTarget {
    Run(String),
    Targets(BTreeSet<Target>),
}

/// Resolve a user-supplied target spec (`run_name`, `table`, `ns.table`, `proj.ns.table`, `table.col`,
/// `proj.ns.table.col`, or `value`) against a `Lowered` project.
pub fn resolve_target(lowered: &Lowered, spec: &str) -> ResolvedTarget {
    if lowered.runs.contains_key(spec) {
        return ResolvedTarget::Run(spec.to_string());
    }
    if let Some(global) = lowered.table_names.get(spec) {
        return ResolvedTarget::Targets([Target::Table(global.clone())].into());
    }
    if has_table(lowered, spec) {
        return ResolvedTarget::Targets([Target::Table(spec.to_string())].into());
    }
    if lowered.graph.nodes.contains_key(&Name::Value(spec.to_string())) {
        return ResolvedTarget::Targets([Target::Value(spec.to_string())].into());
    }
    if let Some((prefix, col)) = spec.rsplit_once('.') {
        if let Some(global) = lowered.table_names.get(prefix) {
            return ResolvedTarget::Targets(
                [Target::Column { table: global.clone(), column: col.to_string() }].into(),
            );
        }
        if has_table(lowered, prefix) {
            return ResolvedTarget::Targets(
                [Target::Column { table: prefix.to_string(), column: col.to_string() }].into(),
            );
        }
    }
    ResolvedTarget::Targets([Target::Table(spec.to_string())].into())
}

fn has_table(lowered: &Lowered, name: &str) -> bool {
    lowered.tables.iter().any(|t| t.name == name)
        || lowered.graph.nodes.keys().any(|n| n.table() == Some(name))
}

/// Quote a SQL identifier if it contains `.` (for `<project>.<namespace>.<table>` in DataFusion).
pub(crate) fn quote_if_dotted(name: &str) -> String {
    if name.contains('.') {
        format!("\"{}\"", name.replace('"', "\"\""))
    } else {
        name.to_string()
    }
}

/// Propagate call-site `BindingOrigin` to bindings expanded inside a `fn` body.
pub(crate) fn record_fn_origins(
    inlined: &Item,
    call_origin: Option<&BindingOrigin>,
    origins: &mut Vec<(String, BindingOrigin)>,
) {
    if let (Item::Let { pat, span, .. }, Some(co)) = (inlined, call_origin) {
        for bn in pat.bound_names() {
            if !origins.iter().any(|(k, _)| k == bn) {
                origins.push((
                    bn.to_string(),
                    BindingOrigin {
                        namespace: co.namespace.clone(),
                        raw_name: bn.to_string(),
                        file: co.file.clone(),
                        span: *span,
                    },
                ));
            }
        }
    }
}

/// Reverse-lookup a global store name back to its local `.tlane` binding name (or itself if unmapped).
pub(crate) fn rev_local(lowered: &Lowered, global: &str) -> String {
    lowered
        .table_names
        .iter()
        .find_map(|(l, g)| (g == global).then(|| l.clone()))
        .unwrap_or_else(|| global.to_owned())
}

/// Pre-populate `local -> global` table/view mappings before lowering so forward references inside
/// `loop { ... }` blocks resolve to the exact `<project>.<namespace>.<table>` name.
pub(crate) fn prepopulate_global_names(
    items: &[Item],
    report: &CheckReport,
    project: &str,
    default_ns: &str,
    origins: &std::collections::HashMap<String, BindingOrigin>,
    eph_bind: &mut std::collections::HashMap<String, String>,
    table_names: &mut BTreeMap<String, String>,
) {
    for item in items {
        if let Item::Let { pat, tier, value, .. } = item {
            let logical = pat.bound_names()[0];
            let is_tbl = matches!(value, Expr::TableBlock(..) | Expr::Sql { .. })
                || report.tables.contains_key(logical)
                || report.views.contains(logical)
                || report.splits.contains(logical);
            if is_tbl && !(*tier == crate::ast::Tier::Ephemeral && !matches!(value, Expr::Sql { .. })) {
                let (ns, raw) = origins
                    .get(logical)
                    .map_or((default_ns, logical), |o| (o.namespace.as_str(), o.raw_name.as_str()));
                let g = qualify_table(project, ns, raw);
                eph_bind.insert(logical.into(), g.clone());
                table_names.insert(logical.into(), g);
            }
            if let Expr::Loop { body, .. } = value {
                prepopulate_global_names(body, report, project, default_ns, origins, eph_bind, table_names);
            }
        }
    }
}
