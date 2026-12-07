//! Static cache planner (`plan_diff`) and config/deploy expression evaluators for `.lane`.

use crate::ast::{Arg, Expr, SqlPart, TypeExpr};
use crate::tvar::{TableSeed, eval_str_with, expr_to_json_with};
use fg_logic::ir::{GraphSpec, Name, Node, Target};
use fg_logic::keys;
use fg_model::ids::{Domain, Key};
use fg_model::rpc::{RunOptions, TableOptions, WorkerDef};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, HashMap};

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct TableInit {
    pub name: String,
    pub fields: Vec<(String, String)>,
    pub literal_rows: Vec<serde_json::Value>,
    pub inline_rows: Vec<serde_json::Value>,
    pub options: TableOptions,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunSpec {
    pub targets: BTreeSet<Target>,
    pub options: RunOptions,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct Lowered {
    pub project: Option<String>,
    pub default_store: Option<String>,
    pub fallback_stores: Vec<String>,
    pub graph: GraphSpec,
    pub workers: Vec<WorkerDef>,
    pub tables: Vec<TableInit>,
    pub seeds: BTreeMap<String, TableSeed>,
    pub runs: BTreeMap<String, RunSpec>,
    pub tags: Vec<String>,
    pub table_names: BTreeMap<String, String>,
    pub table_options: BTreeMap<String, TableOptions>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum PlanStatus {
    Cached,
    StaleOp,
    StaleRecipe,
    New,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlanEntry {
    pub node: String,
    pub op_name: Option<String>,
    pub op_key: Option<Key>,
    pub recipe_key: Option<Key>,
    pub status: PlanStatus,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlanReport {
    pub entries: Vec<PlanEntry>,
    pub cached: usize,
    pub stale: usize,
    pub new_nodes: usize,
}

/// Deterministic BLAKE3 key for a SQL view from its AST-canonical SQL text and bound params.
pub fn sql_view_key(sql: &str, params: &str) -> Key {
    use lance::deps::datafusion::sql::sqlparser::{dialect::GenericDialect, parser::Parser};
    let norm_sql = match Parser::parse_sql(&GenericDialect {}, sql).as_deref() {
        Ok([one]) => one.to_string(),
        _ => sql.split_whitespace().collect::<Vec<_>>().join(" "),
    };
    let norm_params = match params.trim() {
        "" | "null" | "{}" => "{}",
        other => other,
    };
    Key::derive(Domain::Recipe, &[b"sql_view", norm_sql.as_bytes(), norm_params.as_bytes()])
}

/// Compute static cache-hit vs stale status per node without starting any workers.
pub fn plan_diff(
    lowered: &Lowered,
    target: Option<&str>,
    stored_ops: &[(String, Key)],
    stored_recipes: &[(String, String, Key)],
) -> PlanReport {
    let ops_map: HashMap<&str, Key> = stored_ops.iter().map(|(n, k)| (n.as_str(), *k)).collect();
    let rec_map: HashMap<(&str, &str), Key> =
        stored_recipes.iter().map(|(t, c, k)| ((t.as_str(), c.as_str()), *k)).collect();
    let selected = target.map(|t| select_plan_nodes(lowered, t));
    let mut plan = PlanReport::default();

    for (name, node) in &lowered.graph.nodes {
        if selected.as_ref().is_some_and(|sel| !sel.contains(name)) {
            continue;
        }
        let (label, rec_id) = match name {
            Name::Column { table, column } => {
                (format!("{table}.{column}"), (table.as_str(), column.as_str()))
            }
            Name::Rows(t) | Name::View(t) | Name::Actor(t) | Name::Value(t) => (t.clone(), (t.as_str(), "")),
            Name::Writer { table, source } => {
                (format!("{table}<-{source}"), (table.as_str(), source.as_str()))
            }
        };
        let (op_opt, rkey_opt) = match node {
            Node::Column { op, params, constants, .. }
            | Node::Value { op, params, constants }
            | Node::Rows { op, params, constants, .. }
            | Node::Actor { op, params, constants } => {
                (Some(op), Some(keys::recipe_key(&op.op_key, &constants.0, &keys::binding(params.values()))))
            }
            Node::View { sql, params } => (None, Some(sql_view_key(sql, params))),
            Node::Writer { .. } => (None, None),
        };
        let status = match (op_opt, rkey_opt) {
            (Some(op), Some(rk)) => match (ops_map.get(op.name.as_str()), rec_map.get(&rec_id)) {
                (None, None) => PlanStatus::New,
                (Some(&sk), _) if sk != op.op_key => PlanStatus::StaleOp,
                (_, Some(&sr)) if sr != Key::default() && sr != op.op_key && sr != rk => {
                    PlanStatus::StaleRecipe
                }
                _ => PlanStatus::Cached,
            },
            (None, Some(sk)) => match rec_map.get(&rec_id) {
                None => PlanStatus::New,
                Some(&sr) if sr != Key::default() && sr != sk => PlanStatus::StaleRecipe,
                Some(_) => PlanStatus::Cached,
            },
            _ if rec_map.contains_key(&rec_id)
                || matches!(name, Name::Writer { table, .. } if rec_map.contains_key(&(table.as_str(), ""))) =>
            {
                PlanStatus::Cached
            }
            _ => PlanStatus::New,
        };
        match status {
            PlanStatus::Cached => plan.cached += 1,
            PlanStatus::StaleOp | PlanStatus::StaleRecipe => plan.stale += 1,
            PlanStatus::New => plan.new_nodes += 1,
        }
        plan.entries.push(PlanEntry {
            node: label,
            op_name: op_opt.map(|o| o.name.clone()),
            op_key: op_opt.map(|o| o.op_key),
            recipe_key: rkey_opt,
            status,
        });
    }
    plan
}

fn select_plan_nodes(lowered: &Lowered, t: &str) -> BTreeSet<Name> {
    let mut roots = BTreeSet::new();
    let add_table = |tbl: &str, out: &mut BTreeSet<Name>| {
        out.extend(
            lowered
                .graph
                .nodes
                .keys()
                .filter(|n| n.table() == Some(tbl) || matches!(n, Name::Value(v) if v == tbl))
                .cloned(),
        );
    };
    let targets = match crate::names::resolve_target(lowered, t) {
        crate::names::ResolvedTarget::Run(r) => lowered.runs[&r].targets.clone(),
        crate::names::ResolvedTarget::Targets(ts) => ts,
    };
    for tgt in &targets {
        match tgt {
            Target::Column { table, column } => {
                _ = roots.insert(Name::Column { table: table.clone(), column: column.clone() });
            }
            Target::Value(v) => {
                _ = roots.insert(Name::Value(v.clone()));
            }
            Target::Writer { table, source } => {
                _ = roots.insert(Name::Writer { table: table.clone(), source: source.clone() });
            }
            Target::Table(tbl) => add_table(tbl, &mut roots),
        }
    }
    let (mut all, mut stack) = (roots.clone(), roots.into_iter().collect::<Vec<_>>());
    while let Some(cur) = stack.pop() {
        for dep in lowered.graph.deps(&cur) {
            if all.insert(dep.clone()) {
                stack.push(dep);
            }
        }
    }
    all
}

pub(crate) fn find_arg<'a>(args: &'a [Arg], name: &str) -> Option<&'a Arg> {
    args.iter().find(|a| a.name.as_deref() == Some(name))
}
pub(crate) fn callee_name(expr: &Expr) -> Option<&str> {
    match expr {
        Expr::Ident(n, _) => Some(n.as_str()),
        Expr::Call { callee, .. } => callee_name(callee),
        _ => None,
    }
}
pub(crate) fn expr_path(expr: &Expr) -> Option<String> {
    match expr {
        Expr::Ident(n, _) => Some(n.clone()),
        Expr::Field { base, field, .. } => Some(format!("{}.{field}", expr_path(base)?)),
        _ => None,
    }
}
pub(crate) fn fmt_type(ty: &TypeExpr) -> String {
    match ty {
        TypeExpr::Named(n) => n.clone(),
        TypeExpr::List(t) => format!("list[{}]", fmt_type(t)),
        TypeExpr::Dict(k, v) => format!("dict[{}, {}]", fmt_type(k), fmt_type(v)),
        TypeExpr::Optional(t) => format!("{}?", fmt_type(t)),
    }
}
pub(crate) fn short_hash(seed: &str) -> String {
    format!("_{}", &blake3::hash(seed.as_bytes()).to_hex()[..12])
}
pub(crate) fn find_stream_by(args: &[Arg], vars: &BTreeMap<String, Expr>) -> Option<String> {
    find_arg(args, "by").and_then(|b| eval_str_with(&b.value, vars)).or_else(|| {
        args.iter().find_map(|a| match &a.value {
            Expr::Stream { args: sa, .. } => find_arg(sa, "by").and_then(|b| eval_str_with(&b.value, vars)),
            _ => None,
        })
    })
}
pub(crate) fn sql_params_json(params: &[Arg], vars: &BTreeMap<String, Expr>) -> String {
    let map: BTreeMap<String, serde_json::Value> = params
        .iter()
        .enumerate()
        .map(|(i, a)| (a.name.clone().unwrap_or_else(|| format!("p{i}")), expr_to_json_with(&a.value, vars)))
        .collect();
    serde_json::to_string(&map).unwrap_or_else(|_| "null".into())
}

pub(crate) fn render_sql(parts: &[SqlPart], resolve: impl Fn(&str) -> String) -> String {
    parts
        .iter()
        .map(|p| match p {
            SqlPart::Text(t) => t.clone(),
            SqlPart::Interp(Expr::VersionAt { base, tag, .. }) => {
                let b = expr_path(base).unwrap_or_default();
                format!("\"{}@{tag}\"", resolve(&b))
            }
            SqlPart::Interp(Expr::Ident(n, _)) => crate::names::quote_if_dotted(&resolve(n)),
            SqlPart::Interp(other) => {
                let p = expr_path(other).unwrap_or_default();
                crate::names::quote_if_dotted(&resolve(&p))
            }
        })
        .collect()
}

pub(crate) fn is_const_binding(value: &Expr) -> bool {
    matches!(value, Expr::Lit(..) | Expr::List(..) | Expr::Tuple(..) | Expr::Record(..))
        || matches!(value, Expr::Call { callee, .. } if matches!(callee_name(callee), Some("secret" | "param" | "env" | "remote")))
}

pub(crate) fn is_call_opt(a: &Arg) -> bool {
    matches!(a.name.as_deref(), Some("key" | "by" | "resume"))
}

pub(crate) fn is_untyped_dict(ty: &str) -> bool {
    let t: String = ty.chars().filter(|c| !c.is_whitespace()).collect();
    let t = t.strip_suffix('?').unwrap_or(&t);
    for part in t.split('|') {
        let p = part.trim();
        if matches!(
            p,
            "dict"
                | "Dict"
                | "Any"
                | "any"
                | "object"
                | "dict[str,Any]"
                | "Dict[str,Any]"
                | "Mapping[str,Any]"
                | "dict[str,object]"
                | "Dict[str,object]"
                | "Mapping[str,object]"
        ) {
            return true;
        }
        for wrap in [
            "Iterator[",
            "Iterable[",
            "Generator[",
            "list[",
            "List[",
            "Sequence[",
            "Optional[",
            "NotRequired[",
        ] {
            if let Some(inner) = p.strip_prefix(wrap).and_then(|s| s.strip_suffix(']')) {
                let first = inner.split(',').next().unwrap_or(inner);
                if is_untyped_dict(first) {
                    return true;
                }
            }
        }
    }
    false
}

/// Builds the `(ephemeral_view_name, sql)` for a `from src[Type]` typed stream split.
pub(crate) fn typed_split_view(
    table: &str,
    src_resolved: &str,
    index: &Expr,
    report: &crate::check::CheckReport,
) -> Option<(String, String)> {
    let (ty_key, py_name) = match index {
        Expr::Ident(ty, _) => (ty.as_str(), report.ops.get(ty).map_or(ty.as_str(), |i| i.py_name.as_str())),
        Expr::Lit(crate::ast::Lit::Str(ty), _) => (ty.as_str(), ty.as_str()),
        _ => return None,
    };
    let (esc_src, esc_ty) = (src_resolved.replace('"', "\"\""), py_name.replace('\'', "''"));
    let cols: Vec<String> = report
        .records
        .get(ty_key)
        .map(|fs| {
            fs.iter()
                .filter(|f| f.name != "_id")
                .map(|f| format!("\"{}\"", f.name.replace('"', "\"\"")))
                .collect()
        })
        .unwrap_or_default();
    let select = if cols.is_empty() { "*".to_string() } else { format!("_id, {}", cols.join(", ")) };
    let sql = format!(
        "SELECT {select} FROM \"{esc_src}\" WHERE __fg_type = '{esc_ty}' OR __fg_type LIKE '%:{esc_ty}'"
    );
    Some((short_hash(&format!("{table}:of:{src_resolved}:{py_name}")), sql))
}

/// Forbid `fn` returning `sql\`...\`` directly (`fn` is for subgraph grouping/reuse, not SQL shorthands).
pub(crate) fn check_sql_fn_macro(name: &str, ret: Option<&Expr>, diags: &mut Vec<crate::check::Diag>) {
    if let Some(Expr::Sql { span, .. }) = ret {
        diags.push(crate::check::Diag {
            span: *span,
            message: format!(
                "fn '{name}' cannot return sql directly — use fn only for grouping/reusing tables & views (let ...; return ...), and write SQL expressions inline"
            ),
        });
    }
}

/// Enforce SQL view hygiene: forbid `UNION` and query-stitching `sql` `fn` macros (and `UNNEST`/`LATERAL` in strict mode).
pub(crate) fn check_sql_hygiene(
    items: &[crate::ast::Item],
    strict: bool,
    diags: &mut Vec<crate::check::Diag>,
) {
    for item in items {
        match item {
            crate::ast::Item::Fn { name, body, ret, .. } => {
                check_sql_fn_macro(name, ret.as_ref(), diags);
                check_sql_hygiene(body, strict, diags);
            }
            crate::ast::Item::Let { value, .. } => check_expr_sql(value, strict, diags),
            _ => {}
        }
    }
}

fn check_expr_sql(expr: &Expr, strict: bool, diags: &mut Vec<crate::check::Diag>) {
    match expr {
        Expr::Sql { parts, span, .. } => {
            let up = clean_sql_upper(parts);
            if has_kw(&up, "UNION") {
                diags.push(crate::check::Diag {
                    span: *span,
                    message: "UNION is not allowed in sql views — define each branch as its own table/view and combine them with a multi-writer spread: let x $= [...a, ...b]".into(),
                });
            }
            if strict && (has_kw(&up, "UNNEST") || has_kw(&up, "LATERAL")) {
                diags.push(crate::check::Diag {
                    span: *span,
                    message: "UNNEST/LATERAL is not allowed in strict sql views — emit child rows from a 1->N generator op so every row has a first-class _id and cell cache key".into(),
                });
            }
            if strict && let Some(alias) = crate::types::find_single_letter_sql_alias(parts) {
                diags.push(crate::check::Diag {
                    span: *span,
                    message: format!("single-letter SQL table alias '{alias}' is not allowed in strict mode — use a descriptive alias (e.g. seg, feat, rec, label)"),
                });
            }
        }
        Expr::TableBlock(tb, _) => tb.sources.iter().for_each(|s| check_expr_sql(&s.expr, strict, diags)),
        Expr::Loop { body, .. } => check_sql_hygiene(body, strict, diags),
        _ => {}
    }
}

fn clean_sql_upper(parts: &[SqlPart]) -> String {
    let mut raw = String::new();
    for p in parts {
        if let SqlPart::Text(t) = p {
            raw.push_str(t);
            raw.push(' ');
        }
    }
    let (b, mut out, mut i) = (raw.as_bytes(), String::with_capacity(raw.len()), 0);
    while i < b.len() {
        if b[i] == b'\'' {
            out.push(' ');
            i += 1;
            while i < b.len() {
                if b[i] == b'\'' && b.get(i + 1) == Some(&b'\'') {
                    i += 2;
                    continue;
                }
                if b[i] == b'\'' {
                    i += 1;
                    break;
                }
                i += 1;
            }
        } else if b[i] == b'-' && b.get(i + 1) == Some(&b'-') {
            while i < b.len() && b[i] != b'\n' {
                i += 1;
            }
        } else if b[i] == b'/' && b.get(i + 1) == Some(&b'*') {
            i += 2;
            while i + 1 < b.len() && !(b[i] == b'*' && b[i + 1] == b'/') {
                i += 1;
            }
            i = (i + 2).min(b.len());
        } else {
            out.push((b[i] as char).to_ascii_uppercase());
            i += 1;
        }
    }
    out
}

fn has_kw(up: &str, kw: &str) -> bool {
    let bytes = up.as_bytes();
    let mut start = 0;
    while let Some(pos) = up[start..].find(kw) {
        let abs = start + pos;
        let pre = abs == 0 || !(bytes[abs - 1].is_ascii_alphanumeric() || bytes[abs - 1] == b'_');
        let end = abs + kw.len();
        let post = end == bytes.len() || !(bytes[end].is_ascii_alphanumeric() || bytes[end] == b'_');
        if pre && post {
            return true;
        }
        start = abs + 1;
    }
    false
}
