//! Static cache planner (`plan_diff`) and config/deploy expression evaluators for `.lane`.

use crate::ast::{Arg, Expr, Lit, SqlPart, TypeExpr};
use fg_logic::ir::{BatchSpec, Exec, GraphSpec, Name, Node, Target};
use fg_logic::keys;
use fg_model::ids::Key;
use fg_model::rpc::{Listing, RunOptions, Slice, SliceRows, TableOptions, WorkerDef};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, HashMap};

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct TableInit {
    pub name: String,
    pub fields: Vec<(String, String)>,
    pub literal_rows: Vec<serde_json::Value>,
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
    pub graph: GraphSpec,
    pub workers: Vec<WorkerDef>,
    pub tables: Vec<TableInit>,
    pub runs: BTreeMap<String, RunSpec>,
    pub tags: Vec<String>,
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
            Node::View { .. } | Node::Writer { .. } => (None, None),
        };
        let status = match (op_opt, rkey_opt) {
            (Some(op), Some(rk)) => match (ops_map.get(op.name.as_str()), rec_map.get(&rec_id)) {
                (None, None) => PlanStatus::New,
                (Some(&sk), _) if sk != op.op_key => PlanStatus::StaleOp,
                (_, Some(&sr)) if sr != rk => PlanStatus::StaleRecipe,
                _ => PlanStatus::Cached,
            },
            _ if rec_map.contains_key(&rec_id) => PlanStatus::Cached,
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
    if let Some(run) = lowered.runs.get(t) {
        for tgt in &run.targets {
            match tgt {
                Target::Column { table, column } => {
                    _ = roots.insert(Name::Column { table: table.clone(), column: column.clone() })
                }
                Target::Value(v) => _ = roots.insert(Name::Value(v.clone())),
                Target::Writer { table, source } => {
                    _ = roots.insert(Name::Writer { table: table.clone(), source: source.clone() })
                }
                Target::Table(tbl) => add_table(tbl, &mut roots),
            }
        }
    } else if let Some((tbl, col)) = t.split_once('.') {
        roots.insert(Name::Column { table: tbl.into(), column: col.into() });
    } else {
        add_table(t, &mut roots);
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

pub(crate) fn lower_worker(name: &str, args: &[Arg]) -> WorkerDef {
    let ops = match find_arg(args, "ops").map(|a| &a.value) {
        Some(Expr::List(xs, _)) => xs
            .iter()
            .filter_map(|e| match e {
                Expr::Ident(n, _) => Some(Listing { op: n.clone(), graph: None }),
                Expr::Field { base, field, .. } => {
                    Some(Listing { op: field.clone(), graph: expr_path(base) })
                }
                _ => None,
            })
            .collect(),
        _ => Vec::new(),
    };
    let num = |k| find_arg(args, k).and_then(|a| eval_num(&a.value));
    WorkerDef {
        name: name.into(),
        ops,
        env: find_arg(args, "env").and_then(|a| eval_str(&a.value)),
        cpu: num("cpu").unwrap_or(1.0),
        gpu: num("gpu").unwrap_or(0.0),
        memory: find_arg(args, "memory").and_then(|a| eval_size(&a.value)).unwrap_or_else(|| "4GB".into()),
        count: num("count").map_or(1, |n| n as u32),
        hosts: find_arg(args, "hosts").map(|a| eval_str_list(&a.value)).unwrap_or_default(),
    }
}

pub(crate) fn parse_exec(args: &[Arg]) -> Exec {
    let mut e = Exec::default();
    let num = |xs: &[Arg], k| find_arg(xs, k).and_then(|a| eval_num(&a.value));
    if let Some(n) = num(args, "retries") {
        e.retries = n as u32;
    }
    if let Some(n) = num(args, "concurrency") {
        e.concurrency = n as u32;
    }
    if let Some(Expr::Lit(Lit::DurationMs(ms), _)) = find_arg(args, "timeout").map(|a| &a.value) {
        e.timeout_ms = Some(*ms);
    }
    e.profile = find_arg(args, "profile").and_then(|a| eval_str(&a.value));
    if let Some(Expr::Call { args: ba, .. }) = find_arg(args, "batch").map(|a| &a.value) {
        let wait = match find_arg(ba, "wait").map(|a| &a.value) {
            Some(Expr::Lit(Lit::DurationMs(ms), _)) => *ms as u32,
            _ => 0,
        };
        e.batch = Some(BatchSpec {
            max_items: num(ba, "max_items").map_or(32, |n| n as u32),
            max_cost: num(ba, "max_cost"),
            cost: find_arg(ba, "cost").and_then(|x| eval_str(&x.value)),
            max_wait_ms: wait,
        });
    }
    e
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
pub(crate) fn expr_to_json(expr: &Expr) -> serde_json::Value {
    let (def, env) = unwrap_env(expr);
    if let Some(v) = env {
        return serde_json::Value::String(v);
    }
    match def {
        Some(Expr::Lit(Lit::Str(s), _)) => serde_json::Value::String(s.clone()),
        Some(Expr::Lit(Lit::Int(n), _)) => serde_json::json!(n),
        Some(Expr::Lit(Lit::Float(f), _)) => serde_json::json!(f),
        Some(Expr::Lit(Lit::Bool(b), _)) => serde_json::json!(b),
        Some(Expr::Lit(Lit::DurationMs(ms), _) | Expr::Lit(Lit::SizeBytes(ms), _)) => serde_json::json!(ms),
        Some(Expr::List(xs, _) | Expr::Tuple(xs, _)) => {
            serde_json::Value::Array(xs.iter().map(expr_to_json).collect())
        }
        Some(Expr::Record(xs, _)) => {
            serde_json::Value::Object(xs.iter().map(|(k, v)| (k.clone(), expr_to_json(v))).collect())
        }
        _ => serde_json::Value::Null,
    }
}
fn unwrap_env(expr: &Expr) -> (Option<&Expr>, Option<String>) {
    if let Expr::Call { callee, args, .. } = expr
        && callee_name(callee) == Some("env")
    {
        let val = args.first().and_then(|a| eval_str(&a.value)).and_then(|k| std::env::var(k).ok());
        return (find_arg(args, "default").map(|d| &d.value), val);
    }
    (Some(expr), None)
}
pub(crate) fn eval_str(expr: &Expr) -> Option<String> {
    let (def, env) = unwrap_env(expr);
    env.or_else(|| match def? {
        Expr::Lit(Lit::Str(s), _) => Some(s.clone()),
        _ => None,
    })
}
pub(crate) fn eval_num(expr: &Expr) -> Option<f64> {
    let (def, env) = unwrap_env(expr);
    env.and_then(|v| v.parse().ok()).or_else(|| match def? {
        Expr::Lit(Lit::Int(n), _) => Some(*n as f64),
        Expr::Lit(Lit::Float(f), _) => Some(*f),
        _ => None,
    })
}
pub(crate) fn eval_size(expr: &Expr) -> Option<String> {
    let (def, env) = unwrap_env(expr);
    env.or_else(|| match def? {
        Expr::Lit(Lit::SizeBytes(b), _) => {
            Some(if *b >= 1 << 30 { format!("{}GB", b >> 30) } else { format!("{b}B") })
        }
        Expr::Lit(Lit::Str(s), _) => Some(s.clone()),
        _ => None,
    })
}
pub(crate) fn eval_str_list(expr: &Expr) -> Vec<String> {
    match unwrap_env(expr).0 {
        Some(Expr::List(xs, _)) => xs.iter().filter_map(eval_str).collect(),
        _ => Vec::new(),
    }
}
pub(crate) fn fmt_type(ty: &TypeExpr) -> String {
    match ty {
        TypeExpr::Named(n) => n.clone(),
        TypeExpr::List(t) => format!("list[{}]", fmt_type(t)),
        TypeExpr::Optional(t) => format!("{}?", fmt_type(t)),
    }
}
pub(crate) fn short_hash(seed: &str) -> String {
    format!("_{}", &blake3::hash(seed.as_bytes()).to_hex()[..12])
}
pub(crate) fn find_stream_by(args: &[Arg]) -> Option<String> {
    find_arg(args, "by").and_then(|b| eval_str(&b.value)).or_else(|| {
        args.iter().find_map(|a| match &a.value {
            Expr::Stream { args: sa, .. } => find_arg(sa, "by").and_then(|b| eval_str(&b.value)),
            _ => None,
        })
    })
}
pub(crate) fn sql_params_json(params: &[Arg]) -> String {
    let map: BTreeMap<String, serde_json::Value> = params
        .iter()
        .enumerate()
        .map(|(i, a)| (a.name.clone().unwrap_or_else(|| format!("p{i}")), expr_to_json(&a.value)))
        .collect();
    serde_json::to_string(&map).unwrap_or_else(|_| "null".into())
}

pub(crate) fn parse_storage_opts(args: &[Arg]) -> TableOptions {
    let index = match find_arg(args, "index").map(|a| &a.value) {
        Some(Expr::List(xs, _)) => xs.iter().filter_map(eval_str).collect(),
        _ => Vec::new(),
    };
    TableOptions {
        store: find_arg(args, "store").and_then(|a| eval_str(&a.value)),
        doc: find_arg(args, "doc").and_then(|a| eval_str(&a.value)),
        index,
        ..Default::default()
    }
}

pub(crate) fn parse_run_options(name: &str, args: &[Arg], tags: &mut Vec<String>) -> RunOptions {
    let mut opts = RunOptions { name: Some(name.into()), ..Default::default() };
    opts.follow = matches!(find_arg(args, "follow").map(|a| &a.value), Some(Expr::Lit(Lit::Bool(true), _)));
    if let Some(Expr::Lit(Lit::Int(n), _)) = find_arg(args, "limit").map(|a| &a.value) {
        opts.limit = u64::try_from(*n).ok();
    }
    if let Some(tag) = find_arg(args, "tag").and_then(|a| eval_str(&a.value)) {
        tags.push(tag.clone());
        opts.tag = Some(tag);
    }
    if let Some(Expr::List(xs, _)) = find_arg(args, "keep").map(|a| &a.value) {
        opts.keep = xs.iter().filter_map(expr_path).collect();
    }
    match find_arg(args, "refresh").map(|a| &a.value) {
        Some(Expr::List(xs, _)) => opts.refresh = xs.iter().filter_map(expr_path).collect(),
        Some(Expr::Record(pairs, _)) => opts.slices.extend(pairs.iter().map(|(op, v)| Slice {
            op: op.clone(),
            sql: format!("SELECT _id FROM {}", expr_path(v).unwrap_or_default()),
            params: "null".into(),
            rows: SliceRows::Also,
        })),
        _ => {}
    }
    opts
}

pub(crate) fn render_sql(parts: &[SqlPart], resolve: impl Fn(&str) -> String) -> String {
    parts
        .iter()
        .map(|p| match p {
            SqlPart::Text(t) => t.clone(),
            SqlPart::Interp(Expr::VersionAt { base, tag, .. }) => {
                format!("\"{}@{tag}\"", expr_path(base).unwrap_or_default())
            }
            SqlPart::Interp(Expr::Ident(n, _)) => resolve(n),
            SqlPart::Interp(other) => expr_path(other).unwrap_or_default(),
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
            "dict" | "Dict" | "Any" | "any" | "dict[str,Any]" | "Dict[str,Any]" | "Mapping[str,Any]"
        ) {
            return true;
        }
        for wrap in ["Iterator[", "Iterable[", "Generator[", "list[", "List[", "Sequence[", "Optional["] {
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
