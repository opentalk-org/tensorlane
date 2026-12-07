//! Code <-> Store drift status (`StatusReport`), top-down `build_key`, and root-cause explanation (`ExplainReport`).

pub use crate::plan::sql_view_key;
use crate::ast::{Expr, Item};
use crate::lower::{Lowered, PlanEntry, PlanReport, PlanStatus};
use crate::resolve::Resolved;
use fg_logic::ir::{Name, Node, Param};
use fg_model::ids::{Domain, Key};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::path::Path;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DriftBucket { InSync, Stale, NotRun, Orphan }

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoreTableInfo {
    pub name: String, pub kind: String, pub rows: Option<i64>, pub bytes: Option<i64>, pub job: Option<String>,
    #[serde(default)] pub version: Option<u64>,
    #[serde(default)] pub input_versions: BTreeMap<String, u64>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TableStatusEntry {
    pub name: String, pub kind: String, pub bucket: DriftBucket, pub rows: Option<i64>,
    pub bytes: Option<i64>, pub job: Option<String>, pub source_file: Option<String>,
    pub line: Option<usize>, pub reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")] pub build_key: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StatusReport {
    pub project: String, pub store: String, pub store_kind: String, pub manifest: String,
    pub in_sync: Vec<TableStatusEntry>, pub stale: Vec<TableStatusEntry>,
    pub not_run: Vec<TableStatusEntry>, pub orphans: Vec<TableStatusEntry>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExplainCause { pub node: String, pub op_name: Option<String>, pub status: String, pub reason: String }

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExplainReport {
    pub project: String, pub store: String, pub target: String, pub bucket: DriftBucket,
    pub rows: Option<i64>, pub job: Option<String>, pub source_file: Option<String>, pub line: Option<usize>,
    pub root_causes: Vec<ExplainCause>, pub cached_upstream: usize, pub total_upstream: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")] pub build_key: Option<String>,
}

struct Ctx<'a> {
    resolved: &'a Resolved, lowered: &'a Lowered,
    plan_map: HashMap<&'a str, &'a PlanEntry>, store_map: HashMap<&'a str, &'a StoreTableInfo>,
}

impl<'a> Ctx<'a> {
    fn new(resolved: &'a Resolved, lowered: &'a Lowered, plan: &'a PlanReport, store_tables: &'a [StoreTableInfo]) -> Self {
        Self {
            resolved, lowered,
            plan_map: plan.entries.iter().map(|e| (e.node.as_str(), e)).collect(),
            store_map: store_tables.iter().map(|t| (t.name.as_str(), t)).collect(),
        }
    }
}

/// Classify a store URI into `"LOCAL" | "R2" | "S3" | "REMOTE"`.
pub fn classify_store_kind(store_uri: &str) -> String {
    let l = store_uri.to_ascii_lowercase();
    if l.starts_with("r2://") || l.contains("r2.cloudflarestorage.com") { "R2".into() }
    else if l.starts_with("s3://") { "S3".into() }
    else if ["http://", "https://", "gs://", "az://"].iter().any(|p| l.starts_with(p)) { "REMOTE".into() }
    else { "LOCAL".into() }
}

/// Build a Code <-> Store drift status report from resolved AST, lowered graph, plan diff, and store tables.
pub fn build_status_report(
    resolved: &Resolved, lowered: &Lowered, plan: &PlanReport, store_tables: &[StoreTableInfo],
    manifest_path: &str, store_uri: &str, project: &str,
) -> StatusReport {
    let (ctx, spans, symbols) = (Ctx::new(resolved, lowered, plan, store_tables), collect_source_spans(resolved), collect_code_symbols(lowered));
    let mut rep = StatusReport {
        project: project.into(), store: store_uri.into(), store_kind: classify_store_kind(store_uri),
        manifest: manifest_path.into(), in_sync: vec![], stale: vec![], not_run: vec![], orphans: vec![],
    };
    let mut memo = BTreeMap::new();
    for (name, kind) in &symbols {
        let st = ctx.store_map.get(name.as_str()).copied();
        let rev = crate::names::rev_local(lowered, name);
        let (source_file, line) = spans.get(name.as_str()).or_else(|| spans.get(rev.as_str())).cloned().unwrap_or((None, None));
        let nodes = target_graph_nodes(lowered, name);
        let a = analyze_target(&ctx, &nodes, st);
        let (bucket, reason) = classify_symbol(name, kind, st, &nodes, &a);
        let e = TableStatusEntry {
            name: name.clone(), kind: kind.clone(), bucket, rows: st.and_then(|s| s.rows),
            bytes: st.and_then(|s| s.bytes), job: st.and_then(|s| s.job.clone()), source_file, line, reason,
            build_key: Some(target_build_key(&ctx, name, &nodes, &mut memo).to_string()),
        };
        match bucket {
            DriftBucket::InSync => rep.in_sync.push(e), DriftBucket::Stale => rep.stale.push(e),
            DriftBucket::NotRun => rep.not_run.push(e), DriftBucket::Orphan => rep.orphans.push(e),
        }
    }
    for st in store_tables.iter().filter(|st| !is_ignored(&st.name) && !symbols.contains_key(&st.name)) {
        rep.orphans.push(TableStatusEntry {
            name: st.name.clone(), kind: st.kind.clone(), bucket: DriftBucket::Orphan, rows: st.rows,
            bytes: st.bytes, job: st.job.clone(), source_file: None, line: None,
            reason: Some("present in store but not declared in code".into()), build_key: None,
        });
    }
    rep
}

/// Build an upstream root-cause explanation for `target` (table, view, value, or `table.col`).
pub fn build_explain_report(
    resolved: &Resolved, lowered: &Lowered, plan: &PlanReport, store_tables: &[StoreTableInfo],
    target: &str, store_uri: &str, project: &str,
) -> ExplainReport {
    let (ctx, spans, symbols) = (Ctx::new(resolved, lowered, plan, store_tables), collect_source_spans(resolved), collect_code_symbols(lowered));
    let target = lowered.table_names.get(target).map(String::as_str).unwrap_or(target);
    let base = if symbols.contains_key(target) || ctx.store_map.contains_key(target) { target }
        else if let Some((p, _)) = target.rsplit_once('.') && (symbols.contains_key(p) || ctx.store_map.contains_key(p)) { p }
        else { target };
    let rev = crate::names::rev_local(lowered, base);
    let st = ctx.store_map.get(base).copied();
    let (source_file, line) = spans.get(target).or_else(|| spans.get(base)).or_else(|| spans.get(rev.as_str())).cloned().unwrap_or((None, None));
    let nodes = target_graph_nodes(lowered, target);
    let a = analyze_target(&ctx, &nodes, st);
    let kind = symbols.get(base).map(String::as_str).unwrap_or_else(|| st.map_or("table", |s| s.kind.as_str()));
    let is_orphan = !symbols.contains_key(base) && nodes.is_empty() && st.is_some();
    let bucket = if is_orphan { DriftBucket::Orphan } else { classify_symbol(target, kind, st, &nodes, &a).0 };
    let mut memo = BTreeMap::new();
    let build_key = (!is_orphan).then(|| target_build_key(&ctx, base, &nodes, &mut memo).to_string());
    ExplainReport {
        project: project.into(), store: store_uri.into(), target: target.into(), bucket,
        rows: st.and_then(|s| s.rows), job: st.and_then(|s| s.job.clone()), source_file, line,
        root_causes: a.root_causes, cached_upstream: a.cached_upstream, total_upstream: a.total_upstream, build_key,
    }
}

struct TargetAnalysis {
    own_stale: bool, own_new: bool, any_stale: bool, any_new: bool,
    root_causes: Vec<ExplainCause>, cached_upstream: usize, total_upstream: usize,
}

fn classify_symbol(
    name: &str, kind: &str, st: Option<&StoreTableInfo>, nodes: &[Name], a: &TargetAnalysis,
) -> (DriftBucket, Option<String>) {
    let cause = a.root_causes.first().map(|c| {
        if c.node == name { c.reason.clone() } else { format!("upstream '{}': {}", c.node, c.reason) }
    });
    let never = || cause.clone().or_else(|| Some("never executed in store".into()));
    if nodes.is_empty() {
        return if st.is_some() { (DriftBucket::InSync, None) } else { (DriftBucket::NotRun, Some("input table not yet seeded in store".into())) };
    }
    if st.is_none() {
        if matches!(kind, "value" | "actor") {
            return if a.any_stale || a.own_stale { (DriftBucket::Stale, cause) }
            else if a.own_new || a.any_new { (DriftBucket::NotRun, never()) } else { (DriftBucket::InSync, None) };
        }
        return (DriftBucket::NotRun, never());
    }
    if a.any_stale || a.own_stale { (DriftBucket::Stale, cause) }
    else if a.own_new {
        if kind != "view" && st.and_then(|s| s.rows).is_none() { (DriftBucket::NotRun, never()) } else { (DriftBucket::Stale, cause) }
    } else if a.any_new { (DriftBucket::NotRun, cause) } else { (DriftBucket::InSync, None) }
}

fn analyze_target(ctx: &Ctx<'_>, target_nodes: &[Name], target_st: Option<&StoreTableInfo>) -> TargetAnalysis {
    let own_set: BTreeSet<Name> = target_nodes.iter().cloned().collect();
    let mut visited = own_set.clone();
    let (mut queue, mut edges, mut upstream_roots) = (VecDeque::from(target_nodes.to_vec()), BTreeMap::new(), BTreeSet::new());
    while let Some(cur) = queue.pop_front() {
        upstream_roots.extend(direct_root_deps(&cur, ctx.lowered, ctx.resolved));
        let ups = upstream_nodes(&cur, ctx.lowered, ctx.resolved);
        for up in &ups { if visited.insert(up.clone()) { queue.push_back(up.clone()); } }
        edges.insert(cur, ups);
    }
    let (mut non_cached, mut cached_upstream, mut total_upstream) = (BTreeSet::new(), 0, 0);
    let (mut own_stale, mut own_new, mut any_stale, mut any_new) = (false, false, false, false);
    for n in &visited {
        if matches!(n, Name::View(v) if v.starts_with('_')) { continue; }
        let Some(entry) = ctx.plan_map.get(node_label(n).as_str()) else { continue };
        let is_own = own_set.contains(n);
        if !is_own { total_upstream += 1; cached_upstream += usize::from(entry.status == PlanStatus::Cached); }
        match entry.status {
            PlanStatus::Cached => {}
            PlanStatus::StaleOp | PlanStatus::StaleRecipe => { (any_stale, own_stale) = (true, own_stale | is_own); non_cached.insert(n.clone()); }
            PlanStatus::New => { (any_new, own_new) = (true, own_new | is_own); non_cached.insert(n.clone()); }
        }
    }
    let mut roots: Vec<Name> = non_cached.iter()
        .filter(|n| edges.get(*n).is_none_or(|ups| !ups.iter().any(|u| u != *n && non_cached.contains(u))))
        .cloned().collect();
    if roots.is_empty() && !non_cached.is_empty() {
        roots = non_cached.iter()
            .filter(|n| ctx.plan_map.get(node_label(n).as_str()).is_some_and(|e| e.status != PlanStatus::New))
            .cloned().collect();
        if roots.is_empty() { roots.extend(non_cached.iter().take(1).cloned()); }
    }
    let mut root_causes: Vec<ExplainCause> = roots.into_iter().filter_map(|n| {
        let lbl = node_label(&n);
        let e = ctx.plan_map.get(lbl.as_str())?;
        Some(ExplainCause { node: lbl, op_name: e.op_name.clone(), status: plan_status_str(e.status).into(), reason: cause_reason(e, ctx.resolved) })
    }).collect();
    if let Some(tst) = target_st && !tst.input_versions.is_empty() {
        for root in &upstream_roots {
            let Some(rst) = ctx.store_map.get(root.as_str()) else { continue };
            let (cur, seen) = (rst.version.unwrap_or(0), tst.input_versions.get(root).copied().unwrap_or(0));
            if cur != seen {
                any_stale = true;
                root_causes.push(ExplainCause { node: root.clone(), op_name: None, status: "stale_input".into(), reason: format!("root table '{root}' changed (v{seen} -> v{cur})") });
            }
        }
    }
    TargetAnalysis { own_stale, own_new, any_stale, any_new, root_causes, cached_upstream, total_upstream }
}

fn target_build_key(ctx: &Ctx<'_>, base: &str, nodes: &[Name], memo: &mut BTreeMap<Name, Key>) -> Key {
    if nodes.is_empty() { return root_build_key(base, &ctx.store_map); }
    let mut sorted = nodes.to_vec();
    sorted.sort();
    let mut stack = BTreeSet::new();
    let mut keys: Vec<Key> = sorted.iter().map(|n| node_build_key(ctx, n, memo, &mut stack)).collect();
    if is_root_table(ctx.lowered, base) { keys.push(root_build_key(base, &ctx.store_map)); }
    if keys.len() == 1 { return keys[0]; }
    let mut parts: Vec<&[u8]> = vec![b"target", base.as_bytes()];
    parts.extend(keys.iter().map(|k| k.0.as_slice()));
    Key::derive(Domain::Link, &parts)
}

fn root_build_key(root: &str, store_map: &HashMap<&str, &StoreTableInfo>) -> Key {
    let ver = store_map.get(root).and_then(|s| s.version).unwrap_or(0).to_le_bytes();
    let rows = store_map.get(root).and_then(|s| s.rows).unwrap_or(0).to_le_bytes();
    Key::derive(Domain::Link, &[b"root", root.as_bytes(), &ver, &rows])
}

fn node_build_key(ctx: &Ctx<'_>, node: &Name, memo: &mut BTreeMap<Name, Key>, stack: &mut BTreeSet<Name>) -> Key {
    if let Some(&k) = memo.get(node) { return k; }
    let lbl = node_label(node);
    if !stack.insert(node.clone()) { return Key::derive(Domain::Link, &[b"cycle", lbl.as_bytes()]); }
    let mut ups = upstream_nodes(node, ctx.lowered, ctx.resolved);
    ups.sort();
    ups.dedup();
    let up_keys: Vec<Key> = ups.iter().map(|u| node_build_key(ctx, u, memo, stack)).collect();
    let root_keys: Vec<Key> = direct_root_deps(node, ctx.lowered, ctx.resolved)
        .into_iter().map(|r| root_build_key(&r, &ctx.store_map)).collect();
    let (op_k, rec_k) = match ctx.lowered.graph.nodes.get(node) {
        Some(Node::View { sql, params }) => (Key::default(), sql_view_key(sql, params)),
        Some(Node::Column { op, .. } | Node::Value { op, .. } | Node::Rows { op, .. } | Node::Actor { op, .. }) => {
            (op.op_key, ctx.plan_map.get(lbl.as_str()).and_then(|e| e.recipe_key).unwrap_or_default())
        }
        _ => (Key::default(), Key::default()),
    };
    let mut parts: Vec<&[u8]> = vec![b"node", lbl.as_bytes(), &op_k.0, &rec_k.0];
    parts.extend(up_keys.iter().map(|k| k.0.as_slice()));
    parts.extend(root_keys.iter().map(|k| k.0.as_slice()));
    let key = Key::derive(Domain::Link, &parts);
    stack.remove(node);
    memo.insert(node.clone(), key);
    key
}

fn is_root_table(lowered: &Lowered, name: &str) -> bool {
    !is_ignored(name) && !lowered.graph.nodes.keys().any(|n| matches!(n, Name::Rows(t) | Name::View(t) | Name::Writer { table: t, .. } if t == name))
}

fn direct_root_deps(node: &Name, lowered: &Lowered, resolved: &Resolved) -> BTreeSet<String> {
    let mut out = BTreeSet::new();
    let mut add = |t: &str| { if is_root_table(lowered, t) { out.insert(t.to_owned()); } };
    if let Name::Writer { source, .. } = node { add(source); }
    if let Name::Column { table, .. } = node && lowered.tables.iter().any(|t| t.name == *table) { add(table); }
    match lowered.graph.nodes.get(node) {
        Some(Node::Rows { over, params, .. }) => { if let Some(o) = over { add(o); } collect_param_tables(params.values(), &mut add); }
        Some(Node::Column { params, .. } | Node::Value { params, .. } | Node::Actor { params, .. }) => collect_param_tables(params.values(), &mut add),
        _ => {}
    }
    if let Some(rdeps) = local_deps_of(node, lowered, resolved) {
        for dep in rdeps { add(lowered.table_names.get(dep.split('.').next().unwrap_or(dep)).map(String::as_str).unwrap_or(dep.split('.').next().unwrap_or(dep))); }
    }
    out
}

fn collect_param_tables<'a>(params: impl IntoIterator<Item = &'a Param>, add: &mut impl FnMut(&str)) {
    for p in params {
        match p {
            Param::Stream { table, .. } | Param::Result { table, .. } => add(table),
            Param::List(ps) => collect_param_tables(ps.iter(), add),
            Param::Map(ps) => collect_param_tables(ps.values(), add),
            _ => {}
        }
    }
}
fn local_deps_of<'a>(node: &Name, lowered: &Lowered, resolved: &'a Resolved) -> Option<&'a BTreeSet<String>> {
    let sym = match node {
        Name::View(v) | Name::Rows(v) | Name::Value(v) | Name::Actor(v) => crate::names::rev_local(lowered, v),
        Name::Column { table, column } => format!("{}.{column}", crate::names::rev_local(lowered, table)),
        Name::Writer { .. } => return None,
    };
    resolved.deps.get(&sym)
}

fn upstream_nodes(node: &Name, lowered: &Lowered, resolved: &Resolved) -> Vec<Name> {
    let mut out = lowered.graph.deps(node);
    if let Name::Column { table, .. } = node {
        for c in lowered.graph.nodes.keys() {
            if c != node && c.table() == Some(table.as_str()) && !matches!(c, Name::Column { .. }) && !out.contains(c) { out.push(c.clone()); }
        }
    }
    if let Name::View(v) = node && v.starts_with('_') && let Some(Node::View { sql, .. }) = lowered.graph.nodes.get(node)
        && let Some(src) = sql.split("FROM \"").nth(1).and_then(|s| s.split('"').next())
    {
        for c in target_graph_nodes(lowered, src) { if &c != node && !out.contains(&c) { out.push(c); } }
    }
    if let Some(rdeps) = local_deps_of(node, lowered, resolved) {
        for dep in rdeps {
            let mapped = lowered.table_names.get(dep).cloned().unwrap_or_else(|| {
                dep.rsplit_once('.').and_then(|(t, c)| lowered.table_names.get(t).map(|g| format!("{g}.{c}"))).unwrap_or_else(|| dep.clone())
            });
            for c in target_graph_nodes(lowered, &mapped) { if &c != node && !out.contains(&c) { out.push(c); } }
        }
    }
    out
}

fn target_graph_nodes(lowered: &Lowered, target: &str) -> Vec<Name> {
    let target = lowered.table_names.get(target).map(String::as_str).unwrap_or(target);
    if let Some((tbl, col)) = target.rsplit_once('.') {
        let tbl = lowered.table_names.get(tbl).map(String::as_str).unwrap_or(tbl);
        let n = Name::Column { table: tbl.to_owned(), column: col.to_owned() };
        if lowered.graph.nodes.contains_key(&n) { return vec![n]; }
    }
    lowered.graph.nodes.keys().filter(|n| match n {
        Name::Column { table, column } => table == target && !is_ignored(column),
        Name::Rows(t) | Name::View(t) | Name::Actor(t) | Name::Value(t) | Name::Writer { table: t, .. } => t == target,
    }).cloned().collect()
}
fn collect_code_symbols(lowered: &Lowered) -> BTreeMap<String, String> {
    let mut out = BTreeMap::new();
    for t in &lowered.tables { if !is_ignored(&t.name) { out.insert(t.name.clone(), "table".into()); } }
    for name in lowered.graph.nodes.keys() {
        let (sym, kind) = match name {
            Name::Rows(t) | Name::Writer { table: t, .. } | Name::Column { table: t, .. } => (t.as_str(), "table"),
            Name::View(t) => (t.as_str(), "view"), Name::Value(v) => (v.as_str(), "value"), Name::Actor(a) => (a.as_str(), "actor"),
        };
        if !is_ignored(sym) { out.entry(sym.to_owned()).or_insert_with(|| kind.to_owned()); }
    }
    out
}
fn collect_source_spans(resolved: &Resolved) -> HashMap<String, (Option<String>, Option<usize>)> {
    let (mut spans, cwd, mut scanned) = (HashMap::new(), std::env::current_dir().ok(), false);
    let rel = |p: &Path| cwd.as_ref().and_then(|c| p.strip_prefix(c).ok()).or_else(|| resolved.entry.parent().and_then(|b| p.strip_prefix(b).ok())).unwrap_or(p).display().to_string();
    for path in resolved.files.iter().filter(|p| p.extension().and_then(|s| s.to_str()) != Some("tvar")) {
        if let Ok(src) = std::fs::read_to_string(path) && let Ok(parsed) = crate::parser::parse(&src) {
            scanned = true;
            record_item_spans(&parsed.items, Some(&rel(path)), &mut spans);
        }
    }
    if !scanned {
        let fb = (!resolved.entry.as_os_str().is_empty()).then(|| rel(&resolved.entry));
        record_item_spans(&resolved.items, fb.as_deref(), &mut spans);
    }
    spans
}

fn record_item_spans(items: &[Item], file: Option<&str>, out: &mut HashMap<String, (Option<String>, Option<usize>)>) {
    let loc = |line: usize| (file.map(str::to_owned), (line > 0).then_some(line));
    for item in items {
        match item {
            Item::ActorDecl { name, span, .. } | Item::OpDecl { name, span, .. } => { out.entry(name.clone()).or_insert_with(|| loc(span.line)); }
            Item::Let { pat, value, span, .. } => {
                for n in pat.bound_names() { out.entry(n.to_owned()).or_insert_with(|| loc(span.line)); }
                if let Expr::TableBlock(tb, _) = value && let Some(tbl) = pat.bound_names().first() {
                    for col in &tb.columns { for c in col.pat.bound_names() { out.entry(format!("{tbl}.{c}")).or_insert_with(|| loc(col.span.line)); } }
                } else if let Expr::Loop { body, .. } = value { record_item_spans(body, file, out); }
            }
            _ => {}
        }
    }
}
fn node_label(name: &Name) -> String {
    match name {
        Name::Column { table, column } => format!("{table}.{column}"),
        Name::Rows(t) | Name::View(t) | Name::Actor(t) | Name::Value(t) => t.clone(),
        Name::Writer { table, source } => format!("{table}<-{source}"),
    }
}
fn plan_status_str(s: PlanStatus) -> &'static str {
    match s { PlanStatus::Cached => "cached", PlanStatus::StaleOp => "stale_op", PlanStatus::StaleRecipe => "stale_recipe", PlanStatus::New => "new" }
}
fn cause_reason(e: &PlanEntry, resolved: &Resolved) -> String {
    match (e.status, e.op_name.as_deref()) {
        (PlanStatus::StaleOp, Some(op)) => {
            let reached = op_reached_symbols(resolved, op);
            if reached.is_empty() {
                format!("op '{op}' op_key changed")
            } else {
                format!("op '{op}' op_key changed (reached: {})", reached.join(", "))
            }
        }
        (PlanStatus::StaleOp, None) => "op_key changed".into(),
        (PlanStatus::StaleRecipe, Some(op)) => format!("op '{op}' arguments/constants changed (recipe_key)"),
        (PlanStatus::StaleRecipe, None) => "SQL view definition changed".into(),
        (PlanStatus::New, Some(op)) => format!("op '{op}' never executed in store"),
        (PlanStatus::New, None) => "never executed in store".into(),
        (PlanStatus::Cached, _) => "cached".into(),
    }
}
fn op_reached_symbols(resolved: &Resolved, op_name: &str) -> Vec<String> {
    let base = resolved.entry.parent().filter(|p| !p.as_os_str().is_empty()).unwrap_or(Path::new("."));
    let mut target = op_name.to_string();
    for item in &resolved.items {
        if let Item::OpDecl { name, value, .. } | Item::ActorDecl { name, value, .. } = item
            && name == op_name
            && let Some(cname) = crate::plan::callee_name(value)
        {
            target = cname.to_string();
        }
    }
    for item in &resolved.items {
        if let Item::PyImport { source, items, .. } = item
            && let Some(sym) = items.iter().find(|s| s.local_name() == target)
            && let Ok(path) = crate::pyast::resolve_py_source(source, base)
            && let Some((_, reached)) = crate::pyast::op_key_for_path(&path, &sym.name)
        {
            return reached;
        }
    }
    Vec::new()
}
fn is_ignored(name: &str) -> bool { name.starts_with('_') || name.starts_with("fg.") }
