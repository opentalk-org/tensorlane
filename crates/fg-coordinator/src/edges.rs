//! `fg.edges` diagram edges and counters (`Part.edges`), plus lease grant ordering (`readers_first`).

use crate::facts::Plan;
use crate::jobs::{Count, Target, TargetKey};
use fg_model::fleet::Edge;
use fg_model::ids::{JobId, TableId};
use fg_model::part::{EdgeTime, Part};
use fg_model::wire::Lease;
use fg_store::catalog::Catalog;
use fg_store::reconcile::{CatalogEdit, PROJECT};
use std::collections::{BTreeMap, BTreeSet};

struct Line {
    upstream: String,
    downstream: String,
    op: Option<String>,
    label: String,
    tables: Option<(TableId, TableId)>,
    column: Option<String>,
}

#[derive(Default)]
pub(crate) struct Edges {
    lines: Vec<Line>,
    sums: BTreeMap<(TableId, TableId), EdgeTime>,
}

impl Edges {
    pub(crate) fn of(plan: &Plan, targets: &[Target]) -> Edges {
        let all = || targets.iter().flat_map(|t| std::iter::once(t).chain(&t.also));
        let written = all().map(|t| (t.table.clone(), t.t));
        let ids: BTreeMap<String, TableId> =
            plan.heads.iter().map(|(n, h)| (n.clone(), h.0)).chain(written).collect();
        let tables: BTreeSet<String> = ids.keys().cloned().collect();
        let d =
            fg_logic::diagram::diagram(&plan.graph, &plan.selection, &plan.views, &tables, &BTreeMap::new());
        let table = |id: &str| ids.get(id.split(['.', '<']).next().unwrap_or(id)).copied();
        let leased: BTreeMap<String, TableId> =
            all().flat_map(|t| t.names.iter().map(|n| (fg_logic::diagram::id(n), t.t))).collect();
        let ops = |b: &&fg_logic::diagram::Box| ["column", "rows", "value", "actor"].contains(&&*b.kind);
        let unnamed: Vec<_> = d.boxes.iter().filter(ops).filter(|b| b.id.starts_with('_')).collect();
        let title = |id: &str| unnamed.iter().fold(id.to_owned(), |id, b| id.replace(&b.id, &b.label));
        let lines = d.edges.iter().map(|e| {
            let to = d.boxes.iter().find(|b| b.id == e.to);
            let col = to.filter(|b| b.kind == "column").and_then(|b| b.id.split_once('.')).map(|c| c.1);
            Line {
                tables: table(&e.from).zip(leased.get(&e.to).copied().or_else(|| table(&e.to))),
                op: to.filter(ops).map(|b| b.label.clone()),
                column: col.map(str::to_owned),
                label: serde_json::json!([e.label]).to_string(),
                upstream: title(&e.from),
                downstream: title(&e.to),
            }
        });
        Edges { lines: lines.collect(), sums: BTreeMap::new() }
    }

    pub(crate) fn add(&mut self, part: &Part) {
        for e in &part.edges {
            self.sums.entry((e.upstream, part.table)).or_insert(EdgeTime::new(e.upstream)).add(e);
        }
    }

    pub(crate) fn edits<'a>(
        &self,
        job: JobId,
        counts: &BTreeMap<String, Count>,
        more: impl Iterator<Item = &'a Part>,
    ) -> Vec<(TableId, CatalogEdit)> {
        let mut all = Edges { lines: vec![], sums: self.sums.clone() };
        more.for_each(|p| all.add(p));
        let (sums, sec) = (all.sums, |us: u64| us as f64 / 1e6);
        let row = |l: &Line| {
            let sum = l.tables.and_then(|t| sums.get(&t)).copied().unwrap_or(EdgeTime::new(TableId(0)));
            let c = l.column.as_ref().and_then(|c| counts.get(c)).copied().unwrap_or_default();
            let left = sum.rows_in.saturating_sub(c.done + c.cached + c.failed);
            let (queued, read) = if l.column.is_some() { (left, c.done + c.failed) } else { (0, sum.read) };
            let edge = Edge {
                job,
                upstream: l.upstream.clone(),
                downstream: l.downstream.clone(),
                op: l.op.clone(),
                label: l.label.clone(),
                rows_in: sum.rows_in as i64,
                queued: queued as i64,
                read: read as i64,
                starved_s: sec(sum.starved_us),
                saturated_s: sec(sum.saturated_us),
                blocked_s: sec(sum.blocked_us),
            };
            (PROJECT, CatalogEdit::Edge(edge))
        };
        self.lines.iter().map(row).collect()
    }
}

/// Counts of `target`'s columns at submit: `total` head rows, `cached` covered ones (unless `rerun`).
pub(crate) async fn known(
    catalog: &Catalog,
    target: &Target,
    head: Option<u64>,
    rerun: bool,
) -> Vec<(String, Count)> {
    use fg_model::{ids::Key, record::Coverage, record::File};
    if target.recipes.is_empty() {
        return vec![];
    }
    let Some(v) = head else {
        return target.recipes.iter().map(|r| (r.0.clone(), Count::default())).collect();
    };
    let t = target.t;
    let (files, coverage, recipes) =
        futures::try_join!(catalog.files(t, v), catalog.coverage(t), catalog.recipes(t)).unwrap_or_default();
    let fragments = || files.iter().filter(|f| f.column_name.is_none());
    let total = (!files.is_empty()).then(|| fragments().map(|f| f.rows).sum());
    let holds = |f: &File, col: &str, key: Key| {
        let held = |c: &&Coverage| c.fragment == f.id && c.column_name == col;
        let reads = || fg_store::keep::reads(col, f.id, &recipes, &files);
        coverage.iter().find(held).is_some_and(|c| c.recipe == key && c.files_read == reads())
    };
    let count = |r: &(String, _, Key, _)| {
        let cached = fragments().filter(|&f| !rerun && holds(f, &r.0, r.2)).map(|f| f.rows).sum();
        (r.0.clone(), Count { total, cached, ..Count::default() })
    };
    target.recipes.iter().map(count).collect()
}

/// Lease groups ordered readers before writers so a writer's lease names all its followers.
pub(crate) fn readers_first<T>(mut groups: Vec<Vec<(Lease, T)>>) -> Vec<Vec<(Lease, T)>> {
    let reads =
        |g: &[(Lease, T)]| g.iter().flat_map(|l| &l.0.inputs).map(|i| i.table).collect::<BTreeSet<_>>();
    let writes =
        |g: &[(Lease, T)]| g.iter().flat_map(|l| crate::facts::writes(&l.0)).collect::<BTreeSet<_>>();
    let mut out = Vec::with_capacity(groups.len());
    while !groups.is_empty() {
        let unread = |i: usize| {
            let w = writes(&groups[i]);
            groups.iter().enumerate().all(|(j, g)| j == i || reads(g).is_disjoint(&w))
        };
        let next = (0..groups.len()).find(|&i| unread(i)).unwrap_or(0);
        out.push(groups.remove(next));
    }
    out
}

/// Targets granted after others drain: duplicate column stages, value consumers, and their live readers.
pub(crate) fn later(
    plan: &Plan,
    targets: &[Target],
    live: &BTreeMap<String, TableId>,
) -> BTreeSet<TargetKey> {
    use fg_logic::ir::{Name, Node, Param};
    let nodes = &plan.graph.nodes;
    let source = |at: &str, col: &str| {
        let mut t = at.to_owned();
        for _ in 0..nodes.len() {
            let computed = nodes.contains_key(&Name::Column { table: t.clone(), column: col.into() });
            let mut copied = nodes.keys().filter_map(|n| match n {
                Name::Writer { table: w, source } if *w == t => Some(source),
                _ => None,
            });
            match (computed, copied.next(), copied.next()) {
                (false, Some(from), None) => t.clone_from(from),
                _ => break,
            }
        }
        format!("{t}.{col}")
    };
    let stage = |n: &Name| match (n, nodes.get(n)?) {
        (Name::Column { table, .. }, node @ Node::Column { op, constants, .. }) => {
            let leaf = |p: &&Param| match p {
                Param::Column { column, fields } => format!("{}{fields:?}", source(table, column)),
                p => format!("{p:?}"),
            };
            Some((op.op_key, *constants, node.leaves().iter().map(leaf).collect::<Vec<_>>()))
        }
        _ => None,
    };
    let (mut seen, mut later, waits) = (vec![], BTreeSet::new(), waiting(plan, targets));
    let is_val = |t: &Target| t.names.iter().all(|n| matches!(n, Name::Value(_)));
    let val_after = |i: usize| {
        is_val(&targets[i])
            && targets.iter().enumerate().any(|(j, o)| {
                j != i
                    && o.table == targets[i].table
                    && o.names.iter().any(|n| matches!(n, Name::Rows(_) | Name::Writer { .. }))
            })
    };
    for (i, t) in targets.iter().enumerate() {
        let s: Vec<_> = t.names.iter().filter_map(stage).collect();
        if s.iter().any(|x| seen.contains(x)) || waits[i] || val_after(i) {
            later.insert(i);
        } else {
            seen.extend(s);
        }
    }
    loop {
        let waiting: BTreeSet<TableId> =
            later.iter().filter_map(|&i| live.get(&targets[i].table)).copied().collect();
        let reads = |&i: &usize| {
            let t = &targets[i];
            crate::facts::live_inputs(plan, &t.names, live, t.t)
                .iter()
                .any(|input| input.table != t.t && waiting.contains(&input.table))
        };
        let Some(i) = (0..targets.len()).filter(|i| !later.contains(i)).find(reads) else {
            return later.into_iter().map(|i| targets[i].key()).collect();
        };
        later.insert(i);
    }
}

/// Defers downstream sinks into `later` when a wave's leases exceed total fleet capacity.
pub(crate) fn fit_wave(
    plan: &Plan,
    runs: &[Target],
    later: &mut BTreeSet<TargetKey>,
    submit: &fg_model::rpc::Submit,
    capacities: &[crate::placement::Offer],
) {
    if submit.options.follow || capacities.is_empty() {
        return;
    }
    let offers: Vec<_> = capacities.iter().cloned().map(|o| (o, 0)).collect();
    let workers: Vec<_> =
        runs.iter().map(|r| crate::facts::env(&plan.graph, &r.names, submit).workers).collect();
    let mut ready: Vec<usize> = (0..runs.len()).filter(|i| !later.contains(&runs[*i].key())).collect();
    loop {
        let each: Vec<_> = ready.iter().map(|&i| (&workers[i][..], crate::placement::Procs::Count)).collect();
        if crate::placement::place_all(&offers, &each, crate::leases::VERSION).is_some() {
            return;
        }
        let live: BTreeMap<String, TableId> = ready
            .iter()
            .flat_map(|&i| std::iter::once(&runs[i]).chain(&runs[i].also))
            .map(|t| (t.table.clone(), t.t))
            .collect();
        let tables: Vec<BTreeSet<TableId>> = ready
            .iter()
            .map(|&i| std::iter::once(runs[i].t).chain(runs[i].also.iter().map(|a| a.t)).collect())
            .collect();
        let inputs: Vec<BTreeSet<TableId>> = ready
            .iter()
            .enumerate()
            .map(|(p, &i)| {
                crate::facts::live_inputs(plan, &runs[i].names, &live, runs[i].t)
                    .into_iter()
                    .map(|in_| in_.table)
                    .filter(|t| !tables[p].contains(t))
                    .collect()
            })
            .collect();
        let sink = (0..ready.len()).rev().find(|&p| {
            !inputs[p].is_empty() && (0..ready.len()).all(|q| q == p || inputs[q].is_disjoint(&tables[p]))
        });
        let Some(p) = sink else { return };
        later.insert(runs[ready.remove(p)].key());
    }
}

/// Unsettles settled targets that expand, stream, or view a table another target of the job grows.
pub(crate) fn unsettle(plan: &Plan, targets: &[Target], settled: &mut [bool]) {
    use fg_logic::ir::{Name, Node};
    let inputs = |n: &Name| match (n, plan.graph.nodes.get(n)) {
        (Name::View(v), _) => plan.views.get(v).into_iter().flatten().map(String::as_str).collect(),
        (_, Some(node @ Node::Rows { over, .. })) => {
            node.streams().into_iter().chain(over.as_deref()).collect()
        }
        (_, Some(node)) => node.streams(),
        (_, None) => vec![],
    };
    let running = |s: &[bool], o: &str| targets.iter().zip(s).any(|(t, s)| !s && t.table == o);
    let reads = |s: &[bool], t: &Target| t.names.iter().flat_map(inputs).any(|o| running(s, o));
    while let Some(i) = (0..targets.len()).find(|&i| settled[i] && reads(settled, &targets[i])) {
        settled[i] = false;
    }
}

/// Whether each target takes a value another target computes, so it waits for its commit (`later`).
pub(crate) fn waiting(plan: &Plan, targets: &[Target]) -> Vec<bool> {
    use fg_logic::ir::{Name, Node, Param};
    let computed = |v: &String, i: usize| {
        targets.iter().enumerate().any(|(j, t)| j != i && t.names.contains(&Name::Value(v.clone())))
    };
    let takes = |i: usize, n: &Name| {
        plan.graph
            .nodes
            .get(n)
            .map(Node::leaves)
            .unwrap_or_default()
            .into_iter()
            .any(|p| matches!(p, Param::Value { value, .. } if computed(value, i)))
    };
    (0..targets.len()).map(|i| targets[i].names.iter().any(|n| takes(i, n))).collect()
}

/// Splits a table's `names` so columns taking a job-computed value (and their readers) wait apart.
pub(crate) fn split(plan: &Plan, names: Vec<fg_logic::ir::Name>) -> Vec<Vec<fg_logic::ir::Name>> {
    use fg_logic::ir::{Name, Node, Param};
    let mut waits: Vec<Name> = vec![];
    loop {
        let reads = |p: &Param| match p {
            Param::Value { value, .. } => plan.selection.run.contains(&Name::Value(value.clone())),
            Param::Column { column, .. } => {
                waits.iter().any(|w| matches!(w, Name::Column { column: c, .. } if c == column))
            }
            _ => false,
        };
        let takes = |n: &&Name| {
            let leaves = plan.graph.nodes.get(n).map(Node::leaves).unwrap_or_default();
            matches!(n, Name::Column { .. }) && !waits.contains(n) && leaves.into_iter().any(reads)
        };
        let more: Vec<Name> = names.iter().filter(takes).cloned().collect();
        if more.is_empty() {
            break;
        }
        waits.extend(more);
    }
    let rows = names.iter().any(|n| matches!(n, Name::Rows(_) | Name::Writer { .. }));
    let committed =
        names.iter().find_map(Name::table).is_some_and(|t| plan.heads.get(t).is_some_and(|h| h.1.is_some()));
    let vals: Vec<Name> = if rows && committed {
        names.iter().filter(|n| matches!(n, Name::Value(_))).cloned().collect()
    } else {
        vec![]
    };
    let rest: Vec<Name> = names.into_iter().filter(|n| !waits.contains(n) && !vals.contains(n)).collect();
    [rest, vals, waits].into_iter().filter(|n| !n.is_empty()).collect()
}

/// `p.diagram`'s JSON: boxes with column `state` and two `preview` rows per catalog table/column.
pub(crate) async fn drawn(
    s: &crate::Shared,
    plan: &Plan,
    d: fg_logic::diagram::Diagram,
) -> fg_model::Result<serde_json::Value> {
    use fg_logic::ir::Name;
    let mut json = serde_json::to_value(&d).map_err(|e| fg_model::Error::Invalid(e.to_string()))?;
    let mut previews: BTreeMap<String, Vec<serde_json::Map<String, serde_json::Value>>> = BTreeMap::new();
    let tables: BTreeSet<&str> = d.boxes.iter().map(|b| b.id.split('.').next().unwrap_or(&b.id)).collect();
    for t in tables.into_iter().filter(|t| plan.heads.get(*t).is_some_and(|h| h.1.is_some())) {
        let q = format!("SELECT * FROM \"{}\" LIMIT 2", t.replace('"', "\"\""));
        let batches = fg_store::sql::query(&s.store, &s.catalog, &q).await?;
        let mut w = fg_deps_dylib::fg_deps::arrow_json::ArrayWriter::new(vec![]);
        w.write_batches(&batches.iter().collect::<Vec<_>>())?;
        w.finish()?;
        previews.insert(t.to_owned(), serde_json::from_slice(&w.into_inner()).unwrap_or_default());
    }
    let mut stored = BTreeMap::new();
    let boxes = json["boxes"].as_array_mut().into_iter().flatten().filter_map(|b| b.as_object_mut());
    for (b, drawn) in boxes.zip(&d.boxes) {
        let (table, col) = drawn.id.split_once('.').map_or((&drawn.id[..], None), |(t, c)| (t, Some(c)));
        let keep = |r: &serde_json::Map<_, _>| match col {
            Some(c) => r
                .iter()
                .filter(|(k, _)| *k == "_id" || *k == c)
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect(),
            None => r.clone(),
        };
        if let Some(rows) = previews.get(table) {
            b.insert("preview".into(), rows.iter().map(keep).collect::<Vec<_>>().into());
        }
        let name = Name::Column { table: table.to_owned(), column: col.unwrap_or_default().to_owned() };
        let of = col.and(crate::facts::columns_of(&plan.graph, &[name]));
        let Some([(c, key)]) = of.as_deref() else { continue };
        let Some(&(t, Some(head))) = plan.heads.get(table) else {
            b.insert("state".into(), "new".into());
            continue;
        };
        if let std::collections::btree_map::Entry::Vacant(e) = stored.entry(t) {
            let (r, f, cov) =
                futures::try_join!(s.catalog.recipes(t), s.catalog.files(t, head), s.catalog.coverage(t))?;
            e.insert((r, f, cov));
        }
        let (recipes, files, coverage) = &stored[&t];
        let state = match recipes.iter().find(|r| &r.column_name == c && r.removed.is_none()) {
            None => "new",
            Some(r) if r.recipe != *key => "code-behind",
            Some(_) if crate::facts::covered(files, coverage, &[(c.clone(), *key)], recipes) => "current",
            Some(_) => "data-behind",
        };
        b.insert("state".into(), state.into());
    }
    Ok(json)
}
