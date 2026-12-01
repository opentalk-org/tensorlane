//! `fg.edges` (system-tables.md): a job's graph edges with their counters. The edges are the
//! job's diagram edges (`fg_logic::diagram`), fixed at submit. Nodes report, per part, each input
//! table's rows and where the time went (`Part.edges`); they add up here by `(input table, the
//! part's table)`, and every edge between those tables shows the sum (several edges can show one
//! lease: do not add them up). Each round carries the rows of the jobs it commits parts of and a
//! job's end carries all of its rows, zeros for a job that ran nothing, so they are as durable as
//! the job's outputs. The grant order of the job's leases follows its edges too (`readers_first`).

use crate::facts::Plan;
use crate::intake::{Pending, StreamId};
use crate::jobs::{Count, Target, TargetKey};
use fg_model::fleet::Edge;
use fg_model::ids::{JobId, TableId};
use fg_model::part::{EdgeTime, Part};
use fg_model::wire::Lease;
use fg_store::reconcile::{CatalogEdit, PROJECT};
use std::collections::{BTreeMap, BTreeSet, HashMap};

/// One edge of the job's diagram.
struct Line {
    upstream: String,
    downstream: String,
    /// The op of the downstream box; none for a view or a writer.
    op: Option<String>,
    /// How the downstream box reads (`1→1`, `1→N`, …), as `fg.edges.label`.
    label: String,
    /// The tables whose input edge it shows: `(upstream, downstream)`.
    tables: Option<(TableId, TableId)>,
    /// The column the downstream box computes, whose count tells what is still queued.
    column: Option<String>,
}

/// A job's edges and the counters its committed parts reported.
#[derive(Default)]
pub(crate) struct Edges {
    lines: Vec<Line>,
    sums: BTreeMap<(TableId, TableId), EdgeTime>,
}

impl Edges {
    /// The edges of `plan`'s selection, which reads the tables it planned on and writes `targets`.
    pub(crate) fn of(plan: &Plan, targets: &[Target]) -> Edges {
        let written =
            targets.iter().flat_map(|t| std::iter::once(t).chain(&t.also)).map(|t| (t.table.clone(), t.t));
        let ids: BTreeMap<String, TableId> =
            plan.heads.iter().map(|(n, h)| (n.clone(), h.0)).chain(written).collect();
        let tables: BTreeSet<String> = ids.keys().cloned().collect();
        let none = Default::default();
        let d = fg_logic::diagram::diagram(&plan.graph, &plan.selection, &plan.views, &tables, &none);
        let table = |id: &str| ids.get(id.split(['.', '<']).next().unwrap_or(id)).copied();
        let lines = d.edges.into_iter().map(|e| {
            let to = d.boxes.iter().find(|b| b.id == e.to);
            let op = to.filter(|b| ["column", "rows", "value", "actor"].contains(&b.kind.as_str()));
            let column = to.filter(|b| b.kind == "column").and_then(|b| b.id.split_once('.')).map(|c| c.1);
            Line {
                tables: table(&e.from).zip(table(&e.to)),
                op: op.map(|b| b.label.clone()),
                column: column.map(str::to_owned),
                label: serde_json::json!([e.label]).to_string(),
                upstream: e.from,
                downstream: e.to,
            }
        });
        Edges { lines: lines.collect(), sums: BTreeMap::new() }
    }

    /// Adds what a committed part reported.
    pub(crate) fn add(&mut self, part: &Part) {
        for e in &part.edges {
            self.sums.entry((e.upstream, part.table)).or_insert(EdgeTime::new(e.upstream)).add(e);
        }
    }

    /// The catalog edits that record the `fg.edges` rows of job `job` with `counts`, as if `more`
    /// parts committed too.
    pub(crate) fn edits<'a>(
        &self,
        job: JobId,
        counts: &BTreeMap<String, Count>,
        more: impl Iterator<Item = &'a Part>,
    ) -> Vec<(TableId, CatalogEdit)> {
        let mut all = Edges { lines: vec![], sums: self.sums.clone() };
        more.for_each(|p| all.add(p));
        let sums = all.sums;
        let seconds = |us: u64| us as f64 / 1e6;
        self.lines
            .iter()
            .map(|l| {
                let sum = l.tables.and_then(|t| sums.get(&t)).copied().unwrap_or(EdgeTime::new(TableId(0)));
                let count = l.column.as_ref().and_then(|c| counts.get(c)).copied().unwrap_or_default();
                let left = sum.rows_in.saturating_sub(count.done + count.cached + count.failed);
                // A column's hits read their stored values, not its inputs: it read the rows it computed.
                let (queued, read) = match l.column.is_some() {
                    true => (left, count.done + count.failed),
                    false => (0, sum.read),
                };
                let edge = Edge {
                    job,
                    upstream: l.upstream.clone(),
                    downstream: l.downstream.clone(),
                    op: l.op.clone(),
                    label: l.label.clone(),
                    rows_in: sum.rows_in as i64,
                    queued: queued as i64,
                    read: read as i64,
                    starved_s: seconds(sum.starved_us),
                    saturated_s: seconds(sum.saturated_us),
                    blocked_s: seconds(sum.blocked_us),
                };
                (PROJECT, CatalogEdit::Edge(edge))
            })
            .collect()
    }
}

impl crate::Shared {
    /// The catalog edits a round carries: the records of the jobs it ends (`ending`), and the
    /// `fg.edges` rows of each job it commits parts of, with those parts.
    pub(crate) fn round_edits(
        &self,
        kept: &[(StreamId, Vec<Pending>)],
        jobs: &HashMap<StreamId, JobId>,
        ending: &[fg_model::record::Job],
    ) -> Vec<(TableId, CatalogEdit)> {
        let runs = self.runs.lock().unwrap();
        let mut out: Vec<_> = ending.iter().map(|j| (PROJECT, CatalogEdit::Job(j.clone()))).collect();
        for job in jobs.values().collect::<BTreeSet<_>>() {
            let Some(run) = runs.get(job) else { continue };
            let mine = kept.iter().filter(|(id, _)| jobs[id] == *job).flat_map(|(_, ps)| ps);
            let mut counts = run.counts.clone();
            mine.clone().flat_map(|p| &p.part.cells).for_each(|c| _ = crate::fence::tally(&mut counts, c));
            out.extend(run.edges.edits(*job, &counts, mine.map(|p| &p.part)));
        }
        out
    }
}

/// The job's lease groups, every live reader of a table before its writers: a writer's lease then
/// names all its followers, so no row it pushes goes to nobody, and a reader granted first waits
/// for its writers' `Push`. A loop component is one lease, so the order exists.
pub(crate) fn readers_first<T>(mut groups: Vec<Vec<(Lease, T)>>) -> Vec<Vec<(Lease, T)>> {
    let reads = |g: &[(Lease, T)]| -> BTreeSet<TableId> {
        g.iter().flat_map(|l| &l.0.inputs).map(|i| i.table).collect()
    };
    let writes = |g: &[(Lease, T)]| -> BTreeSet<TableId> {
        g.iter().flat_map(|l| crate::facts::writes(&l.0)).collect()
    };
    let mut out = Vec::with_capacity(groups.len());
    while !groups.is_empty() {
        // Next: a group whose tables no other group left reads.
        let unread = |i: usize| {
            let w = writes(&groups[i]);
            groups.iter().enumerate().all(|(j, g)| j == i || reads(g).is_disjoint(&w))
        };
        let next = (0..groups.len()).find(|&i| unread(i)).unwrap_or(0);
        out.push(groups.remove(next));
    }
    out
}

/// The targets granted once the job's others drained (`Target::key`): one computing a column with
/// the op, constants and inputs (traced back through single-source copies) of a column an earlier
/// target computes, so its cells are hits; one taking a value another target computes (it reads
/// the value committed); and every target reading one of those live, but on its own table.
pub(crate) fn later(
    plan: &Plan,
    targets: &[Target],
    live: &BTreeMap<String, TableId>,
) -> BTreeSet<TargetKey> {
    use fg_logic::ir::{Name, Node, Param};
    let nodes = &plan.graph.nodes;
    let source = |at: &str, column: &str| {
        let mut table = at.to_owned();
        for _ in 0..nodes.len() {
            let computed = nodes.contains_key(&Name::Column { table: table.clone(), column: column.into() });
            let mut copied = nodes.keys().filter_map(|n| match n {
                Name::Writer { table: w, source } if *w == table => Some(source),
                _ => None,
            });
            match (computed, copied.next(), copied.next()) {
                (false, Some(from), None) => table.clone_from(from),
                _ => break,
            }
        }
        format!("{table}.{column}")
    };
    let stage = |n: &Name| match (n, nodes.get(n)?) {
        (Name::Column { table, .. }, node @ Node::Column { op, constants, .. }) => {
            let leaf = |p: &&Param| match p {
                Param::Column { column, fields } => {
                    format!("{}{fields:?}", source(table.as_str(), column.as_str()))
                }
                p => format!("{p:?}"),
            };
            Some((op.op_key, *constants, node.leaves().iter().map(leaf).collect::<Vec<_>>()))
        }
        _ => None,
    };
    let (mut seen, mut later, waits) = (vec![], BTreeSet::new(), waiting(plan, targets));
    for (i, t) in targets.iter().enumerate() {
        let s: Vec<_> = t.names.iter().filter_map(stage).collect();
        match s.iter().any(|x| seen.contains(x)) || waits[i] {
            true => _ = later.insert(i),
            false => seen.extend(s),
        }
    }
    loop {
        let waiting: BTreeSet<TableId> =
            later.iter().filter_map(|&i| live.get(&targets[i].table)).copied().collect();
        let reads = |&i: &usize| {
            let t = &targets[i];
            let inputs = crate::facts::live_inputs(plan, &t.names, live, t.t);
            inputs.iter().any(|input| input.table != t.t && waiting.contains(&input.table))
        };
        let Some(i) = (0..targets.len()).filter(|i| !later.contains(i)).find(reads) else {
            return later.into_iter().map(|i| targets[i].key()).collect();
        };
        later.insert(i);
    }
}

/// Unsettles each settled 1→N target over a table another target of the job runs: what it expanded
/// is covered, but its input grows in the job.
pub(crate) fn unsettle(plan: &Plan, targets: &[Target], settled: &mut [bool]) {
    use fg_logic::ir::Node;
    let over = |n: &_| match plan.graph.nodes.get(n) {
        Some(Node::Rows { over: Some(o), .. }) => Some(o),
        _ => None,
    };
    let running = |s: &[bool], o: &String| targets.iter().zip(s).any(|(t, s)| !s && &t.table == o);
    let reads = |s: &[bool], t: &Target| t.names.iter().filter_map(over).any(|o| running(s, o));
    while let Some(i) = (0..targets.len()).find(|&i| settled[i] && reads(settled, &targets[i])) {
        settled[i] = false;
    }
}

/// Whether each target takes a value another target computes: it is granted once that value
/// committed (`later`), and its recipes are recorded then, from the value read.
pub(crate) fn waiting(plan: &Plan, targets: &[Target]) -> Vec<bool> {
    use fg_logic::ir::{Name, Node, Param};
    let computed = |v: &String, i: usize| {
        targets.iter().enumerate().any(|(j, t)| j != i && t.names.contains(&Name::Value(v.clone())))
    };
    let takes = |i: usize, n: &Name| {
        let leaves = plan.graph.nodes.get(n).map(Node::leaves).unwrap_or_default();
        leaves.into_iter().any(|p| matches!(p, Param::Value { value, .. } if computed(value, i)))
    };
    (0..targets.len()).map(|i| targets[i].names.iter().any(|n| takes(i, n))).collect()
}

/// The targets of one table's `names`: its columns that take a value the job computes, with its
/// columns reading those, wait in a target of their own (`later`), so the value commits first.
pub(crate) fn split(plan: &Plan, names: Vec<fg_logic::ir::Name>) -> Vec<Vec<fg_logic::ir::Name>> {
    use fg_logic::ir::{Name, Node, Param};
    let runs = |v: &String| plan.selection.run.contains(&Name::Value(v.clone()));
    let mut waits: Vec<Name> = vec![];
    loop {
        let reads = |p: &Param| match p {
            Param::Value { value, .. } => runs(value),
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
    let rest: Vec<Name> = names.into_iter().filter(|n| !waits.contains(n)).collect();
    [rest, waits].into_iter().filter(|n| !n.is_empty()).collect()
}

/// `p.diagram`'s JSON: the boxes of `d` with each column's `state` against the store (`current`,
/// `data-behind`: rows lack its cells, `code-behind`: its stored cells came from other code, or
/// `new`), and two `preview` rows of each catalog table and of its column boxes (one query a table).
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
        let rows = serde_json::from_slice(&w.into_inner()).unwrap_or_default();
        previews.insert(t.to_owned(), rows);
    }
    let mut stored = BTreeMap::new(); // each table's recipes, files at its head and coverage, read once
    let boxes = json["boxes"].as_array_mut().into_iter().flatten().filter_map(|b| b.as_object_mut());
    for (b, drawn) in boxes.zip(&d.boxes) {
        let (table, column) = drawn.id.split_once('.').map_or((&drawn.id[..], None), |(t, c)| (t, Some(c)));
        let keep = |r: &serde_json::Map<_, _>| match column {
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
        let name = Name::Column { table: table.to_owned(), column: column.unwrap_or_default().to_owned() };
        let of = column.and(crate::facts::columns_of(&plan.graph, &[name]));
        let Some([(c, key)]) = of.as_deref() else { continue };
        let Some(&(t, Some(head))) = plan.heads.get(table) else {
            b.insert("state".into(), "new".into());
            continue;
        };
        if let std::collections::btree_map::Entry::Vacant(e) = stored.entry(t) {
            let (recipes, files) = (s.catalog.recipes(t).await?, s.catalog.files(t, head).await?);
            e.insert((recipes, files, s.catalog.coverage(t).await?));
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
