//! `fg.edges` (system-tables.md): a job's graph edges with their counters. The edges are the
//! job's diagram edges (`fg_logic::diagram`), fixed at submit. Nodes report, per part, each input
//! table's rows and where the time went (`Part.edges`); they add up here by `(input table, the
//! part's table)`, and every edge between those tables shows the sum (several edges can show one
//! lease: do not add them up). Each round carries the rows of the jobs it commits parts of and a
//! job's end carries all of its rows, zeros for a job that ran nothing, so they are as durable as
//! the job's outputs. The grant order of the job's leases follows its edges too (`readers_first`).

use crate::facts::Plan;
use crate::intake::{Pending, StreamId};
use crate::jobs::{Count, Target};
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
