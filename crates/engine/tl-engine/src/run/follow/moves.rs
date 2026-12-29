//! Calls that a change of their inputs leaves alone. Rows of the new version of a table that the old one had as
//! well give the same results again, wherever they are now.
use std::sync::Arc;

use serde::{Deserialize, Serialize};
use tl_core::{Hash, Map, Result};
use tl_graph::{OpKind, OpNode, PersistMode, PortId, is_actor_slot};
use tl_tables::RowIndex;
use tl_types::{NodeResult, Read, RowFilter, RowOrigin, RowSource, TargetKey};

use super::groups;
use crate::plan::key;
use crate::run::Run;
use crate::run::merge::{Step, aligned};
use crate::run::units::driver;
use crate::sql::identity;

/// Consecutive rows that two versions of a table share, with their first position in each.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Span {
    pub before: u64,
    pub after: u64,
    pub len: u64,
}

/// Rows that the current version of a table shares with an earlier one, which is named by its content.
pub(crate) type Moves = Map<(TargetKey, Hash), Arc<Vec<Span>>>;

/// Add a span, which may continue the last one.
pub(crate) fn extend(spans: &mut Vec<Span>, span: Span) {
    match spans.last_mut() {
        Some(last) if last.before + last.len == span.before && last.after + last.len == span.after => {
            last.len += span.len;
        }
        _ => spans.push(span),
    }
}

/// A range of numbers, by its start and its length, and what the first of them stands for.
pub(crate) type Piece = (u64, u64, u64);

/// Ranges that both lists have, in order: what they stand for in each list, their start, and their length.
pub(crate) fn overlaps(a: &[Piece], b: &[Piece]) -> Vec<(u64, u64, u64, u64)> {
    let (mut found, mut i, mut j) = (Vec::new(), 0, 0);
    while let Some((&(a_at, a_len, a_for), &(b_at, b_len, b_for))) = a.get(i).zip(b.get(j)) {
        let (start, end) = (a_at.max(b_at), (a_at + a_len).min(b_at + b_len));
        if start < end {
            found.push((a_for + start - a_at, b_for + start - b_at, start, end - start));
        }
        if a_at + a_len <= b_at + b_len { i += 1 } else { j += 1 }
    }
    found
}

/// Rows by their IDs, cut where other overlays begin. `None` if they are in another order.
fn by_id(index: &RowIndex) -> Option<Vec<Piece>> {
    let mut cuts = index.drawn.iter().flat_map(|(rows, _)| [rows.start, rows.end]).peekable();
    let (mut pieces, mut start) = (Vec::<Piece>::new(), 0);
    for run in &index.runs {
        let mut id = run.row_id;
        while start < run.end {
            while cuts.next_if(|cut| *cut <= start).is_some() {}
            let end = cuts.peek().map_or(run.end, |cut| run.end.min(*cut));
            pieces.push((id, end - start, start));
            (id, start) = (id + end - start, end);
        }
    }
    pieces.is_sorted_by(|a, b| a.0 + a.1 <= b.0).then_some(pieces)
}

/// The rows that two versions share: those with the same ID under the same overlays. A version with its rows in
/// another order shares none.
fn shared(before: &RowIndex, after: &RowIndex) -> Vec<Span> {
    let mut spans = Vec::new();
    if let Some((old, new)) = by_id(before).zip(by_id(after)) {
        for (from, to, _, len) in overlaps(&old, &new) {
            if before.drawing(from) == after.drawing(to) {
                extend(&mut spans, Span { before: from, after: to, len });
            }
        }
    }
    spans
}

/// Rows that two inputs of the same calls both share with their earlier versions, side by side.
fn both(a: &[Span], b: &[Span]) -> Vec<Span> {
    let pieces = |spans: &[Span]| spans.iter().map(|s| (s.after, s.len, s.before)).collect::<Vec<Piece>>();
    let mut spans = Vec::new();
    for (before, other, after, len) in overlaps(&pieces(a), &pieces(b)) {
        if before == other {
            extend(&mut spans, Span { before, after, len });
        }
    }
    spans
}

/// The calls of the new version: those that move there come from the first source, and all others, which are
/// returned too, from the second one.
pub(crate) fn split(spans: &[Span], calls: u64) -> (Vec<Step>, Vec<u64>) {
    let (mut steps, mut open, mut end) = (Vec::new(), Vec::new(), 0);
    let mut fill = |steps: &mut Vec<Step>, to: u64, end: u64| {
        if end < to {
            steps.push(Step { source: 1, calls: end..to });
            open.extend(end..to);
        }
    };
    for span in spans {
        fill(&mut steps, span.after, end);
        steps.push(Step { source: 0, calls: span.before..span.before + span.len });
        end = span.after + span.len;
    }
    fill(&mut steps, calls, end);
    (steps, open)
}

impl Run {
    /// Compare the sources with the versions that earlier results read.
    pub(crate) async fn find_moves(&mut self) -> Result<()> {
        let tables = self.engine.tables_of(&self.prepared.head.commit);
        let active = self.prepared.plan.stages().iter().filter_map(|stage| self.results.get(&stage.node_id));
        let mut moves = Moves::new();
        for (target, read) in active.flat_map(|node| &node.reads) {
            let key = (target.clone(), read.table.content.clone());
            let current = self.prepared.given.rows.get(&target.node).and_then(|source| source.index.as_ref());
            let Some((before, after)) = read.index.as_ref().zip(current) else { continue };
            if moves.contains_key(&key) || self.handle(target).is_none_or(|now| now.content == key.1) {
                continue;
            }
            let (before, after) = futures_util::try_join!(tables.row_index(before), tables.row_index(after))?;
            moves.insert(key, Arc::new(shared(&before, &after)));
        }
        self.moves = moves;
        Ok(())
    }

    /// The earlier result of an operation, its number of calls, and those of them that stay. `None` unless its
    /// inputs changed in some rows only.
    pub(crate) fn patch(&self, index: usize) -> Option<(&NodeResult, u64, Vec<Span>)> {
        let (plan, op) = (&self.prepared.plan, self.operation(index));
        let fits = matches!(op.kind, OpKind::Compute { .. })
            && op.selection_slot() == Some("row")
            && op.persist != PersistMode::Ephemeral
            && self.repeatable(index)
            && matches!(plan.stages()[index].row_filter, RowFilter::All)
            && self.saved(&op.id).is_ok_and(|saved| saved.is_none())
            // Positions in different tables cannot be compared.
            && !self.pairs(op);
        // A refreshed result goes back to the one below it, which belongs to the inputs of that time.
        let earlier =
            self.results.get(&op.id).filter(|node| fits && node.is_stored() && node.original.is_none());
        let earlier = earlier.filter(|node| {
            node.op_hash == op.op_hash && node.canonical == plan.resolved().nodes[&op.id].canonical_op_hash
        })?;
        let (mut stay, mut moved) = (None::<Vec<Span>>, false);
        for (slot, input) in op.inputs.iter().filter(|(slot, _)| !is_actor_slot(slot)) {
            let target = TargetKey::from(input.target());
            let (before, now) = (&earlier.reads.get(&target)?.table, self.handle(&target)?);
            let same = before.content == now.content;
            if op.side_slot(slot) {
                // Every call read all of it.
                if !same {
                    return None;
                }
                continue;
            }
            let spans = if same {
                vec![Span { before: 0, after: 0, len: now.rows }]
            } else {
                moved = true;
                self.moves.get(&(target, before.content.clone()))?.to_vec()
            };
            stay = Some(match stay {
                None => spans,
                Some(known) if known == spans => known,
                Some(known) => both(&known, &spans),
            });
        }
        let calls = earlier.reads.get(&driver(op)?)?.table.rows;
        stay.filter(|stay| moved && !stay.is_empty()).map(|stay| (&earlier.result, calls, stay))
    }

    /// What the calls of an operation read, for the next run that has to decide which of them to repeat.
    pub(crate) fn reads(&self, op: &OpNode) -> Map<TargetKey, Read> {
        let (by_row, by_group) = (driver(op).is_some() && op.selection_slot().is_some(), op.keeps_scopes());
        if !by_row && !by_group {
            return Map::new();
        }
        let given = &self.prepared.given;
        let read = |target: TargetKey| {
            let index = given.sources.get(&target.node).filter(|_| by_row);
            let index = index.and_then(|_| given.rows.get(&target.node)?.index.clone());
            // Another store may give up its table, and nobody keeps a temporary one.
            let own = by_group && !given.pinned.contains_key(&target.node);
            // What is too large to be compared would only keep the collector from it.
            let read = self.table(&target);
            let read =
                read.filter(|read| own && read.persist.durable() && read.root.rows <= groups::MAX_ROWS);
            let (root, schema) = read.map(|read| (read.root, read.schema)).unzip();
            let (table, schema) = (self.handle(&target)?.clone(), schema.unwrap_or_default());
            Some((target.clone(), Read { table, index, root, schema }))
        };
        crate::run::units::sources(op).into_iter().filter_map(read).collect()
    }

    /// Whose rows a table has. `None` if another store numbers them.
    pub(crate) fn row_source(&self, target: &TargetKey) -> Option<RowSource> {
        let given = &self.prepared.given;
        if given.sources.contains_key(&target.node) || given.pinned.contains_key(&target.node) {
            return given.rows.get(&target.node).cloned();
        }
        let own = RowSource { node: target.node.clone(), rows: self.handle(target)?.rows, index: None };
        Some(identity(&own, self.results.get(&target.node)).clone())
    }

    /// How the rows of a result follow from those of its inputs.
    pub(crate) fn origin(&self, op: &OpNode) -> RowOrigin {
        let origin = match (&op.kind, driver(op)) {
            (OpKind::Union, _) => {
                let parts = (0..).map_while(|i| op.inputs.get(&format!("$in{i}")));
                let parts = parts.map(|input| self.row_source(&TargetKey::from(input.target())));
                parts.collect::<Option<_>>().map(RowOrigin::Joined)
            }
            (_, Some(target)) => {
                self.row_source(&target).map(if aligned(op) { RowOrigin::Same } else { RowOrigin::Each })
            }
            _ => None,
        };
        origin.unwrap_or_default()
    }

    /// Remember which rows a new result shares with the one that it replaces.
    pub(crate) fn note_moves(&mut self, index: usize, mut kept: Map<PortId, Vec<Span>>) {
        let op = self.operation(index);
        let Some(before) = self.results.get(&op.id) else { return };
        // A projection computes each row from one of its input, wherever that is.
        if matches!(op.kind, OpKind::Sql(_))
            && let Some(slot) = op.projection_slot()
            && self.repeatable(index)
            && before.op_hash == op.op_hash
        {
            let target = TargetKey::from(op.inputs[slot].target());
            let read = before.reads.get(&target).map(|read| read.table.content.clone());
            let spans = read.and_then(|content| self.moves.get(&(target, content)));
            kept.extend(spans.map(|spans| (PortId::new(), spans.to_vec())));
        }
        let tables = &before.result.proof.ports;
        let known = kept.into_iter().filter_map(|(port, spans)| {
            Some(((key(&op.id, &port), tables.get(&port)?.content.clone()), Arc::new(spans)))
        });
        let known: Vec<_> = known.collect();
        self.moves.extend(known);
    }
}

#[cfg(test)]
mod tests {
    use tl_tables::RowRun;

    use super::*;

    fn span(before: u64, after: u64, len: u64) -> Span {
        Span { before, after, len }
    }

    #[test]
    fn edits_move_rows_and_keep_their_ids() {
        let index = |runs: &[(u64, u64)]| RowIndex {
            runs: runs.iter().map(|&(end, row_id)| RowRun { end, row_id }).collect(),
            ..RowIndex::default()
        };
        // Rows 2 and 3 of ten are gone, and two new ones are at the end.
        let spans = shared(&index(&[(10, 0)]), &index(&[(2, 0), (8, 4), (10, 10)]));
        assert_eq!(spans, [span(0, 0, 2), span(4, 2, 6)]);
        let (steps, open) = split(&spans, 10);
        let step = |source, calls| Step { source, calls };
        assert_eq!(steps, [step(0, 0..2), step(0, 4..10), step(1, 8..10)]);
        assert_eq!(open, [8, 9]);
        assert_eq!(shared(&index(&[(1, 5), (2, 1)]), &index(&[(2, 0)])), []);
        assert_eq!(split(&[], 2), (vec![step(1, 0..2)], vec![0, 1]));
    }

    #[test]
    fn rows_under_other_overlays_are_not_shared() {
        let index = |runs: &[(u64, u64)], drawn: &[(std::ops::Range<u64>, u8)]| RowIndex {
            runs: runs.iter().map(|&(end, row_id)| RowRun { end, row_id }).collect(),
            drawn: drawn.iter().map(|(rows, name)| (rows.clone(), [*name; 32])).collect(),
            ..RowIndex::default()
        };
        let before = index(&[(10, 0)], &[(1..3, 1), (6..7, 2)]);
        assert_eq!(shared(&before, &before), [span(0, 0, 10)]);
        // Row 0 is gone. Row 2 has a newer value, and the one of row 6 went back to the base.
        let after = index(&[(9, 1)], &[(0..1, 1), (1..2, 3)]);
        assert_eq!(shared(&before, &after), [span(1, 0, 1), span(3, 2, 3), span(7, 6, 3)]);
    }

    #[test]
    fn calls_stay_if_all_of_their_inputs_do() {
        let (a, b) = ([span(0, 0, 2), span(4, 2, 6)], [span(0, 0, 1), span(5, 3, 2)]);
        assert_eq!(both(&a, &b), [span(0, 0, 1), span(5, 3, 2)]);
        // The same place in one input, and another one in the other.
        assert_eq!(both(&[span(0, 0, 4)], &[span(1, 0, 3)]), []);
        assert_eq!(both(&a, &[span(0, 0, 3)]), [span(0, 0, 2)]);
    }
}
