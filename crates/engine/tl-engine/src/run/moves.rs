//! Calls that a change of their inputs leaves alone. Rows of the new version of a table that the old one had as
//! well give the same results again, wherever they are now.
use std::sync::Arc;

use tl_core::{Hash, Map, Result};
use tl_graph::{OpKind, OpNode, PersistMode, PortId, is_actor_slot};
use tl_tables::RowRun;
use tl_types::{NodeResult, Read, RowFilter, RowOrigin, RowSource, TargetKey};

use super::Run;
use super::merge::{Step, aligned};
use super::units::driver;
use crate::plan::key;
use crate::sql::identity;

/// Consecutive rows that two versions of a table share, with their first position in each.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Span {
    pub before: u64,
    pub after: u64,
    pub len: u64,
}

/// Rows that the current version of a table shares with an earlier one, which is named by its content.
pub(crate) type Moves = Map<(TargetKey, Hash), Arc<Vec<Span>>>;

/// Add a span, which may continue the last one.
pub(super) fn extend(spans: &mut Vec<Span>, span: Span) {
    match spans.last_mut() {
        Some(last) if last.before + last.len == span.before && last.after + last.len == span.after => {
            last.len += span.len;
        }
        _ => spans.push(span),
    }
}

/// A range of numbers, by its start and its length, and what the first of them stands for.
type Piece = (u64, u64, u64);

/// Ranges that both lists have, in order: what they stand for in each list, their start, and their length.
fn overlaps(a: &[Piece], b: &[Piece]) -> Vec<(u64, u64, u64, u64)> {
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

/// The shared rows of two versions, by their row IDs. A version with its rows in another order shares none.
fn shared(before: &[RowRun], after: &[RowRun]) -> Vec<Span> {
    let pieces = |runs: &[RowRun]| {
        let starts = std::iter::once(0).chain(runs.iter().map(|run| run.end));
        let pieces: Vec<Piece> =
            starts.zip(runs).map(|(start, run)| (run.row_id, run.end - start, start)).collect();
        pieces.is_sorted_by(|a, b| a.0 + a.1 <= b.0).then_some(pieces)
    };
    let mut spans = Vec::new();
    if let Some((before, after)) = pieces(before).zip(pieces(after)) {
        for (before, after, _, len) in overlaps(&before, &after) {
            extend(&mut spans, Span { before, after, len });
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
pub(super) fn split(spans: &[Span], calls: u64) -> (Vec<Step>, Vec<u64>) {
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
    pub(super) async fn find_moves(&mut self) -> Result<()> {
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
            moves.insert(key, Arc::new(shared(&before.runs, &after.runs)));
        }
        self.moves = moves;
        Ok(())
    }

    /// The earlier result of an operation, its number of calls, and those of them that stay. `None` unless its
    /// inputs changed in some rows only.
    pub(super) fn patch(&self, index: usize) -> Option<(&NodeResult, u64, Vec<Span>)> {
        let (plan, op) = (&self.prepared.plan, self.operation(index));
        let fits = matches!(op.kind, OpKind::Compute { .. })
            && op.selection_slot() == Some("row")
            && op.persist != PersistMode::Ephemeral
            && self.repeatable(index)
            && matches!(plan.stages()[index].row_filter, RowFilter::All)
            && self.saved(&op.id).is_none();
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
    pub(super) fn reads(&self, op: &OpNode) -> Map<TargetKey, Read> {
        if driver(op).is_none() || op.selection_slot().is_none() {
            return Map::new();
        }
        let read = |target: TargetKey| {
            let index = self.prepared.given.sources.get(&target.node);
            let index = index.and_then(|_| self.prepared.given.rows.get(&target.node)?.index.clone());
            Some((target.clone(), Read { table: self.handle(&target)?.clone(), index }))
        };
        super::units::sources(op).into_iter().filter_map(read).collect()
    }

    /// Whose rows a table has. `None` if another store numbers them.
    pub(super) fn row_source(&self, target: &TargetKey) -> Option<RowSource> {
        let given = &self.prepared.given;
        if given.sources.contains_key(&target.node) || given.pinned.contains_key(&target.node) {
            return given.rows.get(&target.node).cloned();
        }
        let own = RowSource { node: target.node.clone(), rows: self.handle(target)?.rows, index: None };
        Some(identity(&own, self.results.get(&target.node)).clone())
    }

    /// How the rows of a result follow from those of its inputs.
    pub(super) fn origin(&self, op: &OpNode) -> RowOrigin {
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
    pub(super) fn note_moves(&mut self, index: usize, mut kept: Map<PortId, Vec<Span>>) {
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
    use super::*;

    fn span(before: u64, after: u64, len: u64) -> Span {
        Span { before, after, len }
    }

    #[test]
    fn edits_move_rows_and_keep_their_ids() {
        let run = |end, row_id| RowRun { end, row_id };
        // Rows 2 and 3 of ten are gone, and two new ones are at the end.
        let spans = shared(&[run(10, 0)], &[run(2, 0), run(8, 4), run(10, 10)]);
        assert_eq!(spans, [span(0, 0, 2), span(4, 2, 6)]);
        let (steps, open) = split(&spans, 10);
        let step = |source, calls| Step { source, calls };
        assert_eq!(steps, [step(0, 0..2), step(0, 4..10), step(1, 8..10)]);
        assert_eq!(open, [8, 9]);
        assert_eq!(shared(&[run(1, 5), run(2, 1)], &[run(2, 0)]), []);
        assert_eq!(split(&[], 2), (vec![step(1, 0..2)], vec![0, 1]));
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
