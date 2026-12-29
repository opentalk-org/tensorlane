//! Arguments from a table next to a filter of it. A call follows one row of the most selective argument, and takes
//! from every other table the row that this one came from.
use std::ops::Range;
use std::sync::Arc;

use tl_core::{Map, Result, Set, digest, invalid};
use tl_graph::{Delivery, OpKind, OpNode, PersistMode};
use tl_types::{
    MaskSpec, RowFilter, RowSource, StageWork, TargetKey, UnitKey, WorkKind, WorkUnit, WorkVolume,
};

use super::moves::{Span, extend, overlaps};
use super::origins::{Question, answer};
use crate::run::Run;
use crate::run::refresh::Before;
use crate::run::units::{Assignment, Job, UnitRun, sources};

/// A filter between the driving rows of an operation and the rows of another input.
pub(crate) struct Filter {
    operation: Arc<OpNode>,
    /// The rows that it let through, if it ran in this run.
    known: Option<Arc<Vec<Span>>>,
    /// What it takes to run it once more, if its inputs are still there and it always selects the same rows.
    again: Option<(Assignment, Vec<Question>)>,
    rows: u64,
}

/// The filters behind each input whose rows are not the driving rows themselves, the last filter first.
pub(crate) type Filters = Vec<(TargetKey, Vec<Filter>)>;

/// The tables that give one row to each call of an operation.
pub(crate) fn side_by_side(op: &OpNode) -> Set<TargetKey> {
    let by_row = |slot: &&String| {
        *slot == "row" || matches!(op.input_delivery(slot), Some(Delivery::Row | Delivery::Batch))
    };
    op.value_slots().filter(by_row).map(|slot| TargetKey::from(op.inputs[slot].target())).collect()
}

/// The table with the driving rows of a map, and the others that give a row to each of its calls.
fn beside(op: &OpNode) -> Option<(TargetKey, Set<TargetKey>)> {
    let driver = op.inputs.get("row").filter(|_| matches!(op.kind, OpKind::Compute { .. }))?;
    let (driver, mut others) = (TargetKey::from(driver.target()), side_by_side(op));
    others.remove(&driver);
    (!others.is_empty()).then_some((driver, others))
}

/// The table of which a query returns some rows, unchanged in number and order otherwise.
fn filtered(op: &OpNode) -> Option<TargetKey> {
    let OpKind::Sql(spec) = &op.kind else { return None };
    op.inputs.get("$in0").filter(|_| spec.filtered()).map(|input| TargetKey::from(input.target()))
}

/// The rows of a filter by those of its input: `before` counts the input, and `after` the result.
fn let_through(runs: &[UnitRun]) -> Vec<Span> {
    let receipts = runs.iter().filter_map(|run| run.outcome.as_ref().ok());
    let (mut spans, mut end) = (Vec::new(), 0);
    for parent in receipts.flat_map(|receipt| &receipt.parent_offsets).filter(|parent| parent.child_len > 0) {
        extend(&mut spans, Span { before: parent.parent_row, after: end, len: parent.child_len });
        end += parent.child_len;
    }
    spans
}

/// Follow the rows of one filter through the one before it.
fn through(last: &[Span], before: &[Span]) -> Vec<Span> {
    let last: Vec<_> = last.iter().map(|span| (span.before, span.len, span.after)).collect();
    let before: Vec<_> = before.iter().map(|span| (span.after, span.len, span.before)).collect();
    let mut spans = Vec::new();
    for (after, before, _, len) in overlaps(&last, &before) {
        extend(&mut spans, Span { before, after, len });
    }
    spans
}

/// The rows of the other table that belong to some of the driving rows.
pub(crate) fn within(spans: &[Span], rows: &Range<u64>) -> Vec<Range<u64>> {
    let first = spans.partition_point(|span| span.after + span.len <= rows.start);
    let near = spans[first..].iter().take_while(|span| span.after < rows.end);
    let cut = near.map(|span| {
        let (start, end) = (rows.start.max(span.after), rows.end.min(span.after + span.len));
        span.before + start - span.after..span.before + end - span.after
    });
    cut.collect()
}

impl Run {
    /// Whether calls of this operation pair rows of different tables, so that `filters` finds some.
    pub(crate) fn pairs(&self, op: &OpNode) -> bool {
        let Some((driver, others)) = beside(op) else { return false };
        let nodes = &self.prepared.plan.graph().nodes;
        let own = self.ground(&driver);
        let same = |other: &TargetKey| match (&own, self.ground(other)) {
            (Ok(own), Ok(other)) => {
                own.rows == other.rows
                    && (own.node == other.node || nodes.get(&own.node).and_then(filtered).is_none())
            }
            _ => false,
        };
        !others.iter().all(same)
    }

    pub(crate) fn filters(&self, op: &OpNode) -> Result<Filters> {
        let Some((driver, others)) = beside(op) else { return Ok(Vec::new()) };
        let mut filters = Vec::new();
        for target in others {
            let path = self.path(&driver, &target)?;
            if !path.is_empty() {
                filters.push((target, path));
            }
        }
        Ok(filters)
    }

    /// Whose rows a table has, also if another store numbers them.
    fn ground(&self, target: &TargetKey) -> Result<RowSource> {
        let own = || {
            let rows = self.handle(target)?.rows;
            Some(RowSource { node: target.node.clone(), rows, index: None })
        };
        self.row_source(target).or_else(own).ok_or_else(|| invalid("a stage started without its inputs"))
    }

    fn path(&self, from: &TargetKey, to: &TargetKey) -> Result<Vec<Filter>> {
        let (mut now, goal) = (self.ground(from)?, self.ground(to)?);
        let mut path = Vec::new();
        while (&now.node, now.rows) != (&goal.node, goal.rows) {
            let op = self.prepared.plan.graph().nodes.get(&now.node);
            let Some((op, parent)) = op.and_then(|op| Some((op, filtered(op)?))) else {
                // The compiler lets only rows of one table meet, whatever they are called by now.
                if now.rows == goal.rows {
                    break;
                }
                return Err(invalid(format!(
                    "{} has {} rows, and none of the {} rows next to them is known to belong to them",
                    self.prepared.label(&to.node),
                    goal.rows,
                    now.rows
                )));
            };
            let before = self.ground(&parent)?;
            path.push(Filter {
                operation: Arc::new(op.clone()),
                known: self.let_through.get(&op.id).cloned(),
                again: self.again(op, before.rows)?,
                rows: now.rows,
            });
            now = before;
        }
        Ok(path)
    }

    /// Keep which rows a filter let through, as long as the run may ask for them.
    pub(crate) fn note_filter(&mut self, op: &OpNode, runs: &[UnitRun]) {
        let paired = |op: &OpNode| side_by_side(op).len() > 1;
        if filtered(op).is_some() && !runs.is_empty() && self.prepared.plan.graph().nodes.values().any(paired)
        {
            self.let_through.insert(op.id.clone(), Arc::new(let_through(runs)));
        }
    }

    fn again(&self, op: &OpNode, rows: u64) -> Result<Option<(Assignment, Vec<Question>)>> {
        if matches!(&op.kind, OpKind::Sql(spec) if spec.volatile) {
            return Ok(None);
        }
        let inputs = sources(op).into_iter().map(|target| Some((target.clone(), self.table(&target)?)));
        let Some(inputs) = inputs.collect::<Option<Map<_, _>>>() else { return Ok(None) };
        let work = StageWork {
            node_id: op.id.clone(),
            canonical_op_hash: op.op_hash.clone(),
            work: WorkKind::Chunk { key: digest("filter-v1", [&op.id.0]), rows },
            volume: WorkVolume::Exact { chunks: 1, rows_upper_bound: rows },
            mask: MaskSpec::None,
            row_filter: RowFilter::All,
            value_policy: None,
            answers: Vec::new(),
            sql_partitions: false,
        };
        let assignment = Assignment {
            operation: Arc::new(op.clone()),
            work,
            scope: self.staging.clone(),
            inputs,
            picks: Map::new(),
            file_version: None,
            actor_state: None,
            emitted: None,
            earlier: None,
            splits: Vec::new(),
        };
        Ok(Some((assignment, self.questions(op)?)))
    }
}

impl Filter {
    async fn rows(self, job: &Job, before: &Arc<Before>) -> Result<Arc<Vec<Span>>> {
        let id = &self.operation.id;
        let spans = match (self.known, self.again) {
            (Some(known), _) => known,
            (None, Some((mut assignment, questions))) => {
                answer(&job.engine, before, questions, &mut assignment).await?;
                let stage = format!("{}-{}", job.stage, id.0);
                let unit = WorkUnit {
                    run_id: job.run_id.clone(),
                    unit_key: UnitKey(digest("filter-v1", [&job.run_id, &stage])),
                    stage,
                    node: id.clone(),
                    partition: 0,
                    attempt: 1,
                    // Only which rows pass matters.
                    persist: PersistMode::Ephemeral,
                    inputs: Vec::new(),
                    selected_parents: None,
                    prefer_peers: Vec::new(),
                };
                let run = job.run_other(&assignment, unit).await?;
                if let Err(error) = &run.outcome {
                    return Err(error.clone());
                }
                Arc::new(let_through(&[run]))
            }
            (None, None) => {
                return Err(invalid(format!(
                    "it is not known any more which rows {id} selected; refresh it"
                )));
            }
        };
        let rows = spans.last().map_or(0, |span| span.after + span.len);
        if rows != self.rows {
            return Err(invalid(format!("{id} selected {rows} rows, and its result has {}", self.rows)));
        }
        Ok(spans)
    }
}

/// Tell the units which rows of their inputs belong to the driving rows.
pub(crate) async fn pick(job: &mut Job, before: &Arc<Before>, filters: Filters) -> Result<()> {
    for (target, path) in filters {
        let mut spans = None::<Arc<Vec<Span>>>;
        for filter in path {
            let next = filter.rows(job, before).await?;
            spans = Some(match spans {
                Some(last) => Arc::new(through(&last, &next)),
                None => next,
            });
        }
        let spans = spans.map(Arc::unwrap_or_clone).unwrap_or_default();
        job.assignment.picks.insert(target, spans);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn span(before: u64, after: u64, len: u64) -> Span {
        Span { before, after, len }
    }

    #[test]
    fn rows_are_followed_through_several_filters() {
        // Of seven rows, 1 and 4 are gone. Of the five that stay, the second one and the last one go too.
        let first = [span(0, 0, 1), span(2, 1, 2), span(5, 3, 2)];
        let second = [span(0, 0, 1), span(2, 1, 2)];
        assert_eq!(through(&second, &first), [span(0, 0, 1), span(3, 1, 1), span(5, 2, 1)]);
    }

    #[test]
    fn a_unit_gets_the_rows_that_belong_to_its_own() {
        let spans = [span(0, 0, 1), span(2, 1, 2), span(5, 3, 2)];
        assert_eq!(within(&spans, &(0..5)), [0..1, 2..4, 5..7]);
        assert_eq!(within(&spans, &(2..4)), [3..4, 5..6]);
        assert_eq!(within(&spans, &(0..2)), [0..1, 2..3]);
        assert_eq!(within(&spans, &(5..5)), []);
    }
}
