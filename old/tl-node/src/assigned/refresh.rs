//! Every predicate sees the same frozen output, including previous replacements.
//! A reversed CASE chooses the last matching action exactly once per parent.
use super::*;
use arrow_array::{Array, Int64Array};
use futures::StreamExt;
use std::fmt::Write;
use tl_core::Error;
use tl_work::{MaskSpec, SliceAction, StageWork, WorkKind, WorkVolume};

pub(super) async fn resolve(
    access: &mut impl AssignedStreams,
    task: Task<'_>,
    actions: &[SliceAction],
    sql: tl_sql::DataFusion,
) -> Result<StageWork> {
    let mut decisions = Map::new();
    for port in task.operation.outputs.keys() {
        if actions.iter().filter_map(SliceAction::predicate).any(|(target, _)| target == port) {
            decisions.insert(
                port.clone(),
                query_port(access.selection_input(actions, port)?, port, actions, &sql)?,
            );
        }
    }
    let change = access.select(decisions).await?;
    Ok(selected(task, change))
}

pub(super) fn selected(task: Task<'_>, change: tl_work::ChangedUnit) -> StageWork {
    let mut stage = task.stage.clone();
    if matches!(task.operation.kind, OpKind::Input(InputSpec::Inline(_)))
        || task.operation.one_row_scope() && change.rows == 1
    {
        // A literal has one canonical materialization. A selected singleton
        // invokes the complete call with its original shared arguments.
        stage.mask = MaskSpec::None;
        return stage;
    }
    stage.work = WorkKind::Selected;
    stage.volume = WorkVolume::Exact { chunks: 1, rows_upper_bound: change.rows };
    stage.mask = MaskSpec::Changes(vec![change]);
    stage
}

/// A predicate refresh that selected no row of this assignment. The writer
/// still publishes the preserved and restored rows of its starting view.
pub(super) fn unselected(task: Task<'_>) -> bool {
    matches!(
        (&task.stage.work, &task.stage.volume),
        (WorkKind::Selected, WorkVolume::Exact { rows_upper_bound: 0, .. })
    )
}

/// Yield the 1-based position of the last matching rule, or zero. The
/// assignment compares positions across every child of the same parent.
pub(super) fn query_port(
    input: tl_pack::PredicateInput,
    port: &str,
    actions: &[SliceAction],
    sql: &tl_sql::DataFusion,
) -> Result<BoxStream<'static, Result<Vec<usize>>>> {
    let mut case = String::from("CASE");
    for (i, action) in actions.iter().enumerate().rev() {
        if let Some((target, expr)) = action.predicate()
            && target == port
        {
            write!(case, " WHEN ({expr}\n) THEN {}", i + 1).map_err(runtime)?;
        }
    }
    let alias = input.alias.replace('"', "\"\"");
    let query = format!(r#"SELECT _pos,{case} ELSE 0 END AS decision FROM "$in0" AS "{alias}""#);
    let archived = input.subquery.map(|extra| (extra.sources, extra.read));
    // A filter names columns as its table does. An output keeps its own names.
    let names: Vec<_> = input.fields.iter().map(|f| f.name.clone()).collect();
    let frames = input.frames.map(move |batch| renamed(batch?, &names)).boxed();
    let results = sql.predicate(query, input.fields, frames, archived)?;
    // _pos retains allocation gaps through deletion and filtering.
    // The writer selects dense offsets in this exact surviving order.
    let mut previous = -1;
    Ok(results
        .map(move |next| -> Result<_> {
            let batch = next?;
            let mut decisions = Vec::with_capacity(batch.num_rows());
            let ints = |i: usize| {
                batch
                    .column(i)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .filter(|a| a.null_count() == 0)
                    .ok_or(Error::PlanStale)
            };
            for (&position, &action) in ints(0)?.values().iter().zip(ints(1)?.values()) {
                if position <= previous {
                    return Err(Error::PlanStale);
                }
                previous = position;
                decisions.push(usize::try_from(action).map_err(runtime)?);
            }
            Ok(decisions)
        })
        .boxed())
}

fn renamed(batch: RecordBatch, names: &[String]) -> Result<RecordBatch> {
    if batch.num_columns() != names.len() {
        return Err(Error::PlanStale);
    }
    let (schema, columns, rows) = batch.into_parts();
    let fields: Vec<_> = schema
        .fields()
        .iter()
        .zip(names)
        .map(|(field, name)| field.as_ref().clone().with_name(name))
        .collect();
    let options = arrow_array::RecordBatchOptions::new().with_row_count(Some(rows));
    RecordBatch::try_new_with_options(Arc::new(arrow_schema::Schema::new(fields)), columns, &options)
        .map_err(runtime)
}

pub(super) async fn select(mut mask: Box<tl_stream::MaskGrant>) -> Result<Vec<usize>> {
    let sql = tl_sql::DataFusion::new(128 << 20, 1)?;
    let mut rows = Vec::new();
    let mut frames = query_port(mask.input(), &mask.port, &mask.actions, &sql)?;
    while let Some(batch) = frames.next().await {
        let batch = batch?;
        if batch.len() + rows.len() > 65536 {
            return Err(invalid("invalid joined predicate page"));
        }
        rows.extend(batch);
    }
    Ok(rows)
}
