//! Every predicate sees the same frozen output, including previous replacements.
//! A reversed CASE chooses the last matching action exactly once per parent.
use super::*;
use arrow_array::{Array, Int64Array};
use futures::StreamExt;
use std::fmt::Write;
use tl_core::Error;
use tl_graph::{Field, ROW_COLUMNS};
use tl_work::{MaskSpec, SliceAction, StageWork, WorkKind, WorkVolume};

pub(super) async fn resolve<S>(
    access: &mut JobAccess<S>,
    task: Task<'_>,
    actions: &[SliceAction],
    sql: tl_sql::DataFusion,
) -> Result<StageWork>
where
    JobAccess<S>: AssignedStreams,
{
    let mut fields = task.operation.outputs.get("").ok_or(Error::PlanStale)?.clone();
    fields.extend(ROW_COLUMNS.map(|(name, ty)| Field::new(name, ty)));
    let mut case = String::from("CASE");
    for action in actions.iter().rev() {
        let (sql, value) = match action {
            SliceAction::Refresh(sql) => (sql, 1),
            SliceAction::Unrefresh(sql) => (sql, -1),
        };
        write!(case, " WHEN ({sql}\n) THEN {value}").map_err(runtime)?;
    }
    case.push_str(" ELSE 0 END");
    let mut inputs = Map::from([("__target".to_owned(), fields)]);
    let names = tl_sql::predicate_columns("__target", &format!("({case}) <> 0"), &inputs)?;
    let (projection, columns): (Vec<_>, Schema) = inputs
        .remove("__target")
        .ok_or(Error::PlanStale)?
        .into_iter()
        .enumerate()
        .filter(|(_, field)| field.name == "_pos" || names.contains(&field.name))
        .unzip();
    let frames = access.selection_input(actions, &projection)?;
    let spec = SqlSpec {
        query: format!("SELECT _pos,{case} AS decision FROM \"$in0\" AS __target"),
        incremental: false,
        aligned: false,
        mask: false,
        computed_filter: false,
        columns: vec![columns.iter().map(|f| f.name.clone()).collect()],
        system_inputs: Default::default(),
    };
    let results = sql.view(&spec, vec![(columns, frames)])?;
    // _pos retains allocation gaps through deletion and filtering.
    // The writer selects dense offsets in this exact surviving order.
    let mut previous = -1;
    let decisions = results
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
                decisions.push(i8::try_from(action).map_err(runtime)?);
            }
            Ok(decisions)
        })
        .boxed();
    let change = access.select(decisions).await?;
    let mut stage = task.stage.clone();
    stage.work = WorkKind::Selected;
    stage.volume = WorkVolume::Exact { chunks: 1, rows_upper_bound: change.rows };
    stage.mask = MaskSpec::Changes(vec![change]);
    Ok(stage)
}
