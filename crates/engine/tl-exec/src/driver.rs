//! Finite execution over task-scoped callbacks. The driver
//! sees physical pages only while aligning the current invocation.
use crate::{
    Destination, Output, PortReceipt, Streams, Task, WorkerCall,
    invocation::{Binding, settle},
    projection::Projection,
};
use futures_util::future::try_join;
use tl_core::{Map, Result, invalid, runtime};
use tl_graph::{ComputeShape, InputSpec, InvocationScope, OpKind, TargetPort};
use tl_types::WorkKind;

/// Execute an inline source through the assigned immutable materialization.
/// The request cannot carry replacement batches or override the bound schema.
pub async fn literal(task: Task<'_>, inputs: &impl Streams) -> Result<PortReceipt> {
    task.check()?;
    let op = task.operation;
    let OpKind::Input(InputSpec::Inline(rows)) = &op.kind else {
        return Err(invalid("expected an inline source"));
    };
    let unit = task.unit()?;
    if unit.key() != op.id.0 || !op.inputs.is_empty() || task.stage.work != WorkKind::Source {
        return Err(invalid("expected one inline source unit"));
    }
    let output = TargetPort { node: op.id.clone(), port: None };
    let receipt = inputs.literal(Destination { output, unit: unit.clone() }).await?;
    if receipt.rows != rows.len() as u64 {
        return Err(invalid("incomplete literal source"));
    }
    Ok(receipt)
}

/// Execute assigned sources, row calls and finite collection operations. Return the
/// number of completed logical scopes only after checking all output and EOF.
pub async fn execute(
    task: Task<'_>,
    inputs: &impl Streams,
    worker: &mut impl WorkerCall,
    output: &mut impl Output,
) -> Result<u64> {
    task.check()?;
    let op = task.operation;
    active(worker)?;
    match (&op.kind, &task.stage.work) {
        (
            OpKind::Compute { shape: ComputeShape::Source | ComputeShape::Once, call, .. },
            WorkKind::Source,
        ) if call.scope == InvocationScope::Once && op.value_slots().all(|slot| op.side_slot(slot)) => {
            let binding = Binding::new(op)?;
            let invoke = binding.projected(shared(task, inputs, op.value_slots()).await?);
            invoke.invoke(worker, output).await?;
            Ok(1)
        }
        _ if op.stream_driver() == Some("row")
            && op.inputs.get("row").is_some_and(|r| r.column.is_none()) =>
        {
            rows(task, inputs, worker, output, None, None).await
        }
        (
            OpKind::Compute { shape: ComputeShape::Reduce | ComputeShape::ManyToMany, .. },
            WorkKind::Bucketed,
        ) => crate::groups::execute(task, inputs, worker, output).await,
        _ => Err(invalid("unsupported execution or mismatched worker assignment")),
    }
}

/// A broadcast has its own independent finite domain. Read it once per
/// assignment. A latest sample is already restricted to its pinned position.
async fn shared<'a>(
    task: Task<'_>,
    inputs: &impl Streams,
    names: impl Iterator<Item = &'a String>,
) -> Result<Map<String, arrow_array::RecordBatch>> {
    let (batches, _) = crate::groups::read(task, inputs, names).await?;
    if let OpKind::Compute { call, .. } = &task.operation.kind {
        crate::groups::check_sides(call, &batches)?;
    }
    Ok(batches)
}

pub(crate) fn active(worker: &impl WorkerCall) -> Result<()> {
    if worker.cancelled() {
        return Err(runtime("execution cancelled"));
    }
    Ok(())
}

pub type RetryPredicate<'a> =
    dyn FnMut(&[u64], &[String], &[arrow_array::RecordBatch]) -> Result<Vec<bool>> + Send + 'a;

/// Invoke failed rows of a closed aligned map. Positions refer to the
/// original domain, or to the rows that an edit or a refresh selects. The
/// sink receives dense successful rows and gaps in selection order, including
/// when projected slots have different page sizes.
pub async fn retry_rows(
    task: Task<'_>,
    inputs: &impl Streams,
    positions: &[u64],
    worker: &mut impl WorkerCall,
    output: &mut impl Output,
    filter: Option<&mut RetryPredicate<'_>>,
) -> Result<()> {
    task.check_filter(filter.is_some())?;
    if positions.is_empty()
        || !positions.is_sorted_by(|a, b| a < b)
        || task.operation.projection_slot() != Some("row")
        || !task.operation.actors.is_empty()
        || !matches!(task.operation.kind, OpKind::Compute { shape: ComputeShape::Map1To1, .. })
    {
        return Err(invalid("invalid map recovery assignment"));
    }
    rows(task, inputs, worker, output, Some(positions), filter).await.map(|_| ())
}

async fn rows(
    task: Task<'_>,
    inputs: &impl Streams,
    worker: &mut impl WorkerCall,
    output: &mut impl Output,
    mut selected: Option<&[u64]>,
    mut filter: Option<&mut RetryPredicate<'_>>,
) -> Result<u64> {
    let units = task.row_units()?;
    let binding = Binding::new(task.operation)?;
    let mut reuse = task
        .stage
        .value_policy
        .map(|policy| crate::values::Reuse::assigned(policy, task.operation, &task.stage.canonical_op_hash))
        .transpose()?
        .flatten()
        .map(|reuse| reuse.answering(&task.stage.answers));
    let (constants, names): (Vec<_>, Vec<_>) =
        task.operation.value_slots().cloned().partition(|slot| task.operation.side_slot(slot));
    let mut first = if !constants.is_empty() && units.iter().any(|assigned| assigned.rows != Some(0)) {
        Some(shared(task, inputs, constants.iter()))
    } else {
        None
    };
    let mut values = Map::new();
    let mut seen = 0u64;
    let mut scopes = 0u64;
    let mut failure = None;
    for assigned in units {
        active(worker)?;
        let open = async {
            let mut rows = Projection::open(task, inputs, &assigned.unit, &names).await?;
            let next = rows.next().await?;
            Ok::<_, tl_core::Error>((rows, next))
        };
        let (mut projection, mut page) = if let Some(read) = first.take() {
            let (shared, rows) = try_join(read, open).await?;
            values = shared;
            rows
        } else {
            open.await?
        };
        let mut remaining = assigned.rows;
        while let Some(mut pages) = page {
            let mut n = pages[0].num_rows() as u64;
            if let Some(left) = &mut remaining {
                *left = left.checked_sub(n).ok_or_else(|| invalid("input exceeds assigned rows"))?;
            }
            if let Some(positions) = &mut selected {
                let start = seen;
                seen = seen.checked_add(n).ok_or_else(|| invalid("scope count overflow"))?;
                let count = positions.partition_point(|&i| i < seen);
                if count == 0 {
                    active(worker)?;
                    page = projection.next().await?;
                    continue;
                }
                let indices =
                    arrow_array::UInt64Array::from_iter_values(positions[..count].iter().map(|&i| i - start));
                for batch in &mut pages {
                    *batch = if batch.num_columns() == 0 {
                        batch.slice(0, count)
                    } else {
                        arrow_select::take::take_record_batch(batch, &indices).map_err(runtime)?
                    };
                }
                let (candidate, tail) = positions.split_at(count);
                *positions = tail;
                n = count as u64;
                if let Some(predicate) = &mut filter {
                    let keep = predicate(candidate, &names, &pages)?;
                    if keep.len() != count {
                        return Err(invalid("incomplete retry decisions"));
                    }
                    let mask = arrow_array::BooleanArray::from(keep);
                    let kept = mask.true_count();
                    if kept == 0 {
                        active(worker)?;
                        page = projection.next().await?;
                        continue;
                    }
                    if kept < count {
                        for batch in &mut pages {
                            *batch = if batch.num_columns() == 0 {
                                batch.slice(0, kept)
                            } else {
                                arrow_select::filter::filter_record_batch(batch, &mask).map_err(runtime)?
                            };
                        }
                        n = kept as u64;
                    }
                }
            }
            let batches = names.iter().cloned().zip(pages).chain(values.clone()).collect();
            let previous = output.missing().map_or(0, |m| m.len());
            let outcome = if let Some(cache) = &mut reuse {
                cache.run(&binding, batches, worker, output, inputs, scopes).await
            } else {
                binding.projected(batches).invoke_at(worker, output, scopes).await.map(|_| ())
            };
            // Only an explicit sparse terminal can advance past a failed page.
            // The first failure still ends the assignment.
            settle(output, outcome, previous, scopes, &mut failure)?;
            if let Some(gaps) = output.missing().filter(|gaps| gaps.len() > previous)
                && (gaps.len() > 2048 || gaps.iter().map(|(_, m)| m.len()).sum::<usize>() > 65536)
            {
                return Err(runtime("map errors exceed the diagnostic limit"));
            }
            scopes = scopes.checked_add(n).ok_or_else(|| invalid("scope count overflow"))?;
            active(worker)?;
            page = projection.next().await?;
        }
        if remaining.is_some_and(|n| n != 0) {
            return Err(invalid("input slot lengths differ from assigned rows"));
        }
    }
    if selected.is_some_and(|left| !left.is_empty()) {
        return Err(invalid("recovery positions outside map input"));
    }
    failure.map_or(Ok(scopes), Err)
}
