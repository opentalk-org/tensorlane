//! Finite execution over assignment-scoped callbacks. The driver
//! sees physical pages only while aligning the current invocation.
use super::{Output, Progress, Projection, Report, Streams, Task, WorkerCall, invocation::Binding};
use futures_util::future::try_join;
use tl_core::{Map, Result, invalid, runtime};
use tl_graph::{ComputeShape, Delivery, InputSpec, InvocationScope, OpKind, OutputDelivery, TargetPort};
use tl_work::{
    Coverage, Destination, MaskSpec, PortReceipt, RowFilter, TelemetrySnapshot, UnitKey, UnitReceipt,
    WorkKind,
};

impl Task<'_> {
    /// Close all ports of a complete result using the grant's durable coverage.
    /// Send the unit receipt to the host before returning the terminal report.
    pub async fn complete(
        self,
        unit: UnitKey,
        ports: Map<tl_graph::PortId, PortReceipt>,
        coverage: Coverage,
        progress: &mut impl Progress,
    ) -> Result<Report> {
        let rows = ports.values().try_fold(0u64, |sum, port| {
            sum.checked_add(port.rows).ok_or_else(|| invalid("worker count overflow"))
        })?;
        progress
            .committed(UnitReceipt {
                node: self.operation.id.clone(),
                unit,
                execution: self.execution.into(),
                dependencies: self.dependencies.into(),
                attempt: self.attempt,
                coverage,
                ports,
            })
            .await?;
        Ok(Report {
            metrics: TelemetrySnapshot { rows, ..Default::default() },
            failed_rows: 0,
            segments_root: None,
        })
    }
}

fn side(mode: Option<Delivery>) -> bool {
    matches!(mode, Some(Delivery::Value | Delivery::Broadcast | Delivery::Latest))
}

pub(super) fn check(task: Task<'_>) -> Result<()> {
    let op = task.operation;
    if task.units.is_empty()
        || task.stage.node_id != op.id
        || task.stage.lineage_hash != op.id.0
        || task.units.iter().any(|unit| !unit.matches(op))
        || task.execution.is_empty()
        || task.dependencies.is_empty()
        || !matches!(task.stage.row_filter, RowFilter::All)
        || op.outputs.is_empty()
        || !matches!(op.kind, OpKind::Compute { .. })
            && (op.outputs.len() != 1 || !op.outputs.contains_key(""))
        || op.inputs.keys().any(|slot| slot.starts_with("side:") && !side(op.input_delivery(slot)))
        || !op.actors.is_empty() && (op.actors.len() != 1 || !matches!(task.stage.mask, MaskSpec::None))
    {
        return Err(invalid("expected a ready assignment"));
    }
    Ok(())
}

/// Execute an inline source through the assigned immutable materialization.
/// The request cannot carry replacement batches or override the bound schema.
pub async fn literal(task: Task<'_>, inputs: &impl Streams) -> Result<PortReceipt> {
    check(task)?;
    let op = task.operation;
    let OpKind::Input(InputSpec::Inline(rows)) = &op.kind else {
        return Err(invalid("expected an inline source"));
    };
    let unit = task.units.first().unwrap();
    if task.units.len() != 1
        || unit.key() != op.id.0
        || !op.inputs.is_empty()
        || !matches!(task.stage.work, WorkKind::Source)
        || !matches!(task.stage.mask, MaskSpec::None)
    {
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
    check(task)?;
    let op = task.operation;
    match (&op.kind, &task.stage.work) {
        (
            OpKind::Compute { shape: ComputeShape::Source | ComputeShape::Once, call, .. },
            WorkKind::Source,
        ) if call.scope == InvocationScope::Once
            && op.value_slots().all(|slot| side(op.input_delivery(slot)))
            && matches!(task.stage.mask, MaskSpec::None) =>
        {
            active(worker)?;
            let binding = Binding::new(op)?;
            let invoke = binding.projected(shared(task, inputs, op.value_slots()).await?);
            invoke.invoke(worker, output).await?;
            Ok(1)
        }
        (
            OpKind::Compute {
                shape: shape @ (ComputeShape::Map1To1 | ComputeShape::Expand1ToN), call, ..
            },
            _,
        ) if call.scope == InvocationScope::Row
            && (*shape == ComputeShape::Map1To1) == (call.output == OutputDelivery::Single)
            && op.inputs.get("row").is_some_and(|r| r.column.is_none()) =>
        {
            rows(task, inputs, worker, output).await
        }
        (
            OpKind::Compute { shape: ComputeShape::Reduce | ComputeShape::ManyToMany, .. },
            WorkKind::Bucketed,
        ) if matches!(task.stage.mask, MaskSpec::None) => {
            active(worker)?;
            super::groups::execute(task, inputs, worker, output).await
        }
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
    let batches = super::groups::read(task, inputs, names).await?;
    if let OpKind::Compute { call, .. } = &task.operation.kind {
        super::groups::check_sides(call, &batches)?;
    }
    Ok(batches)
}

fn active(worker: &impl WorkerCall) -> Result<()> {
    if worker.cancelled() {
        return Err(runtime("execution cancelled"));
    }
    Ok(())
}

async fn rows(
    task: Task<'_>,
    inputs: &impl Streams,
    worker: &mut impl WorkerCall,
    output: &mut impl Output,
) -> Result<u64> {
    let units: Vec<_> = match (&task.stage.work, &task.stage.mask) {
        (WorkKind::Chunked(chunks), MaskSpec::None) => {
            chunks.iter().map(|c| (UnitKey::Chunk(c.hash.clone()), Some(c.rows))).collect()
        }
        (WorkKind::Selected, MaskSpec::Changes(changes)) => {
            changes.iter().map(|c| (c.unit.clone(), Some(c.rows))).collect()
        }
        (WorkKind::Dynamic, MaskSpec::None)
            if task.units.len() == 1
                && matches!(&task.stage.volume,tl_work::WorkVolume::Dynamic{blocked_by} if task.operation.pulls_from(blocked_by)) =>
        {
            vec![(task.units.first().unwrap().clone(), None)]
        }
        _ => return Err(invalid("row assignment requires concrete unit lengths or an open driver")),
    };
    let assigned: std::collections::BTreeSet<_> = units.iter().map(|(key, _)| key).collect();
    if assigned.len() != units.len() || assigned.into_iter().ne(task.units.iter()) {
        return Err(invalid("row assignment differs from stage units"));
    }
    let binding = Binding::new(task.operation)?;
    let mut reuse = task
        .stage
        .value_policy
        .map(|policy| super::values::Reuse::new(policy, task.operation))
        .transpose()?;
    let (constants, names): (Vec<_>, Vec<_>) =
        task.operation.value_slots().cloned().partition(|slot| side(task.operation.input_delivery(slot)));
    let mut first = if !constants.is_empty() && units.iter().any(|(_, n)| *n != Some(0)) {
        Some(shared(task, inputs, constants.iter()))
    } else {
        None
    };
    let mut values = Map::new();
    let mut scopes = 0u64;
    for (unit, expected) in &units {
        active(worker)?;
        let open = async {
            let mut rows = Projection::open(task, inputs, unit, &names).await?;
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
        let mut remaining = *expected;
        while let Some(pages) = page {
            let n = pages[0].num_rows() as u64;
            if let Some(left) = &mut remaining {
                *left = left.checked_sub(n).ok_or_else(|| invalid("input exceeds assigned rows"))?;
            }
            let batches = names.iter().cloned().zip(pages).chain(values.clone()).collect();
            if let Some(cache) = &mut reuse {
                cache.run(&binding, batches, worker, output).await?;
            } else {
                binding.projected(batches).invoke_at(worker, output, scopes).await?;
            }
            scopes = scopes.checked_add(n).ok_or_else(|| invalid("scope count overflow"))?;
            active(worker)?;
            page = projection.next().await?;
        }
        if remaining.is_some_and(|n| n != 0) {
            return Err(invalid("input slot lengths differ from assigned rows"));
        }
    }
    Ok(scopes)
}
