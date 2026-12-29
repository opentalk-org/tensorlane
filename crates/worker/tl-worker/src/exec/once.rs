//! A single call outside of any stage.
use std::sync::Arc;
use std::time::Duration;

use arrow_array::RecordBatch;
use arrow_schema::Schema;
use tl_columns::concat_pages;
use tl_core::{Map, Result, invalid};
use tl_exec::{AssignedUnit, Emission, Invocation, Output, Task, UnitRef, WorkerCall, worker_fields};
use tl_graph::{PersistMode, SlotKey};
use tl_types::{MaskSpec, RowFilter, StageWork, UnitKey, WorkKind, WorkUnit, WorkVolume};

use super::call::{Caller, Runner};
use crate::process::{Session, SubprocessOp, Supplies};

#[derive(Default)]
struct Collected {
    batches: Vec<RecordBatch>,
    /// Rows of each parent, for calls that have several.
    parents: Vec<(u64, usize)>,
}

impl Output for Collected {
    async fn emit(&mut self, item: Emission) -> Result<()> {
        let rows = item.batch.num_rows();
        match (item.parent, self.parents.last_mut()) {
            (Some(parent), Some((last, count))) if *last == parent => *count += rows,
            (Some(parent), _) => self.parents.push((parent, rows)),
            (None, _) => {}
        }
        self.batches.push(item.batch);
        Ok(())
    }
}

/// Call `process` with these slots and join its output, with the rows of each parent in `tl.parents`.
pub(crate) async fn invoke_once(
    process: &SubprocessOp,
    slots: Map<SlotKey, RecordBatch>,
    timeout: Option<Duration>,
) -> Result<RecordBatch> {
    let op = process.operation();
    let (Some(schema), 1) = (op.outputs.values().next(), op.outputs.len()) else {
        return Err(invalid("a single batch cannot hold the output of several ports"));
    };
    if !op.actors.is_empty() {
        return Err(invalid("a single call would lose the state of the actor"));
    }
    // The retry rules only look at the operation.
    let stage = StageWork {
        node_id: op.id.clone(),
        canonical_op_hash: op.op_hash.clone(),
        work: WorkKind::Source,
        volume: WorkVolume::Exact { chunks: 1, rows_upper_bound: 0 },
        mask: MaskSpec::None,
        row_filter: RowFilter::All,
        value_policy: None,
        answers: Vec::new(),
        sql_partitions: false,
    };
    let unit = WorkUnit {
        run_id: String::new(),
        stage: String::new(),
        node: op.id.clone(),
        partition: 0,
        attempt: 1,
        unit_key: UnitKey::default(),
        persist: PersistMode::Ephemeral,
        inputs: Vec::new(),
        selected_parents: None,
        prefer_peers: Vec::new(),
    };
    let units = [AssignedUnit { unit: UnitRef::Global, rows: None }];
    let checkpoints = Map::new();
    let task = Task {
        execution: "call",
        dependencies: "call",
        attempt: 1,
        operation: op,
        stage: &stage,
        units: &units,
        checkpoints: &checkpoints,
    };
    let mut caller = Caller {
        task,
        unit: &unit,
        runner: Runner::Process(Session::new(process, Supplies::default())?.into()),
        stop: None,
        metrics: None,
        timeout,
        sample: None,
        evidence: None,
    };
    let mut output = Collected::default();
    Invocation::bind(op, None, slots)?.invoke(&mut caller, &mut output).await?;
    caller.close().await?;
    let mut joined = if output.batches.is_empty() {
        RecordBatch::new_empty(Arc::new(Schema::new(worker_fields(schema)?)))
    } else {
        concat_pages(&output.batches)?
    };
    if !output.parents.is_empty() {
        let runs: Vec<_> = output.parents.iter().map(|(parent, rows)| format!("{parent}:{rows}")).collect();
        joined.schema_metadata_mut().insert("tl.parents".into(), runs.join(";"));
    }
    Ok(joined)
}
