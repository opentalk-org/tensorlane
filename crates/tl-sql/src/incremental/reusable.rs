//! Optimize a partition logical plan once and instantiate fresh physical
//! operators per missed partition. Skips repeated SQL parsing, blob layout
//! analysis and logical optimization while keeping operator state isolated.
use super::Input;
use crate::{
    DataFusion,
    engine::execution_error,
    schema, types,
    untagged::{self, Planned},
};
use async_trait::async_trait;
use datafusion::{
    arrow::datatypes::SchemaRef,
    catalog::{Session, TableProvider},
    common::{DataFusionError, Result as DfResult, TableReference},
    execution::{SendableRecordBatchStream, SessionState, TaskContext},
    logical_expr::{LogicalPlan, TableType},
    physical_plan::{
        ExecutionPlan,
        stream::RecordBatchStreamAdapter,
        streaming::{PartitionStream, StreamingTableExec},
    },
};
use futures::{StreamExt, TryStreamExt, stream};
use std::{
    fmt,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
};
use tl_core::{Map, Result, invalid};
use tl_graph::{Schema, SqlSpec};

struct Slot {
    schema: SchemaRef,
    columns: Vec<usize>,
    full: bool,
    input: Arc<Mutex<Option<Input>>>,
}

impl fmt::Debug for Slot {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("PartitionSlot")
    }
}

impl PartitionStream for Slot {
    fn schema(&self) -> &SchemaRef {
        &self.schema
    }
    fn execute(&self, _: Arc<TaskContext>) -> SendableRecordBatchStream {
        let Some(input) = self.input.lock().ok().and_then(|mut slot| slot.take()) else {
            let err = DataFusionError::Execution("SQL partition slot empty".into());
            return Box::pin(RecordBatchStreamAdapter::new(
                self.schema.clone(),
                stream::once(async { Err(err) }),
            ));
        };
        let schema = self.schema.clone();
        let columns = self.columns.clone();
        let full = self.full;
        let batches = input.map(move |batch| {
            let batch = batch.map_err(|e| DataFusionError::External(Box::new(e)))?;
            let projected = if full { batch } else { batch.project(&columns)? };
            types::rebind(projected, &schema, &types::Mode::Native)
                .map_err(|e| DataFusionError::External(Box::new(e)))
        });
        Box::pin(RecordBatchStreamAdapter::new(self.schema.clone(), batches))
    }
}

struct SlotTable {
    schema: SchemaRef,
    input: Arc<Mutex<Option<Input>>>,
    scans: Arc<AtomicUsize>,
}

impl fmt::Debug for SlotTable {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("SlotTable")
    }
}

#[async_trait]
impl TableProvider for SlotTable {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }
    fn table_type(&self) -> TableType {
        TableType::Base
    }
    async fn scan(
        &self,
        _: &dyn Session,
        projection: Option<&Vec<usize>>,
        _: &[datafusion::logical_expr::Expr],
        limit: Option<usize>,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        self.scans.fetch_add(1, Ordering::Relaxed);
        let columns = projection.cloned().unwrap_or_else(|| (0..self.schema.fields().len()).collect());
        let full = columns.iter().copied().eq(0..self.schema.fields().len());
        let schema = Arc::new(self.schema.project(&columns)?);
        let slot = Slot { schema: schema.clone(), columns, full, input: self.input.clone() };
        Ok(Arc::new(StreamingTableExec::try_new(schema, vec![Arc::new(slot)], None, [], false, limit)?))
    }
}

pub(super) struct Prepared {
    state: SessionState,
    optimized: LogicalPlan,
    schema: SchemaRef,
    slots: Vec<Arc<Mutex<Option<Input>>>>,
}

impl Prepared {
    /// Parse and logically optimize once for all partitions. Returns `None`
    /// if any input is scanned multiple times.
    pub async fn compile(engine: &DataFusion, spec: &SqlSpec, fields: &[Schema]) -> Result<Option<Self>> {
        let request = crate::bind::statement(
            &tl_api::Query { statement: spec.query.clone(), parameters: Default::default() },
            true,
        )?;
        let mut tables: Map<TableReference, Arc<dyn TableProvider>> = Map::new();
        let mut slots = Vec::with_capacity(fields.len());
        let mut scans = Vec::with_capacity(fields.len());
        for (i, schema) in fields.iter().enumerate() {
            let arrow = crate::arrow_schema(schema)?;
            let input = Arc::new(Mutex::new(None));
            let count = Arc::new(AtomicUsize::new(0));
            tables.insert(
                TableReference::bare(format!("$in{i}")),
                Arc::new(SlotTable { schema: arrow, input: input.clone(), scans: count.clone() }),
            );
            slots.push(input);
            scans.push(count);
        }
        let mut state = engine.state();
        // Tiny partitions avoid per-partition RepartitionExec/Coalesce overhead.
        state.config_mut().options_mut().execution.target_partitions = 1;
        let tables = schema::Tables::Ready(tables);
        let Planned { plan, schema, optimized } = untagged::planned(&state, request, &tables, Ok)?;
        let schema = types::output(&crate::blobs::result(&plan, schema), &types::Mode::View)?;
        let _ =
            state.query_planner().create_physical_plan(&optimized, &state).await.map_err(execution_error)?;
        if scans.iter().any(|c| c.load(Ordering::Relaxed) != 1) {
            return Ok(None);
        }
        Ok(Some(Self { state, optimized, schema, slots }))
    }

    pub async fn run(&self, inputs: Vec<Input>) -> Result<Input> {
        if inputs.len() != self.slots.len() {
            return Err(invalid("wrong SQL partition input count"));
        }
        for (slot, input) in self.slots.iter().zip(inputs) {
            *slot.lock().map_err(|_| invalid("SQL partition slot poisoned"))? = Some(input);
        }
        let physical = self
            .state
            .query_planner()
            .create_physical_plan(&self.optimized, &self.state)
            .await
            .map_err(execution_error)?;
        let raw = crate::ordered::execute(physical, self.state.task_ctx(), 1).map_err(execution_error)?;
        let schema = self.schema.clone();
        Ok(raw
            .map_err(execution_error)
            .map(move |item| item.and_then(|batch| types::rebind(batch, &schema, &types::Mode::View)))
            .boxed())
    }
}
