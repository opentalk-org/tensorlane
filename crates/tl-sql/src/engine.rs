use super::{
    CatalogView, Engine, InputSchema, Logical, View,
    input::{Reader, Table},
    schema::{self, Tables},
    types,
};
use arrow_array::RecordBatch;
use datafusion::{
    arrow::datatypes::SchemaRef,
    catalog::TableProvider,
    common::{DataFusionError, TableReference},
    execution::{
        SessionStateBuilder,
        disk_manager::{DiskManagerBuilder, DiskManagerMode},
        memory_pool::GreedyMemoryPool,
        runtime_env::RuntimeEnvBuilder,
    },
    physical_plan::execute_stream,
    prelude::SessionContext,
};
use futures::{
    Stream, StreamExt, TryStreamExt,
    stream::{self, BoxStream},
};
use std::{
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
};
use tl_api::Query;
use tl_core::{Error, Map, Result, invalid, runtime};
use tl_graph::{Schema, SqlSpec};
use tl_work::Scan;

/// Reuse the pre-warmed execution state and memory pool. Per-query tables
/// live only in the bound plan and never enter a shared catalog.
#[derive(Clone)]
pub struct DataFusion {
    context: SessionContext,
}

impl DataFusion {
    /// Share the operator memory budget across concurrent queries. The caller
    /// budgets source and destination batches separately. No implicit disk I/O.
    pub fn new(memory_bytes: usize, partitions: usize) -> Result<Self> {
        if memory_bytes == 0 || partitions == 0 {
            return Err(invalid("SQL requires memory and execution capacity"));
        }
        let env = RuntimeEnvBuilder::new()
            .with_memory_pool(Arc::new(GreedyMemoryPool::new(memory_bytes)))
            .with_disk_manager_builder(DiskManagerBuilder::default().with_mode(DiskManagerMode::Disabled))
            .build_arc()
            .map_err(runtime)?;
        let state = schema::session(SessionStateBuilder::new().with_runtime_env(env), partitions)?;
        Ok(Self { context: SessionContext::new_with_state(state) })
    }

    fn execute(&self, request: &Query, tables: Tables<'_>, pipeline: bool) -> Result<Batches> {
        let state = self.context.state();
        let plan = schema::plan(&state, request, &tables, pipeline)?;
        let optimized = state.optimize(&plan).map_err(schema::sql_error)?;
        let raw = optimized.schema().inner();
        let schema = if pipeline { types::output(raw)? } else { raw.clone() };
        let result = schema.clone();
        // Keep even physical execution lazy. No reader is opened until the
        // first poll, and no background drain is needed to cancel a query.
        let running = stream::once(async move {
            let physical = state.query_planner().create_physical_plan(&optimized, &state).await?;
            execute_stream(physical, state.task_ctx())
        })
        .try_flatten()
        .map_err(execution_error)
        .map(move |item| item.and_then(|batch| types::rebind(batch, &result, pipeline)))
        .boxed();
        Ok(Batches { schema, inner: Some(running) })
    }
}

fn execution_error(error: DataFusionError) -> Error {
    if let DataFusionError::ResourcesExhausted(reason) = error.find_root() {
        return runtime(format!("SQL operator memory budget exhausted: {reason}"));
    }
    if let DataFusionError::External(e) = error.find_root()
        && let Some(source) = e.downcast_ref::<Error>()
    {
        return source.clone();
    }
    runtime(format!("SQL execution failed: {error}"))
}

/// The schema is available before polling, even for an empty result.
pub struct Batches {
    schema: SchemaRef,
    inner: Option<BoxStream<'static, Result<RecordBatch>>>,
}

impl Batches {
    pub fn schema(&self) -> &SchemaRef {
        &self.schema
    }
}

impl Stream for Batches {
    type Item = Result<RecordBatch>;
    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let Some(stream) = self.inner.as_mut() else { return Poll::Ready(None) };
        let next = stream.as_mut().poll_next(cx);
        if matches!(next, Poll::Ready(None | Some(Err(_)))) {
            self.inner = None
        }
        next
    }
}

impl Logical for DataFusion {
    fn describe(&self, query: &Query, schemas: &Map<String, Schema>) -> Result<Schema> {
        schema::describe(query, schemas, false)
    }
}

impl Engine for DataFusion {
    type Output = Batches;
    async fn query<B>(
        &self,
        request: Query,
        views: &[CatalogView],
        read: impl Fn(Scan<'_>) -> B + Send + Sync + 'static,
    ) -> Result<Batches>
    where
        B: Stream<Item = Result<RecordBatch>> + Send + 'static,
    {
        let read: Reader = Arc::new(move |scan| read(scan).boxed());
        for (index, view) in views.iter().enumerate() {
            if view.commit.is_empty()
                || view.store.0.is_empty()
                || view.alias.as_ref().is_some_and(String::is_empty)
            {
                return Err(invalid("incomplete SQL snapshot binding"));
            }
            for previous in &views[..index] {
                if previous.alias == view.alias
                    && let Some(name) = view.tables.keys().find(|name| previous.tables.contains_key(*name))
                {
                    return Err(invalid(format!("ambiguous SQL input {name}")));
                }
            }
        }
        self.execute(&request, Tables::Stored { views, read }, false)
    }
}

impl View for DataFusion {
    type Output = Batches;
    fn view(
        &self,
        spec: &SqlSpec,
        inputs: Vec<(impl Into<InputSchema>, impl Stream<Item = Result<RecordBatch>> + Send + 'static)>,
    ) -> Result<Batches> {
        if inputs.len() != spec.columns.len() {
            return Err(invalid("wrong SQL pipeline input count"));
        }
        let mut tables: Map<TableReference, Arc<dyn TableProvider>> = Map::new();
        for (i, (fields, stream)) in inputs.into_iter().enumerate() {
            let name = TableReference::bare(format!("$in{i}"));
            tables.insert(name, Arc::new(Table::pipeline(fields.into(), stream.boxed())?));
        }
        self.execute(
            &Query { statement: spec.query.clone(), parameters: Default::default() },
            Tables::Ready(tables),
            true,
        )
    }
}
