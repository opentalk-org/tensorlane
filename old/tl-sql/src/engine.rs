use super::{
    CatalogView, Engine, InputSchema, Logical, PreparedQuery, View,
    input::{Pruned, Reader, Table},
    schema::{self, Tables},
    types,
    untagged::{self, Planned},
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
    provenance: Map<String, tl_work::RowProvenance>,
    partitions: Option<super::incremental::Policy>,
}

impl DataFusion {
    /// Share the operator memory budget across concurrent queries. The caller
    /// budgets source and destination batches separately. No implicit disk I/O.
    pub fn new(memory_bytes: usize, partitions: usize) -> Result<Self> {
        Self::with_spill(memory_bytes, partitions, 0)
    }

    /// Share the lease's disk budget across spillable operators and limit the
    /// files opened by a merge pass. Zero forbids temporary files.
    pub fn with_spill(memory_bytes: usize, partitions: usize, disk_bytes: u64) -> Result<Self> {
        if memory_bytes == 0 || partitions == 0 {
            return Err(invalid("SQL requires memory and execution capacity"));
        }
        let mut disk = DiskManagerBuilder::default()
            .with_max_temp_directory_size(disk_bytes)
            .with_max_spill_merge_fan_in(16);
        if disk_bytes == 0 {
            disk.set_mode(DiskManagerMode::Disabled);
        }
        let env = RuntimeEnvBuilder::new()
            .with_memory_pool(Arc::new(GreedyMemoryPool::new(memory_bytes)))
            .with_disk_manager_builder(disk)
            .build_arc()
            .map_err(runtime)?;
        let state = schema::session(SessionStateBuilder::new().with_runtime_env(env), partitions)?;
        Ok(Self { context: SessionContext::new_with_state(state), partitions: None, provenance: Map::new() })
    }

    /// Attach only the projected provenance authorized for this assignment.
    pub fn with_provenance(mut self, evidence: Map<String, tl_work::RowProvenance>) -> Self {
        self.provenance = evidence;
        self
    }

    /// The shared session, for plan-shape proofs over empty inputs.
    pub(super) fn state(&self) -> datafusion::execution::SessionState {
        self.context.state()
    }

    /// The same session and memory pool with at most `bytes` of merge
    /// headroom per spilling sort, for many small plans sharing one pool.
    pub(super) fn with_sort_headroom(&self, bytes: usize) -> Self {
        let mut state = self.context.state();
        let execution = &mut state.config_mut().options_mut().execution;
        execution.sort_spill_reservation_bytes = execution.sort_spill_reservation_bytes.min(bytes);
        Self { context: SessionContext::new_with_state(state), ..self.clone() }
    }

    /// Scope disposable acceleration to the authorized store and operation.
    pub fn with_key_partitions(
        mut self,
        scope: tl_core::Hash,
        reused: Arc<std::sync::atomic::AtomicU64>,
        disk: Option<super::PartitionCache>,
    ) -> Self {
        self.partitions = Some(super::incremental::Policy { scope, reused, disk });
        self
    }

    fn execute(&self, request: PreparedQuery, tables: Tables<'_>, mode: types::Mode) -> Result<Batches> {
        let pipeline = !matches!(mode, types::Mode::Native);
        let state = self.context.state();
        let Planned { plan, schema, optimized } =
            untagged::planned(&state, request, &tables, |plan| match mode {
                types::Mode::Decisions => super::predicate::decisions(plan),
                _ => Ok(plan),
            })?;
        let mut schema = super::blobs::result(&plan, schema);
        if pipeline {
            schema = types::output(&schema, &mode)?;
        }
        let result = schema.clone();
        // Keep even physical execution lazy. No reader is opened until the
        // first poll, and no background drain is needed to cancel a query.
        let running = stream::once(async move {
            let physical = state.query_planner().create_physical_plan(&optimized, &state).await?;
            super::ordered::execute(physical, state.task_ctx(), state.config().target_partitions())
        })
        .try_flatten()
        .map_err(execution_error)
        .map(move |item| item.and_then(|batch| types::rebind(batch, &result, &mode)));
        Ok(Batches::new(schema, running))
    }
}

pub(super) fn execution_error(error: DataFusionError) -> Error {
    if let DataFusionError::ResourcesExhausted(reason) = error.find_root() {
        let resource = if reason.contains("disk space") { "disk" } else { "memory" };
        return runtime(format!("SQL operator {resource} budget exhausted: {reason}"));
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
    pub fn new(schema: SchemaRef, stream: impl Stream<Item = Result<RecordBatch>> + Send + 'static) -> Self {
        Self { schema, inner: Some(stream.boxed()) }
    }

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
        schema::describe(query, schemas, &types::Mode::Native)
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
        self.query_prepared(PreparedQuery::parse(&request)?, views, read)
    }
}

impl DataFusion {
    /// Build a lazy result with exactly the syntax and parameters that
    /// determined the owner's catalog selection.
    pub fn query_prepared<B>(
        &self,
        request: PreparedQuery,
        views: &[CatalogView],
        read: impl Fn(Scan<'_>) -> B + Send + Sync + 'static,
    ) -> Result<Batches>
    where
        B: Stream<Item = Result<RecordBatch>> + Send + 'static,
    {
        self.query_pruned(request, views, move |scan, _| read(scan))
    }

    /// Like `query_prepared`, but stored scans also receive conservative
    /// block-pruning evidence. The reader may skip only blocks whose trusted
    /// extrema prove no row qualifies; it must not filter rows itself.
    pub fn query_pruned<B>(
        &self,
        request: PreparedQuery,
        views: &[CatalogView],
        read: impl Fn(Scan<'_>, Option<&tl_work::Prune>) -> B + Send + Sync + 'static,
    ) -> Result<Batches>
    where
        B: Stream<Item = Result<RecordBatch>> + Send + 'static,
    {
        let read: Pruned = Arc::new(move |scan, prune| read(scan, prune).boxed());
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
        let inputs: Vec<_> = (request.inputs.iter())
            .filter_map(|key| {
                let mut views = views.iter().filter(|v| v.alias.as_deref() == key.schema());
                views.find_map(|v| v.tables.get(key.table()).map(|(_, schema)| (key.clone(), schema)))
            })
            .collect();
        let widen = super::blobs::widen(&self.context, &request, &inputs)?;
        self.execute(request, Tables::Stored { views, read, widen }, types::Mode::Native)
    }
}

impl View for DataFusion {
    type Output = Batches;
    fn view(
        &self,
        spec: &SqlSpec,
        inputs: Vec<(impl Into<InputSchema>, impl Stream<Item = Result<RecordBatch>> + Send + 'static)>,
    ) -> Result<Batches> {
        if let Some(policy) = &self.partitions
            && let Some(keys) = super::incremental::keys(spec)?
        {
            let inputs = inputs.into_iter().map(|(fields, s)| (fields.into(), s.boxed())).collect();
            return super::incremental::view(self, spec, policy.clone(), keys, inputs);
        }
        if let Some(policy) = &self.partitions
            && super::incremental::broadcast(spec)?
        {
            let inputs = inputs.into_iter().map(|(fields, s)| (fields.into(), s.boxed())).collect();
            return super::incremental::broadcast_view(self, spec, policy.clone(), inputs);
        }
        self.pipeline(spec, inputs, types::Mode::View)
    }
}

impl DataFusion {
    /// One projected target stream plus only the archived tables authorized
    /// for the predicates on this output port.
    pub fn predicate(
        &self,
        query: String,
        fields: Schema,
        frames: BoxStream<'static, Result<RecordBatch>>,
        archived: Option<(Map<String, tl_work::ReadBinding>, Reader)>,
    ) -> Result<Batches> {
        let mode = types::Mode::Decisions;
        let target = InputSchema::from(fields);
        let mut sources = Vec::new();
        if let Some((tables, read)) = archived {
            for (name, binding) in tables {
                let (root, fields) = InputSchema::bind(binding, None)?;
                sources.push((TableReference::bare(name), root, fields, read.clone()));
            }
        }
        let request =
            super::bind::statement(&Query { statement: query, parameters: Default::default() }, true)?;
        let target_name = TableReference::bare("$in0");
        let inputs: Vec<_> = std::iter::once((target_name.clone(), &target))
            .chain(sources.iter().map(|(name, _, fields, _)| (name.clone(), fields)))
            .collect();
        let widen = super::blobs::widen(&self.context, &request, &inputs)?;
        let mut tables: Map<TableReference, Arc<dyn TableProvider>> = Map::new();
        let columns = widen.table(&target_name, &target);
        let pipeline = Table::pipeline(target, frames, &columns)?;
        tables.insert(target_name, Arc::new(pipeline));
        for (name, root, fields, read) in sources {
            let read: Pruned = Arc::new(move |scan, _| read(scan));
            let table = Table::stored(&root, &fields, read, &widen.table(&name, &fields))?;
            tables.insert(name, Arc::new(table));
        }
        self.execute(request, Tables::Ready(tables), mode)
    }

    /// Execute a compiler-proven filter. The last Int64 field is the dense
    /// ordinal of the surviving input occurrence across all source batches.
    pub fn filtered(
        &self,
        spec: &SqlSpec,
        inputs: Vec<(impl Into<InputSchema>, impl Stream<Item = Result<RecordBatch>> + Send + 'static)>,
    ) -> Result<Batches> {
        self.filtered_from(spec, inputs, 0)
    }

    /// Keep surviving ordinals absolute when a peer executes a disjoint suffix.
    pub fn filtered_from(
        &self,
        spec: &SqlSpec,
        mut inputs: Vec<(impl Into<InputSchema>, impl Stream<Item = Result<RecordBatch>> + Send + 'static)>,
        first: u64,
    ) -> Result<Batches> {
        if !spec.filtered() || inputs.len() != 1 {
            return Err(invalid("expected a single SQL filter input"));
        }
        let (input, stream) = inputs.pop().unwrap();
        let mut fields = input.into();
        let name = super::ordinal::private_name(super::ordinal::POSITION, &spec.query, &fields.fields);
        let stream =
            super::ordinal::number(&mut fields, stream, &name, i64::try_from(first).map_err(runtime)?);
        self.pipeline(spec, vec![(fields, stream)], types::Mode::Filtered(name))
    }

    pub(super) fn pipeline(
        &self,
        spec: &SqlSpec,
        inputs: Vec<(impl Into<InputSchema>, impl Stream<Item = Result<RecordBatch>> + Send + 'static)>,
        mode: types::Mode,
    ) -> Result<Batches> {
        if inputs.len() != spec.columns.len() {
            return Err(invalid("wrong SQL pipeline input count"));
        }
        let mut request = super::bind::statement(
            &Query { statement: spec.query.clone(), parameters: Default::default() },
            true,
        )?;
        if let types::Mode::Filtered(name) = &mode {
            super::ordinal::project(&mut request.statement, name)?;
        }
        let mut bound = Vec::with_capacity(inputs.len());
        for (i, (fields, stream)) in inputs.into_iter().enumerate() {
            let slot = TableReference::bare(format!("$in{i}"));
            let stream = stream.boxed();
            bound.push(match self.provenance.get(slot.table()) {
                Some(proof) => (slot, super::aligned::pipeline(fields.into(), stream, proof.clone())?),
                None => (slot, (fields.into(), stream)),
            });
        }
        let names: Vec<_> = bound.iter().map(|(slot, (fields, _))| (slot.clone(), fields)).collect();
        let widen = super::blobs::widen(&self.context, &request, &names)?;
        let mut tables: Map<TableReference, Arc<dyn TableProvider>> = Map::new();
        for (slot, (fields, stream)) in bound {
            let columns = widen.table(&slot, &fields);
            let table = Table::pipeline(fields, stream, &columns)?;
            tables.insert(slot, Arc::new(table));
        }
        self.execute(request, Tables::Ready(tables), mode)
    }
}

#[cfg(test)]
#[path = "../tests/parallel/mod.rs"]
mod parallel;
