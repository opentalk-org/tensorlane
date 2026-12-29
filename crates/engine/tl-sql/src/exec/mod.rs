//! Evaluate bound queries and pipeline views with DataFusion.
use crate::{
    CatalogView, Engine, InputSchema, Logical, PartitionCache, PreparedQuery, Prune, RowProvenance, Scan,
    View, bind, blobs, incremental, rewrite,
    schema::{
        self, Tables, types,
        untagged::{self, Planned},
    },
};
use arrow_array::RecordBatch;
use datafusion::{
    catalog::TableProvider,
    common::TableReference,
    execution::{
        SessionState, SessionStateBuilder,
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
use std::sync::{Arc, atomic::AtomicU64};
use tl_api::Query;
use tl_core::{Hash, Map, Result, invalid, runtime};
use tl_graph::{Schema, SqlSpec};

mod aligned;
mod batches;
mod input;
mod ordered;
mod ordinal;
mod provenance;
mod replay;

pub(crate) use aligned::Aligned;
pub use batches::Batches;
pub(crate) use batches::execution_error;
pub(crate) use input::{Input, Pruned, Reader, Table};
pub(crate) use ordered::execute;
pub(crate) use ordinal::POSITION;
use provenance::Virtuals;

/// Reuse the pre-warmed execution state and memory pool. Per-query tables
/// live only in the bound plan and never enter a shared catalog.
#[derive(Clone)]
pub struct DataFusion {
    context: SessionContext,
    provenance: Map<String, Arc<RowProvenance>>,
    partitions: Option<incremental::Policy>,
    /// Outputs of key partitions, for every operation that runs on a clone.
    index: incremental::Index,
}

impl DataFusion {
    /// Share the operator memory budget across concurrent queries. The caller
    /// budgets source and destination batches separately. No implicit disk I/O.
    pub fn new(memory_bytes: usize, partitions: usize) -> Result<Self> {
        Self::with_spill(memory_bytes, partitions, 0)
    }

    /// Share a disk budget across spillable operators and limit the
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
        Ok(Self {
            context: SessionContext::new_with_state(state),
            provenance: Map::new(),
            partitions: None,
            index: Default::default(),
        })
    }

    /// Render the virtual system columns of the named pipeline inputs, such as
    /// `$in0`, from this evidence.
    pub fn with_provenance(mut self, evidence: Map<String, impl Into<Arc<RowProvenance>>>) -> Self {
        self.provenance = evidence.into_iter().map(|(input, proof)| (input, proof.into())).collect();
        self
    }

    /// The shared session, for plan-shape proofs over empty inputs.
    pub(crate) fn state(&self) -> SessionState {
        self.context.state()
    }

    /// The same session and memory pool with at most `bytes` of merge
    /// headroom per spilling sort, for many small plans sharing one pool.
    pub(crate) fn with_sort_headroom(&self, bytes: usize) -> Self {
        let mut state = self.context.state();
        let execution = &mut state.config_mut().options_mut().execution;
        execution.sort_spill_reservation_bytes = execution.sort_spill_reservation_bytes.min(bytes);
        Self { context: SessionContext::new_with_state(state), ..self.clone() }
    }

    /// Reuse key partitions within `scope`, which identifies the store and
    /// operation. `reused` counts the rows served from them.
    pub fn with_key_partitions(
        mut self,
        scope: Hash,
        reused: Arc<AtomicU64>,
        disk: Option<PartitionCache>,
    ) -> Self {
        self.partitions = Some(incremental::Policy { scope, reused, index: self.index.clone(), disk });
        self
    }

    fn execute(&self, request: PreparedQuery, tables: Tables<'_>, mode: types::Mode) -> Result<Batches> {
        let pipeline = !matches!(mode, types::Mode::Native);
        let state = self.context.state();
        let Planned { plan, schema, optimized } =
            untagged::planned(&state, request, &tables, |plan| match mode {
                types::Mode::Decisions => rewrite::decisions(plan),
                _ => Ok(plan),
            })?;
        let mut schema = blobs::result(&plan, schema);
        if pipeline {
            schema = types::output(&schema, &mode)?;
        }
        let result = schema.clone();
        // Keep even physical execution lazy. No reader is opened until the
        // first poll, and no background drain is needed to cancel a query.
        let running = stream::once(async move {
            let physical = state.query_planner().create_physical_plan(&optimized, &state).await?;
            ordered::execute(physical, state.task_ctx(), state.config().target_partitions())
        })
        .try_flatten()
        .map_err(execution_error)
        .map(move |item| item.and_then(|batch| types::rebind(batch, &result, &mode)));
        Ok(Batches::new(schema, running))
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
    /// determined the caller's table selection.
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
        read: impl Fn(Scan<'_>, Option<&Prune>) -> B + Send + Sync + 'static,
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
        let widen = blobs::widen(&self.context, &request, &inputs)?;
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
            && let Some(keys) = incremental::keys(spec)?
        {
            let inputs = inputs.into_iter().map(|(fields, s)| (fields.into(), s.boxed())).collect();
            return incremental::view(self, spec, policy.clone(), keys, inputs);
        }
        if let Some(policy) = &self.partitions
            && incremental::broadcast(spec)?
        {
            let inputs = inputs.into_iter().map(|(fields, s)| (fields.into(), s.boxed())).collect();
            return incremental::broadcast_view(self, spec, policy.clone(), inputs);
        }
        self.pipeline(spec, inputs, types::Mode::View)
    }
}

impl DataFusion {
    /// Evaluate decisions over one projected target stream. Subqueries of its
    /// predicates read only `tables`, through `read`.
    pub fn predicate<B>(
        &self,
        query: &str,
        fields: Schema,
        frames: BoxStream<'static, Result<RecordBatch>>,
        tables: Map<String, (Hash, InputSchema)>,
        read: impl Fn(Scan<'_>) -> B + Send + Sync + 'static,
    ) -> Result<Batches>
    where
        B: Stream<Item = Result<RecordBatch>> + Send + 'static,
    {
        let read: Pruned = Arc::new(move |scan, _| read(scan).boxed());
        let target = InputSchema::from(fields);
        let request = bind::view(query)?;
        let target_name = TableReference::bare("$in0");
        let sources: Vec<_> = tables
            .iter()
            .map(|(name, (root, fields))| (TableReference::bare(name.as_str()), root, fields))
            .collect();
        let inputs: Vec<_> = std::iter::once((target_name.clone(), &target))
            .chain(sources.iter().map(|(name, _, fields)| (name.clone(), *fields)))
            .collect();
        let widen = blobs::widen(&self.context, &request, &inputs)?;
        let mut tables: Map<TableReference, Arc<dyn TableProvider>> = Map::new();
        for (name, root, fields) in sources {
            let table = Table::stored(root, fields, read.clone(), &widen.table(&name, fields))?;
            tables.insert(name, Arc::new(table));
        }
        let columns = widen.table(&target_name, &target);
        tables.insert(target_name, Arc::new(Table::pipeline(target, None, frames, &columns)?));
        self.execute(request, Tables::Ready(tables), types::Mode::Decisions)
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
        let name = ordinal::private_name(ordinal::POSITION, &spec.query, &fields.fields);
        let stream = ordinal::number(&mut fields, stream, &name, i64::try_from(first).map_err(runtime)?);
        self.pipeline(spec, vec![(fields, stream)], types::Mode::Filtered(name))
    }

    pub(crate) fn pipeline(
        &self,
        spec: &SqlSpec,
        inputs: Vec<(impl Into<InputSchema>, impl Stream<Item = Result<RecordBatch>> + Send + 'static)>,
        mode: types::Mode,
    ) -> Result<Batches> {
        if inputs.len() != spec.columns.len() {
            return Err(invalid("wrong SQL pipeline input count"));
        }
        let mut request = bind::view(&spec.query)?;
        if let types::Mode::Filtered(name) = &mode {
            ordinal::project(&mut request.statement, name)?;
        }
        let mut bound = Vec::with_capacity(inputs.len());
        for (i, (fields, stream)) in inputs.into_iter().enumerate() {
            let slot = TableReference::bare(format!("$in{i}"));
            let mut fields = fields.into();
            let proof = self.provenance.get(slot.table()).cloned();
            let virtuals = proof.map(|proof| Virtuals::declare(proof, &mut fields)).transpose()?;
            bound.push((slot, fields, virtuals, stream.boxed()));
        }
        let names: Vec<_> = bound.iter().map(|(slot, fields, ..)| (slot.clone(), fields)).collect();
        let widen = blobs::widen(&self.context, &request, &names)?;
        let mut tables: Map<TableReference, Arc<dyn TableProvider>> = Map::new();
        for (slot, fields, virtuals, stream) in bound {
            let columns = widen.table(&slot, &fields);
            let table = Table::pipeline(fields, virtuals, stream, &columns)?;
            tables.insert(slot, Arc::new(table));
        }
        self.execute(request, Tables::Ready(tables), mode)
    }
}

#[cfg(test)]
mod tests;
