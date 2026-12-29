//! Replay complete key partitions only when both ordered projected inputs
//! are identical. A move changes the old and new partitions. Re-evaluating
//! the original DataFusion plan per touched partition preserves duplicate
//! matches, left-join transitions, HAVING and distinct aggregates.
use crate::{Batches, DataFusion, InputSchema, exec::Input, schema::types};
use arrow_array::RecordBatch;
use datafusion::arrow::{compute::concat_batches, datatypes::Schema as ArrowSchema};
use futures::{StreamExt, TryStreamExt, stream};
use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering},
};
use tl_core::{Error, Hash, Map, Result, runtime};
use tl_graph::{Schema, SqlSpec, TypeSpec};
mod broadcast;
mod buckets;
mod fingerprint;
mod lru;
pub(crate) use broadcast::{candidate as broadcast, view as broadcast_view};
mod keys;
mod nway;
mod outer;
mod reusable;
mod semi;
mod sorted;
mod splitter;
mod streamed;
use keys::Keys;
pub(crate) use keys::{Local, equality, position};
pub(crate) use lru::Index;

pub(crate) fn keys(spec: &SqlSpec) -> Result<Option<Keys>> {
    keys::parse(spec)
}

/// A closed range of this leading key has no dependencies outside its
/// range. The owner must establish disjoint ordered coverage separately.
pub fn ordered_keys(node: &tl_graph::OpNode) -> Result<Option<(Vec<usize>, bool)>> {
    let tl_graph::OpKind::Sql(spec) = &node.kind else { return Ok(None) };
    Ok(keys(spec)?.map(|k| (k.columns, k.descending)))
}

type Sources = Vec<(InputSchema, Input)>;
type Pages = Vec<RecordBatch>;
pub type PartitionCache =
    Arc<dyn Fn(Hash, Option<Pages>) -> futures::future::BoxFuture<'static, Option<Pages>> + Send + Sync>;

#[derive(Clone)]
pub(crate) struct Policy {
    pub scope: Hash,
    pub reused: Arc<AtomicU64>,
    pub index: Index,
    pub disk: Option<PartitionCache>,
}

impl Policy {
    async fn recall(&self, key: &Hash) -> Option<Pages> {
        let cached = self.index.lock().get(key);
        match (cached, &self.disk) {
            (None, Some(disk)) => disk(key.clone(), None).await,
            (cached, _) => cached,
        }
    }

    /// `pages` is the complete output of the partition proved by `key`.
    async fn remember(&self, key: Hash, pages: Pages) {
        if let Some(disk) = &self.disk {
            disk(key.clone(), Some(pages.clone())).await;
        }
        self.index.lock().insert(key, pages);
    }

    /// Identify the query over inputs of these types. The output type covers
    /// what the statement alone leaves open, such as a changed function.
    fn query(&self, domain: &str, spec: &SqlSpec, fields: &[Schema], output: &ArrowSchema) -> Result<Hash> {
        let types = serde_json::to_vec(&(fields, types::fields(output)?)).map_err(runtime)?;
        Ok(tl_core::digest(domain, [self.scope.as_bytes(), spec.query.as_bytes(), &types]))
    }
}

// Inputs up to INPUT are split in memory into at most KEYS ranges. Larger
// inputs stream through `streamed`, bounded by the SQL memory pool and the
// spill budget. OUTPUT bounds only the in-process reuse index and
// the dense path's pending outputs; the worker disk cache holds the rest.
const INPUT: usize = 4 << 20;
const OUTPUT: usize = 8 << 20;
const KEYS: usize = 64;

#[derive(Default)]
struct Cache {
    entries: Map<Hash, Vec<RecordBatch>>,
    weight: usize,
}

/// What a buffered page takes, with the keys and indexes that split it.
fn weigh(page: &RecordBatch) -> usize {
    let rows = page.num_rows().saturating_mul(buckets::ROW);
    page.get_array_memory_size().saturating_add(rows).saturating_add(128)
}

/// Leading keys need a total order that `buckets` can range-split.
fn key_type(ty: &TypeSpec) -> bool {
    matches!(ty, TypeSpec::Int | TypeSpec::Bool | TypeSpec::Bytes | TypeSpec::Str | TypeSpec::Timestamp)
}

/// Non-key columns only travel with their row, so any plain value works.
/// Blob handles and tensors keep their dedicated paths.
fn carried(ty: &TypeSpec) -> bool {
    use TypeSpec::*;
    match ty {
        Nullable(t) | List(t) => carried(t),
        Record(_, fields) => fields.iter().all(|f| carried(&f.ty)),
        Float => true,
        ty => key_type(ty),
    }
}

/// Pages of workers and literals lack the nested metadata of a declared type.
/// Pages of one input are joined and sorted here, so all get that type first.
/// A fallback chains drained inputs behind their pages and polls them again,
/// which only a fused stream allows.
fn typed(inputs: Sources) -> Result<Sources> {
    let typed = inputs.into_iter().map(|(fields, pages)| {
        let schema = types::bound(&fields)?;
        let pages = pages
            .map(move |page| page.and_then(|page| types::rebind(page, &schema, &types::Mode::Native)))
            .fuse()
            .boxed();
        Ok((fields, pages))
    });
    typed.collect()
}

pub(crate) fn view(
    engine: &DataFusion,
    spec: &SqlSpec,
    policy: Policy,
    keys: Keys,
    inputs: Sources,
) -> Result<Batches> {
    let mut shared = None;
    if inputs.len() != keys.columns.len()
        || inputs.iter().zip(&keys.columns).any(|((fields, _), &k)| {
            let Some(field) = fields.fields.get(k) else { return true };
            let ty = match &field.ty {
                TypeSpec::Nullable(inner) if keys.nulls_first.is_some() => inner.as_ref(),
                TypeSpec::Nullable(_) => return true,
                ty => ty,
            };
            !key_type(ty)
                || shared.replace(ty.clone()).is_some_and(|prior| &prior != ty)
                || fields.fields.len() > 64
                || fields.fields.iter().any(|f| !carried(&f.ty))
        })
    {
        return engine.pipeline(spec, inputs, types::Mode::View);
    }
    let inputs = typed(inputs)?;
    let fields = inputs.iter().map(|(f, _)| f.fields.clone()).collect::<Vec<_>>();
    let empty = fields.iter().cloned().map(|s| (s, stream::empty::<Result<RecordBatch>>())).collect();
    let schema = engine.pipeline(spec, empty, types::Mode::View)?.schema().clone();
    let scope = policy.query("sql-key-query-v3", spec, &fields, &schema)?;
    let engine = engine.clone();
    let spec = spec.clone();
    let run = stream::once(async move {
        let mut inputs = inputs;
        let mut batches = vec![Vec::new(); inputs.len()];
        let mut budget = INPUT;
        for i in 0..inputs.len() {
            while let Some(page) = inputs[i].1.try_next().await? {
                let size = weigh(&page);
                batches[i].push(page);
                if size > budget || batches[i].len() > 128 {
                    // Larger inputs sort and cut key ranges as they stream.
                    if streamed::eligible(&engine) {
                        return streamed::open(engine, spec, scope, policy, &keys, fields, inputs, batches);
                    }
                    return complete(&engine, &spec, inputs, batches);
                }
                budget -= size;
            }
        }
        let dense = fields
            .iter()
            .zip(batches)
            .map(|(schema, pages)| concat_batches(&crate::arrow_schema(schema)?, &pages).map_err(runtime))
            .collect::<Result<Vec<_>>>()?;
        let parts = buckets::split(&dense, &keys, KEYS)?;
        let run = Runner {
            engine,
            spec,
            scope,
            policy,
            fields,
            dense,
            parts: parts.into_iter(),
            current: None,
            pending: Cache::default(),
        };
        Ok(stream::try_unfold(run, Runner::next).boxed())
    })
    .try_flatten();
    Ok(Batches::new(schema, run))
}

fn complete(
    engine: &DataFusion,
    spec: &SqlSpec,
    inputs: Sources,
    prefixes: Vec<Vec<RecordBatch>>,
) -> Result<Input> {
    let sources = inputs
        .into_iter()
        .zip(prefixes)
        .map(|((schema, tail), prefix)| (schema, stream::iter(prefix.into_iter().map(Ok)).chain(tail)))
        .collect();
    Ok(engine.pipeline(spec, sources, types::Mode::View)?.boxed())
}

struct Runner {
    engine: DataFusion,
    spec: SqlSpec,
    scope: Hash,
    policy: Policy,
    fields: Vec<Schema>,
    dense: Vec<RecordBatch>,
    parts: std::vec::IntoIter<buckets::Partition>,
    current: Option<(Input, Option<Hash>)>,
    pending: Cache,
}

impl Runner {
    async fn next(mut self) -> Result<Option<(RecordBatch, Self)>> {
        loop {
            if let Some((stream, key)) = &mut self.current {
                if let Some(page) = stream.try_next().await? {
                    if let Some(proof) = key {
                        let size = page.get_array_memory_size().saturating_add(1024);
                        self.pending.weight = self.pending.weight.saturating_add(size);
                        if self.pending.weight <= OUTPUT {
                            self.pending.entries.get_mut(proof).ok_or(Error::PlanStale)?.push(page.clone());
                        } else {
                            // Nothing of this query is kept, so hold no page of it.
                            self.pending.entries.clear();
                            *key = None;
                        }
                    }
                    return Ok(Some((page, self)));
                }
                self.current = None;
            }
            let Some(part) = self.parts.next() else {
                // Commit only on EOF of the entire query. A failed operation
                // or dropped receiver never publishes an incomplete prefix.
                for (key, pages) in self.pending.entries {
                    self.policy.remember(key, pages).await;
                }
                return Ok(None);
            };
            let (key, sources) = part.bind(&self.scope, &self.fields, &self.dense)?;
            let cached = self.policy.recall(&key).await;
            self.current = Some(if let Some(pages) = cached {
                self.policy
                    .reused
                    .fetch_add(pages.iter().map(|p| p.num_rows() as u64).sum(), Ordering::Relaxed);
                (stream::iter(pages.into_iter().map(Ok)).boxed(), None)
            } else {
                let output = self.engine.pipeline(&self.spec, sources, types::Mode::View)?;
                let kept = self.pending.weight <= OUTPUT;
                if kept {
                    self.pending.entries.insert(key.clone(), Vec::new());
                }
                (output.boxed(), kept.then_some(key))
            });
        }
    }
}

#[cfg(test)]
mod tests;
