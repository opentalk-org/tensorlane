//! Key partitions of inputs too large to buffer. Each side streams through
//! an external sort, so memory stays within the assignment's SQL pool and
//! spill within its disk budget. Content-defined cuts between distinct keys
//! depend only on the keys themselves and the size of the key just before
//! them, so an edit re-keys only the partitions holding the edited keys and
//! at most a neighbour. A partition is proved by its exact bytes, as in the
//! dense path, and its output is cached once that partition completes.
use super::{
    DataFusion, INDEX, Input, Pages, Policy, Sources,
    keys::Keys,
    reusable::Prepared,
    sorted::{Cursor, Order, Value},
    splitter::{MAX, Part, Side, Splitter, prove},
    types,
};
use arrow_array::RecordBatch;
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryLimit, MemoryReservation};
use futures::{StreamExt, TryStreamExt, lock::Mutex, stream};
use std::sync::{Arc, atomic::Ordering};
use tl_core::{Hash, Result};
use tl_graph::{Schema, SqlSpec};

/// The largest output copied for reuse, matching the worker disk cache entry.
const ENTRY: usize = 1 << 20;
/// The smallest pool that holds back headroom for buffers and partition plans
/// while leaving enough memory for the external sorts.
const MIN_POOL: usize = 8 * MAX;

/// Streamed key partitions require a spill-enabled lease so external sorts
/// stay within the assignment's memory pool and disk budget.
pub(super) fn eligible(engine: &DataFusion) -> bool {
    engine.state().runtime_env().disk_manager.tmp_files_enabled()
}

pub(super) async fn recall(policy: &Policy, key: &Hash) -> Option<Pages> {
    let cached = INDEX.lock().unwrap().get(key);
    match (cached, &policy.disk) {
        (None, Some(disk)) => disk(key.clone(), None).await,
        (cached, _) => cached,
    }
}

/// `pages` is the complete output of the partition proved by `key`.
async fn remember(policy: &Policy, key: Hash, pages: Pages) {
    if let Some(disk) = &policy.disk {
        disk(key.clone(), Some(pages.clone())).await;
    }
    INDEX.lock().unwrap().insert(key, pages);
}

struct Current {
    output: Input,
    hot: Option<Value>,
    // Present while the partition's output is still being copied for reuse.
    key: Option<Hash>,
    pages: Pages,
    bytes: usize,
}

pub(super) struct Streamed {
    engine: DataFusion,
    spec: SqlSpec,
    scope: Hash,
    policy: Policy,
    fields: Vec<Schema>,
    splitter: Splitter,
    prepared: Option<Option<Prepared>>,
    current: Option<Current>,
    reservation: MemoryReservation,
    // Held while the input sorts consume their inputs, so they leave room
    // for the buffered partition, cached output and partition plan.
    headroom: Option<MemoryReservation>,
}

/// Continue the key-partitioned evaluation after `prefixes` overflowed the
/// dense budget. The prefixes rejoin their streams before sorting.
#[allow(clippy::too_many_arguments)]
pub(super) fn open(
    engine: DataFusion,
    spec: SqlSpec,
    scope: Hash,
    policy: Policy,
    keys: &Keys,
    fields: Vec<Schema>,
    inputs: Sources,
    prefixes: Vec<Pages>,
) -> Result<Input> {
    // Before any input is read: a pool too small for the sorts, a buffered
    // partition and its plan keeps the plain plan.
    let pool = engine.state().runtime_env().memory_pool.clone();
    let MemoryLimit::Finite(limit) = pool.memory_limit() else {
        return super::complete(&engine, &spec, inputs, prefixes);
    };
    let headroom = MemoryConsumer::new("tl-sql key partition headroom").register(&pool);
    if limit < MIN_POOL || headroom.try_grow((2 * MAX).min(limit / 2)).is_err() {
        return super::complete(&engine, &spec, inputs, prefixes);
    }
    // DataFusion reserves merge headroom per spilling sort, 10 MiB by
    // default. The input sorts and every partition plan share the pool, so
    // a small pool would be exhausted by that headroom alone.
    let engine = engine.with_sort_headroom(limit / 16);
    let state = engine.state();
    let order =
        Order { descending: keys.descending, nulls_first: keys.nulls_first.unwrap_or(keys.descending) };
    let mut sides = Vec::new();
    for (((_, tail), prefix), (schema, &key)) in
        inputs.into_iter().zip(prefixes).zip(fields.iter().zip(&keys.columns))
    {
        let schema = crate::arrow_schema(schema)?;
        let input = stream::iter(prefix.into_iter().map(Ok)).chain(tail).boxed();
        sides.push(Arc::new(Mutex::new(Cursor::open(&state, schema, input, key, order)?)));
    }
    let splitter = Splitter::new(sides, order, MemoryConsumer::new("tl-sql key partitions").register(&pool));
    let reservation = MemoryConsumer::new("tl-sql key partition output").register(&pool);
    let run = Streamed {
        engine,
        spec,
        scope,
        policy,
        fields,
        splitter,
        prepared: None,
        current: None,
        reservation,
        headroom: Some(headroom),
    };
    Ok(stream::try_unfold(run, Streamed::next).boxed())
}

impl Streamed {
    async fn eval(&mut self, inputs: Vec<Input>) -> Result<Input> {
        if self.prepared.is_none() {
            self.prepared = Some(Prepared::compile(&self.engine, &self.spec, &self.fields).await?);
        }
        if let Some(plan) = self.prepared.as_ref().and_then(Option::as_ref) {
            return plan.run(inputs).await;
        }
        let sources: Sources = self.fields.iter().cloned().map(Into::into).zip(inputs).collect();
        Ok(self.engine.pipeline(&self.spec, sources, types::Mode::View)?.boxed())
    }

    async fn next(mut self) -> Result<Option<(RecordBatch, Self)>> {
        loop {
            if let Some(current) = &mut self.current {
                if let Some(page) = current.output.try_next().await? {
                    if current.key.is_some() {
                        let size = page.get_array_memory_size();
                        current.bytes += size;
                        if current.bytes > ENTRY || self.reservation.try_grow(size).is_err() {
                            // Too large to reuse. Evaluation continues uncached.
                            current.key = None;
                            current.pages.clear();
                            self.reservation.free();
                        } else {
                            current.pages.push(page.clone());
                        }
                    }
                    return Ok(Some((page, self)));
                }
                let done = self.current.take().ok_or(tl_core::Error::PlanStale)?;
                if let Some(key) = done.key {
                    // This partition's plan reached EOF: the output is
                    // complete for exactly the proved input.
                    remember(&self.policy, key, done.pages).await;
                    self.reservation.free();
                }
                if let Some(value) = done.hot {
                    self.splitter.skip(&value).await?;
                }
            }
            let Some(part) = self.splitter.next().await? else { return Ok(None) };
            // The first cut has drained every input into its sort.
            self.headroom = None;
            self.current = Some(match part {
                Part::Dense(pages) => {
                    let (key, inputs) = prove(&self.scope, &self.fields, pages)?;
                    if let Some(pages) = recall(&self.policy, &key).await {
                        let rows = pages.iter().map(|p| p.num_rows() as u64).sum();
                        self.policy.reused.fetch_add(rows, Ordering::Relaxed);
                        self.current(stream::iter(pages.into_iter().map(Ok)).boxed(), None, None)
                    } else {
                        let output = self.eval(inputs).await?;
                        self.current(output, None, Some(key))
                    }
                }
                Part::Hot(value, prefixes) => {
                    let inputs: Vec<Input> = prefixes
                        .into_iter()
                        .zip(&self.splitter.sides)
                        .map(|(prefix, side)| {
                            let rest = rest(side.clone(), value.clone());
                            stream::iter(prefix.into_iter().map(Ok)).chain(rest).boxed()
                        })
                        .collect();
                    let output = self.eval(inputs).await?;
                    self.current(output, Some(value), None)
                }
            });
        }
    }

    fn current(&self, output: Input, hot: Option<Value>, key: Option<Hash>) -> Current {
        Current { output, hot, key, pages: Vec::new(), bytes: 0 }
    }
}

/// The unread rows of one key on one side, pulled only as the plan reads.
fn rest(side: Side, value: Value) -> Input {
    stream::try_unfold((side, value), |(side, value)| async move {
        let run = side.lock().await.next_run(&value).await?;
        Ok(run.map(|(page, start, len, _, _)| (page.slice(start, len), (side, value))))
    })
    .boxed()
}

#[cfg(test)]
#[path = "../../tests/streamed/mod.rs"]
mod tests;
