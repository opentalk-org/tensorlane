//! Each argument has its own cursor. Only fields of the same record advance
//! together. A worker can consume the second argument before the first.
use crate::{Projection, Streams, Task, groups};
use arrow_array::RecordBatch;
use arrow_schema::{DataType, Field, Schema};
use futures_util::{
    StreamExt,
    stream::{self, BoxStream},
};
use std::sync::Arc;
use tl_core::{Map, Result, Set, invalid, runtime};
use tl_graph::{Arg, CallSpec, Delivery, SlotKey};
use tl_work::WorkVolume;

struct Cursor {
    pages: BoxStream<'static, Result<RecordBatch>>,
    schema: Arc<Schema>,
    remaining: Option<u64>,
}

#[derive(Default)]
pub struct Cursors(Map<SlotKey, Cursor>);

impl Cursors {
    pub(super) fn insert(
        &mut self,
        batches: &mut Map<SlotKey, RecordBatch>,
        slot: &SlotKey,
        names: Vec<SlotKey>,
        pages: BoxStream<'static, Result<RecordBatch>>,
        remaining: Option<u64>,
    ) {
        // An initial zero-length projection lets Python start with any
        // argument. In particular it need not wait for A before pulling B.
        let mut fields = Vec::new();
        for name in names {
            let field = Field::new(&name, DataType::Null, true);
            fields.push(field.clone());
            let empty = RecordBatch::new_empty(Arc::new(Schema::new(vec![field])));
            batches.insert(name, empty);
        }
        let schema = Arc::new(Schema::new(fields));
        self.0.insert(slot.clone(), Cursor { pages, schema, remaining });
    }

    pub fn slots(&self) -> impl ExactSizeIterator<Item = &SlotKey> {
        self.0.keys()
    }

    /// An empty final page acknowledges EOF. A second request is invalid.
    pub async fn pull(&mut self, slot: &str) -> Result<(RecordBatch, bool)> {
        let cursor = self.0.get_mut(slot).ok_or_else(|| invalid("inactive iterator slot"))?;
        let batch = cursor.pages.next().await.transpose()?;
        let more = batch.is_some();
        let batch = batch.unwrap_or_else(|| RecordBatch::new_empty(cursor.schema.clone()));
        if let Some(left) = &mut cursor.remaining {
            *left = left.checked_sub(batch.num_rows() as u64).ok_or_else(|| invalid("long iterator"))?;
            if !more && *left != 0 {
                return Err(invalid("incomplete iterator"));
            }
        }
        if more {
            cursor.schema = batch.schema();
        } else {
            self.0.remove(slot);
        }
        Ok((batch, more))
    }
}

pub(super) fn iterators(call: &CallSpec) -> impl Iterator<Item = (&SlotKey, &SlotKey, Vec<SlotKey>)> {
    call.args.iter().filter_map(|(slot, arg)| {
        let Arg::Input { delivery: Delivery::Iterator, domain, value } = arg else { return None };
        let names = match value {
            tl_graph::Projection::Slot(name) => vec![name.clone()],
            tl_graph::Projection::Record(_, fields) => fields.values().cloned().collect(),
        };
        Some((slot, domain, names))
    })
}

pub(super) fn batch(fields: Vec<RecordBatch>) -> Result<RecordBatch> {
    let schema = Schema::new(fields.iter().map(|b| b.schema_ref().fields[0].clone()).collect::<Vec<_>>());
    let columns = fields.into_iter().map(|b| b.column(0).clone()).collect();
    RecordBatch::try_new(Arc::new(schema), columns).map_err(runtime)
}

pub(super) async fn open(
    task: Task<'_>,
    inputs: &impl Streams,
    call: &CallSpec,
) -> Result<(Map<SlotKey, RecordBatch>, Cursors)> {
    let live = matches!(task.stage.volume, WorkVolume::Dynamic { .. });
    let args = iterators(call).collect::<Vec<_>>();
    let mut lazy = Set::new();
    for (_, _, names) in &args {
        lazy.extend(names.iter().cloned());
    }
    if live {
        lazy.extend(call.participants().cloned());
    }
    let names = task.operation.inputs.keys().filter(|slot| !lazy.contains(*slot));
    let mut batches = groups::read(task, inputs, names).await?;
    if live {
        // List arguments are read through EOF. Recover the length once
        // per domain from its projected data, including a zero-row list.
        for arg in call.args.values() {
            let Arg::Input { domain, delivery: Delivery::List, value } = arg else { continue };
            let name = match value {
                tl_graph::Projection::Slot(name) => name,
                tl_graph::Projection::Record(_, fields) => {
                    fields.values().next().ok_or_else(|| invalid("empty list projection"))?
                }
            };
            let n = batches.get(name).ok_or_else(|| invalid("missing list projection"))?.num_rows();
            if !batches.contains_key(domain) {
                let opts = arrow_array::RecordBatchOptions::new().with_row_count(Some(n));
                let length = RecordBatch::try_new_with_options(Arc::new(Schema::empty()), vec![], &opts)
                    .map_err(runtime)?;
                batches.insert(domain.clone(), length);
            }
        }
    }
    let mut cursors = Cursors::default();
    for (slot, domain, names) in args {
        let remaining = if live { None } else { Some(groups::rows(&batches, domain)? as u64) };
        let unit = task.units.first().ok_or_else(|| invalid("missing iterator unit"))?;
        let projection = Projection::open(task, inputs, unit, &names).await?;
        let pages = stream::try_unfold(projection, |mut projection| async move {
            let Some(fields) = projection.next().await? else { return Ok(None) };
            Ok(Some((batch(fields)?, projection)))
        })
        .boxed();
        cursors.insert(&mut batches, slot, names, pages, remaining);
    }
    Ok((batches, cursors))
}
