//! The assigned inputs of one stage, as the driver of `tl-exec` asks for them.
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use arrow_array::RecordBatch;
use tl_columns::{concat_pages, literal_pages};
use tl_core::{Map, Result, digest, invalid};
use tl_exec::{Destination, Join, Lag, PortReceipt, Read, Streams, UnitRef, ValueIndex};
use tl_graph::{Delivery, InputSpec, OpKind, OpNode, Schema, SlotKey};
use tl_run::ArtifactId;
use tl_types::{TargetKey, WorkUnit, WorkVolume};
use tokio::sync::{Mutex, mpsc};

use super::Host;
use super::budget::Share;
use super::lag::{LagSpace, SpoolLag};
use super::lanes::{Fan, Lane, Part, Selection, Slots, slot_page};
use super::source::{self, Pages, Prefetched};
use super::values::StoredValues;
use crate::fusion::Upstream;
use crate::stage::{InputSource, InputTable, StageSpec, parents};
use futures_util::{StreamExt, TryStreamExt, stream};

/// How a slot gets its pages.
enum Route {
    Lane(Arc<Lane>),
    Fan(Arc<Fan>),
    /// A scan of its own.
    Alone,
}

pub(super) struct Inputs<'a> {
    host: &'a Host,
    unit: &'a WorkUnit,
    op: &'a OpNode,
    tables: &'a Map<TargetKey, InputTable>,
    routes: Map<SlotKey, Route>,
    prefetched: Option<Prefetched>,
    /// Pages of all calls that wait for slower arguments. Opened by the first call that could need it.
    lag: OnceLock<Arc<LagSpace>>,
    /// The part of the reservation for each group of waiting pages.
    waiting: Share,
    delivery: &'a Map<String, Vec<u32>>,
    values: Option<StoredValues>,
    literal: Mutex<Vec<RecordBatch>>,
    started: Instant,
}

/// Slots with this name advance together, page by page.
fn lane<'a>(op: &OpNode, slot: &'a str) -> Option<&'a str> {
    match &op.kind {
        OpKind::Sql(_) | OpKind::Union => Some(slot.split_once('.').map_or(slot, |(root, _)| root)),
        OpKind::Compute { .. } if op.stream_driver().is_some() && !op.side_slot(slot) => Some("row"),
        _ => None,
    }
}

/// Whether a query reads the identity of the rows of this input.
fn is_identified(op: &OpNode, slot: &str) -> bool {
    matches!(&op.kind, OpKind::Sql(spec) if spec.system_inputs.contains(slot))
}

/// The columns that `slots` need, without repeats, and where each slot finds its own.
fn columns(op: &OpNode, slots: &[&SlotKey]) -> (Vec<usize>, Slots) {
    let mut columns: Vec<_> = slots.iter().filter_map(|slot| op.inputs[*slot].column).collect();
    columns.sort_unstable();
    columns.dedup();
    let place = |slot: &&SlotKey| {
        let part = match op.inputs[*slot].column.and_then(|column| columns.binary_search(&column).ok()) {
            Some(column) => Part::Column(column),
            None if is_identified(op, slot) => Part::Identity(columns.len()),
            None => Part::Count,
        };
        ((*slot).clone(), part)
    };
    let slots = slots.iter().map(place).collect();
    (columns, slots)
}

/// Columns of the table in `WorkUnit::inputs` that the stage reads, to fetch them before it starts.
pub(super) fn extent_columns(spec: &StageSpec) -> Option<(usize, Vec<usize>)> {
    let op = &spec.operation;
    let is_extents = |table: &InputTable| matches!(table.source, InputSource::Extents { .. });
    let (target, table) = spec.inputs.iter().find(|(_, table)| is_extents(table))?;
    let slots: Vec<_> =
        op.value_slots().filter(|slot| TargetKey::from(op.inputs[*slot].target()) == *target).collect();
    let (columns, _) = columns(op, &slots);
    Some((table.schema.len(), source::stored_columns(&columns).to_vec()))
}

/// Positions of the wanted rows in what is read of a table. `selection` counts the driving rows.
fn positions(table: Option<&InputTable>, selection: Option<&Arc<[u64]>>) -> Result<Option<Arc<[u64]>>> {
    let picked = table.and_then(|table| Some((table.picked.as_ref()?, table.first_row()?)));
    let Some((picked, first)) = picked else { return Ok(selection.cloned()) };
    let rows = picked.iter().cloned().flatten().map(|row| row.checked_sub(first));
    let mut rows = rows.collect::<Option<Vec<_>>>();
    if let Some(selection) = selection {
        rows = rows.and_then(|rows| selection.iter().map(|row| rows.get(*row as usize).copied()).collect());
    }
    rows.map(|rows| Some(rows.into())).ok_or_else(|| invalid("a picked row lies outside of the input"))
}

/// The part of a table that a sample of its latest row needs. An empty table stays as it is, and fails the call.
fn latest(table: &InputTable) -> InputTable {
    let mut last = table.clone();
    if let InputSource::Table { root, rows, .. } = &mut last.source {
        let end = rows.as_ref().map_or(root.rows, |rows| rows.end);
        let start = rows.as_ref().map_or(0, |rows| rows.start);
        *rows = Some(end.saturating_sub(1).max(start)..end);
    }
    last
}

/// What a stage reads apart from its own tables.
pub(super) struct Given {
    pub upstream: Option<Upstream>,
    pub prefetched: Option<Prefetched>,
    /// Driving rows to compute, if the driver does not select them itself.
    pub selection: Option<Arc<[u64]>>,
    /// Results of single values, if the stage reuses them.
    pub values: Option<StoredValues>,
    /// Room for pages that wait for slower arguments.
    pub waiting: Share,
}

impl<'a> Inputs<'a> {
    pub async fn new(host: &'a Host, unit: &'a WorkUnit, spec: &'a StageSpec, given: Given) -> Result<Self> {
        let op = &*spec.operation;
        let Given { mut upstream, prefetched, selection, values, waiting } = given;
        let mut inputs = Self {
            host,
            unit,
            op,
            tables: &spec.inputs,
            routes: Map::new(),
            prefetched,
            lag: OnceLock::new(),
            waiting,
            delivery: &spec.delivery,
            values,
            literal: Mutex::default(),
            started: Instant::now(),
        };
        let live = matches!(spec.work.volume, WorkVolume::Dynamic { .. });
        let mut lanes: Map<(TargetKey, &str), Vec<&SlotKey>> = Map::new();
        let mut fans: Map<&TargetKey, Vec<&SlotKey>> = Map::new();
        for slot in op.value_slots() {
            let target = TargetKey::from(op.inputs[slot].target());
            if let Some(lane) = lane(op, slot) {
                lanes.entry((target, lane)).or_default().push(slot);
                continue;
            }
            let shared = spec.inputs.get_key_value(&target);
            let shared = shared.filter(|(_, table)| matches!(table.source, InputSource::Shuffle { .. }));
            // The driver counts the rows of live domains itself and never reads these slots.
            let counted =
                live && spec.call().is_some_and(|call| call.participants().any(|name| name == slot));
            match shared {
                Some((target, _)) if !counted => fans.entry(target).or_default().push(slot),
                _ => drop(inputs.routes.insert(slot.clone(), Route::Alone)),
            }
        }
        for ((target, _), slots) in lanes {
            let (columns, slots) = columns(op, &slots);
            let names: Vec<_> = slots.iter().map(|(slot, _)| slot.clone()).collect();
            let identified = slots.iter().any(|(_, part)| matches!(part, Part::Identity(_)));
            let pages = match (spec.inputs.get(&target), upstream.take()) {
                (Some(table), rest) => {
                    upstream = rest;
                    inputs.table(table, columns, identified).await?
                }
                (None, Some(_)) if identified => {
                    return Err(invalid("rows from the stage before have no identity yet"));
                }
                (None, Some(upstream)) if TargetKey::from(upstream.target.clone()) == target => {
                    follow(upstream, columns)
                }
                (None, _) => return Err(invalid(format!("no input for {target:?}"))),
            };
            let rows = positions(spec.inputs.get(&target), selection.as_ref())?;
            let lane = Lane::new(slots, pages, rows.map(Selection::new));
            for name in names {
                inputs.routes.insert(name, Route::Lane(lane.clone()));
            }
        }
        for (target, slots) in fans {
            let (columns, slots) = columns(op, &slots);
            let names: Vec<_> = slots.iter().map(|(slot, _)| slot.clone()).collect();
            let pages = inputs.table(&spec.inputs[target], columns, false).await?;
            let fan = Fan::new(slots, pages, host.scratch.clone(), waiting)?;
            for name in names {
                inputs.routes.insert(name, Route::Fan(fan.clone()));
            }
        }
        Ok(inputs)
    }

    async fn table(&self, table: &InputTable, columns: Vec<usize>, identified: bool) -> Result<Pages> {
        source::open(self.host, self.unit, table, columns, identified, self.prefetched.as_ref()).await
    }

    /// Driving rows read so far, after a selection.
    pub fn driving_rows(&self) -> u64 {
        match parents(self.op).and_then(|slot| self.routes.get(slot)) {
            Some(Route::Lane(lane)) => lane.rows(),
            _ => 0,
        }
    }

    /// The rows that `tl_exec::literal` asked to store.
    pub async fn take_literal(&self) -> Vec<RecordBatch> {
        std::mem::take(&mut *self.literal.lock().await)
    }

    /// The stage reads no more. Returns the reusable results, which still have to be listed.
    pub fn into_values(self) -> Option<StoredValues> {
        self.values
    }
}

/// Pages of the previous stage in a chain.
fn follow(upstream: Upstream, columns: Vec<usize>) -> Pages {
    let Upstream { schema, pages, .. } = upstream;
    receive(pages).and_then(move |page| std::future::ready(source::project(&schema, &columns, &page))).boxed()
}

fn receive(pages: mpsc::Receiver<Option<RecordBatch>>) -> Pages {
    stream::try_unfold(pages, |mut pages| async move {
        match pages.recv().await {
            Some(Some(page)) => Ok(Some((page, pages))),
            Some(None) => Ok(None),
            // The previous stage failed without an end. Its own error stops this stage too, and until then
            // nothing here may look complete.
            None => std::future::pending().await,
        }
    })
    .boxed()
}

fn literal_rows(op: &OpNode) -> Result<(&Schema, &[Vec<String>])> {
    match (&op.kind, op.outputs.get("")) {
        (OpKind::Input(InputSpec::Inline(rows)), Some(schema)) => Ok((schema, rows)),
        _ => Err(invalid("expected an inline source")),
    }
}

impl Streams for Inputs<'_> {
    type Input = Pages;

    fn spool(&self, _domains: usize) -> Result<Box<dyn Lag>> {
        let space = match self.lag.get() {
            Some(space) => space.clone(),
            None => {
                let new = LagSpace::new(self.host.scratch.clone(), self.waiting)?;
                self.lag.get_or_init(|| new).clone()
            }
        };
        Ok(Box::new(SpoolLag::new(space)))
    }

    fn value_index(&self) -> Option<&dyn ValueIndex> {
        self.values.as_ref().map(|values| values as &dyn ValueIndex)
    }

    fn join(&self) -> Option<Join> {
        Some(Arc::new(concat_pages))
    }

    fn clock(&self) -> Duration {
        self.started.elapsed()
    }

    async fn input(&self, read: Read<'_>) -> Result<Pages> {
        let Read::Unit { slot, .. } = read else {
            return Err(invalid("no checkpoint is assigned to this unit"));
        };
        match self.routes.get(slot).ok_or_else(|| invalid(format!("unknown input {slot}")))? {
            Route::Lane(lane) => Ok(lane.stream(slot.clone())),
            Route::Fan(fan) => fan.stream(slot),
            Route::Alone => {
                let input = &self.op.inputs[slot];
                let target = TargetKey::from(input.target());
                let table = self.tables.get(&target);
                let table = table.ok_or_else(|| invalid(format!("no input for {target:?}")))?;
                let delivery = self.op.input_delivery(slot);
                let sample = (delivery == Some(Delivery::Latest)).then(|| latest(table));
                let table = sample.as_ref().unwrap_or(table);
                let pages = self.table(table, input.column.into_iter().collect(), false).await?;
                let (slot, part) = (slot.clone(), input.column.map_or(Part::Count, |_| Part::Column(0)));
                let paired = matches!(delivery, Some(Delivery::Row | Delivery::Batch));
                if let Some(rows) = positions(paired.then_some(table), None)? {
                    let lane = Lane::new(vec![(slot.clone(), part)], pages, Some(Selection::new(rows)));
                    return Ok(lane.stream(slot));
                }
                Ok(pages.map(move |page| slot_page(&slot, part, &page?)).boxed())
            }
        }
    }

    /// Rows are read in canonical order. The owner of the run may know that they were ready in another one.
    fn delivery_order(&self, _: &UnitRef, domain: &str, rows: usize) -> Result<Option<Vec<u32>>> {
        let order = self.delivery.get(domain);
        if order.is_some_and(|order| order.len() != rows) {
            return Err(invalid(format!("the delivery order of {domain} is not that of its rows")));
        }
        Ok(order.cloned())
    }

    async fn literal(&self, destination: Destination) -> Result<PortReceipt> {
        if destination.output.node != self.op.id {
            return Err(invalid("a literal of another operation"));
        }
        let (schema, rows) = literal_rows(self.op)?;
        *self.literal.lock().await = literal_pages(schema, rows).collect::<Result<_>>()?;
        // The rows are part of the operation, so its hash identifies them.
        let identity = digest("literal", [&self.op.op_hash]);
        Ok(PortReceipt {
            rows: rows.len() as u64,
            artifact: ArtifactId(identity.clone()),
            offsets: identity,
            blobs: None,
        })
    }
}
