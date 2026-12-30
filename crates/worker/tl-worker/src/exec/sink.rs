//! Where the output of a stage goes: to the next stage, to the store and to other peers.
use std::sync::Arc;

use arrow_array::{Int64Array, RecordBatch};
use tl_columns::filter_ordinals;
use tl_core::{Error, Result, invalid};
use tl_exec::{Emission, IteratorPositions, Output, worker_fields};
use tl_graph::{ComputeShape, OpKind, OpNode, OutputDelivery, PortId};
use tl_types::{PackId, ParentOffset, PortOutput, PortRoutes, RouteRun};

use super::blobs::Blobs;
use super::pack::Packed;
use super::shuffle::Shuffler;
use super::tee::Tee;
use crate::fusion::Link;

/// Results that a failed call may still hold in RAM until its good rows are delivered.
const RETAINED_BYTES: usize = 16 << 20;

/// How output rows belong to the rows or groups they come from.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Parents {
    /// Not reported: a relation, or one row per group.
    None,
    /// One row for each parent without a gap.
    Aligned,
    /// Any number of rows, as recorded.
    Counted,
}

pub(super) struct Targets {
    pub next: Option<Link>,
    pub tee: Option<Tee>,
    pub shuffle: Option<Shuffler>,
    /// Blobs of the stage, if it has any.
    pub blobs: Option<Arc<Blobs>>,
}

pub(super) struct UnitSink {
    targets: Targets,
    ports: Vec<PortId>,
    rows: Vec<u64>,
    parents: Parents,
    /// Parents with rows or an explicit empty result, in order.
    counted: Vec<u64>,
    /// Their rows, with one number for each port.
    lens: Vec<u64>,
    /// Runs of each port in the order of emission, for a union that routes every row to one port.
    runs: Option<Vec<Vec<RouteRun>>>,
    /// Failed rows, if the unit may be incomplete.
    gaps: Option<Vec<(u32, String)>>,
    /// Number of output columns before the positions that a filter appends.
    filtered: Option<usize>,
    /// How far the call read its iterators.
    consumed: Option<IteratorPositions>,
    /// Rows that come from earlier results.
    reused: u64,
}

/// What a unit delivered, in the terms of its receipt.
pub(super) struct Delivered {
    pub rows: u64,
    pub durable: bool,
    pub first_pack: Option<PackId>,
    /// In the order of the ports.
    pub ports: Vec<(PortId, PortOutput)>,
}

/// Which parents a unit covers.
pub(super) struct Covered<'a> {
    pub scopes: u64,
    /// Table rows of the parents, if they are not consecutive.
    pub selected: Option<&'a [u64]>,
    pub first_row: u64,
    /// The last parent with output may be incomplete, and all behind it are missing.
    pub cut: bool,
}

impl UnitSink {
    /// `sparse` allows failed rows in a unit that nobody else reads yet.
    pub fn new(op: &OpNode, targets: Targets, sparse: bool) -> Self {
        let (mut parents, mut filtered, mut aligned) = (Parents::None, None, false);
        match &op.kind {
            OpKind::Compute { shape: ComputeShape::Map1To1, .. } => {
                parents = Parents::Aligned;
                aligned = op.actors.is_empty();
            }
            OpKind::Compute { shape, call, .. } => {
                let single = call.output == OutputDelivery::Single && op.outputs.len() == 1;
                let once = matches!(shape, ComputeShape::Once | ComputeShape::Source);
                if !single && !once {
                    parents = Parents::Counted;
                }
            }
            OpKind::Sql(spec) if spec.filtered() => {
                parents = Parents::Counted;
                filtered = op.outputs.get("").map(Vec::len);
            }
            OpKind::Sql(spec) if spec.aligned => parents = Parents::Aligned,
            OpKind::Sql(_) | OpKind::Union | OpKind::Input(_) | OpKind::Loop { .. } => {}
        }
        Self {
            targets,
            rows: vec![0; op.outputs.len()],
            ports: op.outputs.keys().cloned().collect(),
            parents,
            counted: Vec::new(),
            lens: Vec::new(),
            runs: op.routes_alternatives().then(|| vec![Vec::new(); op.outputs.len()]),
            gaps: (sparse && aligned).then(Vec::new),
            filtered,
            consumed: None,
            reused: 0,
        }
    }

    pub fn take_consumed(&mut self) -> Option<IteratorPositions> {
        self.consumed.take()
    }

    pub fn reused(&self) -> u64 {
        self.reused
    }

    pub fn take_gaps(&mut self) -> Vec<(u32, String)> {
        self.gaps.take().unwrap_or_default()
    }

    /// Whether there are complete parents before a failure, and the unit can report them.
    pub fn can_be_cut(&self) -> bool {
        // The last parent may lack rows.
        self.counted.len() > 1
            && self.parents == Parents::Counted
            && self.filtered.is_none()
            && self.targets.next.is_none()
    }

    fn count(&mut self, parent: u64, port: usize, rows: u64) {
        let ports = self.ports.len();
        if self.counted.last() != Some(&parent) {
            self.counted.push(parent);
            self.lens.resize(self.lens.len() + ports, 0);
        }
        let first = self.lens.len() - ports;
        self.lens[first + port] += rows;
    }

    fn route(&mut self, port: usize, len: u64) {
        let start = self.rows.iter().sum();
        let Some(runs) = self.runs.as_mut().filter(|_| len > 0) else { return };
        match runs[port].last_mut() {
            Some(run) if run.start + run.len == start => run.len += len,
            _ => runs[port].push(RouteRun { start, len }),
        }
    }

    fn port(&self, name: Option<&str>) -> Result<usize> {
        let name = name.unwrap_or_default();
        let index = self.ports.binary_search_by(|known| known.as_str().cmp(name));
        index.map_err(|_| invalid(format!("the operation has no output {name}")))
    }

    async fn deliver(&mut self, index: usize, batch: RecordBatch) -> Result<()> {
        self.route(index, batch.num_rows() as u64);
        self.rows[index] += batch.num_rows() as u64;
        if batch.num_rows() == 0 {
            return Ok(());
        }
        if let Some(blobs) = &self.targets.blobs {
            blobs.settle(&batch).await?;
        }
        if let Some(shuffle) = &mut self.targets.shuffle {
            shuffle.push(&batch).await?;
        }
        if let Some(tee) = &mut self.targets.tee {
            tee.push(index, batch.clone()).await?;
        }
        match &mut self.targets.next {
            Some(next) => next.push(batch).await,
            None => Ok(()),
        }
    }

    /// End every target and wait until the output is durable where it has to be.
    pub async fn finish(
        self,
        op: &OpNode,
        covered: Covered<'_>,
        gaps: &[(u32, String)],
    ) -> Result<Delivered> {
        let mut offsets = self.offsets(&covered, gaps)?.into_iter();
        let Targets { next, tee, shuffle, .. } = self.targets;
        if let Some(next) = next {
            next.finish().await?;
        }
        if let Some(shuffle) = shuffle {
            let fields = op.outputs.values().next().map(|schema| worker_fields(schema)).transpose()?;
            let empty =
                fields.map(|fields| RecordBatch::new_empty(Arc::new(arrow_schema::Schema::new(fields))));
            shuffle.finish(empty).await?;
        }
        let durable = tee.is_some();
        let mut packs = match tee {
            Some(tee) => tee.finish().await?,
            None => Vec::new(),
        };
        let first_pack = packs.iter().find_map(|port| port.first_pack);
        let (rows, mut packs) = (self.rows.iter().sum(), packs.drain(..));
        let mut runs = self.runs.unwrap_or_default().into_iter();
        let output = |(port, rows)| {
            let Packed { extents, blocks, .. } = packs.next().unwrap_or_default();
            let parent_offsets = offsets.next().unwrap_or_default();
            let routes = PortRoutes { parent_offsets, runs: runs.next().unwrap_or_default() };
            (port, PortOutput { extents, blocks, rows, routes })
        };
        let ports = self.ports.into_iter().zip(self.rows).map(output).collect();
        Ok(Delivered { rows, durable, first_pack, ports })
    }

    /// Where the rows of each parent are on each port, or nothing if every parent has one row there.
    fn offsets(&self, covered: &Covered<'_>, gaps: &[(u32, String)]) -> Result<Vec<Vec<ParentOffset>>> {
        // Of a union, no port has a row of every parent.
        let whole = gaps.is_empty() && covered.selected.is_none() && self.runs.is_none();
        if self.parents == Parents::None || self.parents == Parents::Aligned && whole {
            return Ok(Vec::new());
        }
        let table_row = |scope: u64| match covered.selected {
            None => Some(covered.first_row + scope),
            Some(rows) => rows.get(usize::try_from(scope).ok()?).copied(),
        };
        let ports = self.ports.len();
        let open = self.counted.last().copied().unwrap_or_default();
        let mut gaps = gaps.iter().peekable();
        let mut counts = self.counted.iter().zip(self.lens.chunks(ports)).peekable();
        // Of an aligned union, the order of its rows is that of its parents.
        let routes = self.runs.as_ref().filter(|_| self.parents == Parents::Aligned).map(|runs| order(runs));
        let mut routes = routes.map(Vec::into_iter);
        let mut starts = vec![0; ports];
        let mut offsets =
            vec![Vec::with_capacity(usize::try_from(covered.scopes).unwrap_or_default()); ports];
        let mut lens = vec![0; ports];
        for scope in 0..covered.scopes {
            let completed = if self.parents == Parents::Aligned {
                let failed = gaps.next_if(|(row, _)| u64::from(*row) == scope).is_some();
                match &mut routes {
                    None => lens.fill(u64::from(!failed)),
                    Some(order) => {
                        lens.fill(0);
                        if !failed {
                            lens[order.next().ok_or_else(mismatch)?] = 1;
                        }
                    }
                }
                !failed
            } else {
                match counts.next_if(|(parent, _)| **parent == scope) {
                    Some((_, counted)) => lens.copy_from_slice(counted),
                    None => lens.fill(0),
                }
                !covered.cut || scope < open
            };
            let parent_row = table_row(scope).ok_or_else(|| invalid("more parents than selected rows"))?;
            for ((offsets, start), &child_len) in offsets.iter_mut().zip(&mut starts).zip(&lens) {
                offsets.push(ParentOffset { parent_row, child_start: *start, child_len, completed });
                *start += child_len;
            }
        }
        if starts != self.rows || gaps.next().is_some() || counts.next().is_some() {
            return Err(mismatch());
        }
        Ok(offsets)
    }

    /// Take the positions off a filtered batch and count its rows by them.
    fn strip(&mut self, batch: RecordBatch, columns: usize) -> Result<RecordBatch> {
        let positions: &Int64Array = filter_ordinals(&batch, columns)?;
        for position in positions.values() {
            let parent = u64::try_from(*position).map_err(|_| Error::PlanStale)?;
            if self.counted.last().is_some_and(|last| *last >= parent) {
                return Err(invalid("a filter changed the order of its rows"));
            }
            self.count(parent, 0, 1);
        }
        batch.project(&(0..columns).collect::<Vec<_>>()).map_err(tl_core::runtime)
    }
}

impl Output for UnitSink {
    fn reused(&mut self, rows: u64) {
        self.reused += rows;
    }

    fn consumed(&mut self) -> Option<&mut Option<IteratorPositions>> {
        Some(&mut self.consumed)
    }

    fn missing(&mut self) -> Option<&mut Vec<(u32, String)>> {
        self.gaps.as_mut()
    }

    fn retains(&mut self, bytes: usize) -> bool {
        self.gaps.is_some() && bytes <= RETAINED_BYTES
    }

    async fn emit(&mut self, item: Emission) -> Result<()> {
        let Emission { parent, port, batch, .. } = item;
        let port = self.port(port.as_deref())?;
        let batch = match (self.filtered, parent) {
            (Some(columns), _) => self.strip(batch, columns)?,
            (None, Some(parent)) if self.parents == Parents::Counted => {
                self.count(parent, port, batch.num_rows() as u64);
                batch
            }
            _ => batch,
        };
        self.deliver(port, batch).await
    }
}

fn mismatch() -> Error {
    invalid("the output rows do not belong to the rows of this unit")
}

/// The port of every row, in the order of emission.
fn order(runs: &[Vec<RouteRun>]) -> Vec<usize> {
    let mut all: Vec<_> = runs
        .iter()
        .enumerate()
        .flat_map(|(port, runs)| runs.iter().map(move |run| (run.start, run.len, port)))
        .collect();
    all.sort_unstable();
    all.into_iter().flat_map(|(_, len, port)| (0..len).map(move |_| port)).collect()
}
