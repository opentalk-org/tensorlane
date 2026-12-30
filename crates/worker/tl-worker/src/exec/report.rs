//! What a unit tells the owner of its run.
use tl_core::Result;
use tl_exec::IteratorPositions;
use tl_tables::BlobRefs;
use tl_types::{Journal, PackReceipt, PortOutput, UnitDetails, UnitUsage, WorkUnit};

use super::sink::{Covered, Delivered, UnitSink};
use super::values::StoredValues;
use super::{Ran, StageRun};
use crate::metrics::{LoopMetricPoint, micros};

/// The result of a unit, before it becomes one message.
#[derive(Clone, Debug, PartialEq)]
pub struct UnitReport {
    pub receipt: PackReceipt,
    /// Table rows without a result, and why. The receipt marks the same rows as incomplete.
    pub failures: Vec<(u64, String)>,
    /// States of an actor: the one before the unit, then one line for each call. It has to be stored before
    /// anybody sees the output. Encrypted if the actor reads secrets.
    pub journal: Option<Vec<u8>>,
    /// Places of the blobs that the unit wrote. The table of the output has to list them.
    pub blobs: BlobRefs,
    /// How far the last call read each of its iterators, if it said so.
    pub consumed: Option<IteratorPositions>,
    pub usage: UnitUsage,
}

impl UnitReport {
    /// The receipt with everything that the owner of the run has to know.
    pub fn into_receipt(self) -> PackReceipt {
        let Self { receipt, failures, journal, blobs, consumed: _, usage } = self;
        let journal = journal.map(Journal::Inline);
        let details = UnitDetails { failures, journal, blobs, usage: Some(usage), ..UnitDetails::default() };
        PackReceipt { details, ..receipt }
    }
}

/// The table rows that a unit computed.
pub(super) struct Rows {
    pub first: u64,
    /// The rows, if they are not consecutive.
    pub selected: Option<Vec<u64>>,
}

impl Rows {
    fn table_row(&self, scope: u64) -> Option<u64> {
        match &self.selected {
            Some(rows) => rows.get(usize::try_from(scope).ok()?).copied(),
            None => Some(self.first + scope),
        }
    }
}

pub(super) fn absolute(rows: &[u64], first: u64) -> Vec<u64> {
    rows.iter().map(|row| first + row).collect()
}

/// An ID for a unit without packs, which no other attempt has.
fn unit_id(unit: &WorkUnit, peer: &str) -> u128 {
    let numbers = format!("{}/{}", unit.partition, unit.attempt);
    let parts = [unit.run_id.as_str(), &unit.stage, &numbers, peer];
    let hash = tl_core::raw_hash(&parts.map(|part| format!("{}:{part}", part.len())).concat().into_bytes());
    u128::from_be_bytes(std::array::from_fn(|i| hash[i]))
}

impl StageRun {
    /// End the output of a unit, and say what is where.
    pub(super) async fn report(
        self,
        mut sink: UnitSink,
        ran: Ran,
        rows: Rows,
        values: Option<StoredValues>,
    ) -> Result<UnitReport> {
        let (gaps, consumed, reused) = (sink.take_gaps(), sink.take_consumed(), sink.reused());
        let cut = ran.failure.is_some() && gaps.is_empty();
        let covered =
            Covered { scopes: ran.scopes, selected: rows.selected.as_deref(), first_row: rows.first, cut };
        let delivered = sink.finish(&self.spec.operation, covered, &gaps).await?;
        // The packs with the results are in the store now, and so are the rows.
        if let Some(values) = values {
            values.record().await?;
        }
        let blobs = match &self.blobs {
            Some(blobs) => blobs.finish().await?,
            None => BlobRefs::default(),
        };
        let failures = match ran.failure {
            // All ports list the same parents.
            Some(error) if cut => {
                let parents = delivered.ports.first().map(|(_, port)| port.routes.parent_offsets.as_slice());
                let lost = parents.unwrap_or_default().iter().find(|parent| !parent.completed);
                lost.map(|parent| (parent.parent_row, error.to_string())).into_iter().collect()
            }
            _ => {
                let named = |(row, text): (u32, String)| Some((rows.table_row(row.into())?, text));
                gaps.into_iter().filter_map(named).collect()
            }
        };
        let usage = UnitUsage {
            worker_us: Some(micros(self.started)),
            wait_us: Some(self.waited_us),
            rows_cached: Some(reused),
            ..self.host.metrics.usage()
        };
        self.note_iteration(&delivered, &usage)?;
        let receipt = self.receipt(delivered);
        Ok(UnitReport { receipt, failures, journal: ran.journal, blobs, consumed, usage })
    }

    /// Record a point for the iteration of a loop that this stage ends. Its only row says that the loop stops.
    fn note_iteration(&self, delivered: &Delivered, usage: &UnitUsage) -> Result<()> {
        let seconds = usage.worker_us.unwrap_or_default() as f64 / 1e6;
        let own = [("stopped", delivered.rows as f64), ("until_s", seconds)];
        let own = own.map(|(name, value)| (name.to_owned(), value)).into();
        let point = LoopMetricPoint::of_stage(&self.spec.operation, &self.unit.run_id, own)?;
        self.host.metrics.record_loop_points(point);
        Ok(())
    }

    fn receipt(self, delivered: Delivered) -> PackReceipt {
        let Delivered { rows, durable, first_pack, mut ports } = delivered;
        let pack_id = first_pack.unwrap_or_else(|| unit_id(&self.unit, &self.host.config.peer_id));
        let single = if ports.len() == 1 { ports.pop() } else { None };
        let PortOutput { extents, blocks, routes, .. } = single.map(|(_, port)| port).unwrap_or_default();
        let WorkUnit { run_id, stage, partition, attempt, .. } = self.unit;
        let scope = self.spec.scope;
        PackReceipt {
            run_id,
            stage,
            partition,
            attempt,
            pack_id,
            scope,
            extents,
            blocks,
            rows,
            parent_offsets: routes.parent_offsets,
            union_routes: ports.into_iter().collect(),
            durable,
            details: UnitDetails::default(),
        }
    }
}
