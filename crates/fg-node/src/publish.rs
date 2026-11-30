//! Publish (core-model §3): the node writes cell runs straight to the object store and publishes
//! them as parts on its stream `(generation, table)` to the coordinator, with seq 1, 2, …
//!
//! A part is identified by `(generation, table, seq)` alone: its content is the files written in
//! its round, never the batches that produced them, so a resend after a reconnect is the same part.
//! Its deps are the files read live since the last part that no notice has shown committed. Its
//! files hold their bytes of the upload window until the ack (`upload`). Acks arrive on the same
//! stream and are applied by a reader task.

use crate::upload::{Held, Outbox};
use arrow_array::RecordBatch;
use fg_link::Stream;
use fg_model::Result;
use fg_model::formats::CellRun;
use fg_model::ids::{FileId, GenId, TableId};
use fg_model::wire::{CellFile, Msg, Part, Round};
use fg_store::objstore::Store;
use fg_store::tables::{FileKind, FileRef};
use lance::deps::datafusion::arrow::compute::concat_batches;
use std::collections::{BTreeSet, VecDeque};
use std::sync::Arc;

pub struct Publisher {
    generation: GenId,
    table: TableId,
    stream: Arc<Stream>,
    outbox: Arc<Outbox>,
    seq: u64,
    /// The next part.
    cells: Vec<CellFile>,
    held: Vec<Held>,
    voids: Vec<(FileId, Vec<u32>)>,
    errors: Vec<RecordBatch>,
    read: BTreeSet<FileId>,
    committed: BTreeSet<FileId>,
    /// Sent parts not yet acked, for a resend.
    unacked: VecDeque<Part>,
}

impl Publisher {
    /// Publishes on `stream` and applies the acks that come back on it to `outbox`.
    pub fn new(generation: GenId, table: TableId, stream: Stream, outbox: Arc<Outbox>) -> Publisher {
        let stream = Arc::new(stream);
        let (acks, ackd) = (stream.clone(), outbox.clone());
        tokio::spawn(async move {
            while let Ok(Some(Msg::Ack { seq, ids, .. })) = acks.recv().await {
                ackd.ack(seq, ids);
            }
        });
        let (cells, held, voids, errors, read, committed, unacked) = Default::default();
        Publisher {
            generation,
            table,
            stream,
            outbox,
            seq: 0,
            cells,
            held,
            voids,
            errors,
            read,
            committed,
            unacked,
        }
    }

    /// Nothing waits for the next part.
    pub fn is_idle(&self) -> bool {
        self.cells.is_empty() && self.voids.is_empty() && self.errors.is_empty() && self.read.is_empty()
    }

    /// Rows of `files` were read live.
    pub fn read(&mut self, files: &[FileId]) {
        self.read.extend(files.iter().filter(|f| !self.committed.contains(f)));
    }

    /// A notice showed `committed`.
    pub fn notice(&mut self, committed: &[FileId]) {
        self.committed.extend(committed);
        self.read.retain(|f| !self.committed.contains(f));
    }

    /// Writes `run` as a cell file of the next part. When the window is full, the pending part is
    /// sent first, asking for a round now; when the id block is used up, so is it.
    pub async fn write(&mut self, store: &Store, run: CellRun) -> Result<()> {
        let bytes = run.values.get_array_memory_size() as u64 + 21 * run.keys.len() as u64;
        let held = match self.outbox.try_hold(bytes) {
            Some(held) => held,
            None => {
                self.publish(Round::Now).await?;
                self.outbox.hold(bytes).await
            }
        };
        let id = match self.outbox.try_id() {
            Some(id) => id,
            None => {
                self.publish(Round::Now).await?;
                self.outbox.id().await
            }
        };
        let file = fg_store::cellrun_io::write(store, self.table, id, &run).await?;
        self.cells.push(cell_file(&file)?);
        self.held.push(held);
        Ok(())
    }

    pub fn void(&mut self, fragment: FileId, offsets: Vec<u32>) {
        self.voids.push((fragment, offsets));
    }

    /// Failure records for the next part.
    pub fn fail(&mut self, errors: RecordBatch) {
        if errors.num_rows() > 0 {
            self.errors.push(errors);
        }
    }

    /// Sends the next part, even an empty one; returns its seq.
    pub async fn publish(&mut self, round: Round) -> Result<u64> {
        let errors = match &self.errors[..] {
            [] => RecordBatch::new_empty(Arc::new(arrow_schema::Schema::empty())),
            [first, ..] => concat_batches(&first.schema(), &self.errors)?,
        };
        self.seq += 1;
        let round = match self.outbox.round() {
            Round::Now => Round::Now,
            Round::Interval => round,
        };
        let (generation, table, seq) = (self.generation, self.table, self.seq);
        let (cells, voids) = (std::mem::take(&mut self.cells), std::mem::take(&mut self.voids));
        let deps = std::mem::take(&mut self.read).into_iter().collect();
        let (files, ids) = (vec![], vec![]);
        let part = Part {
            generation,
            table,
            seq,
            cells,
            files,
            ids,
            voids,
            deps,
            round,
            errors,
            ..Default::default()
        };
        self.errors.clear();
        self.outbox.sent(self.seq, std::mem::take(&mut self.held));
        let acked = self.outbox.acked();
        self.unacked.retain(|p| p.seq > acked);
        self.unacked.push_back(part.clone());
        self.stream.send(Msg::Part(Box::new(part))).await?;
        Ok(self.seq)
    }

    /// Sends every unacked part again, unchanged.
    pub async fn resend(&self) -> Result<()> {
        let acked = self.outbox.acked();
        for part in self.unacked.iter().filter(|p| p.seq > acked) {
            self.stream.send(Msg::Part(Box::new(part.clone()))).await?;
        }
        Ok(())
    }

    /// Waits until every sent part is committed.
    pub async fn settled(&self) {
        self.outbox.settled(self.seq).await
    }
}

fn cell_file(f: &FileRef) -> Result<CellFile> {
    let FileKind::Cells { fragment, column, op_key, failed } = f.kind.clone() else {
        unreachable!("cellrun_io writes cell runs")
    };
    let value_type = f.schema.field_with_name(&column)?.data_type().to_string();
    let (id, rows, size, tail) = (f.id, f.rows, f.size, f.tail.clone());
    Ok(CellFile { id, fragment, column, op_key, value_type, rows, failed, size, tail, ..Default::default() })
}

#[cfg(test)]
#[path = "tests/publish.rs"]
mod tests;
