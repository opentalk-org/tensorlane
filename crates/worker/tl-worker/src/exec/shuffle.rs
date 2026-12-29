//! Send output rows to the consumers of a shuffled stage, by the hash of their keys.
use std::sync::Arc;

use arrow_array::{RecordBatch, UInt32Array};
use arrow_select::take::take_record_batch;
use tl_columns::{count_batch, hash_rows};
use tl_core::{Result, invalid, runtime};
use tl_mesh::{PayloadRef, PeerMesh, ShuffleProducer, SpoolFrame, hash_partition};
use tl_types::WorkUnit;

use crate::stage::ShuffleOutput;

pub(super) struct Shuffler {
    /// Fails the stream when it drops before the end, so that no consumer waits for the rest.
    producer: ShuffleProducer,
    output: ShuffleOutput,
    /// Partition of all rows if there is no key.
    own: u32,
    /// Payloads sent to each partition.
    sent: Vec<u64>,
}

impl Shuffler {
    pub fn new(mesh: Option<&Arc<PeerMesh>>, unit: &WorkUnit, output: &ShuffleOutput) -> Result<Self> {
        if output.partitions == 0 {
            return Err(invalid("a shuffled output needs at least one partition"));
        }
        if output.keys.is_empty() && unit.partition >= output.partitions {
            return Err(invalid("the unit has no partition in the shuffled output"));
        }
        let mesh = mesh.ok_or_else(|| invalid("a shuffled output needs a mesh"))?;
        Ok(Self {
            producer: mesh.produce_shuffle(&unit.run_id, &unit.stage, unit.attempt)?,
            output: output.clone(),
            own: unit.partition,
            sent: vec![0; output.partitions as usize],
        })
    }

    pub async fn push(&mut self, batch: &RecordBatch) -> Result<()> {
        if self.output.keys.is_empty() {
            return self.send(self.own, batch.clone(), false).await;
        }
        let key = |index: &usize| batch.columns().get(*index).cloned();
        let keys: Option<Vec<_>> = self.output.keys.iter().map(key).collect();
        let hashes = hash_rows(&keys.ok_or_else(|| invalid("a shuffle key is not in the output"))?)?;
        let mut rows = vec![Vec::new(); self.sent.len()];
        for (row, hash) in (0_u32..).zip(&hashes) {
            rows[hash_partition(hash.as_bytes(), self.output.partitions) as usize].push(row);
        }
        for (partition, rows) in (0..).zip(rows).filter(|(_, rows)| !rows.is_empty()) {
            let part = take_record_batch(batch, &UInt32Array::from(rows)).map_err(runtime)?;
            self.send(partition, part, false).await?;
        }
        Ok(())
    }

    async fn send(&mut self, partition: u32, batch: RecordBatch, last: bool) -> Result<()> {
        let seq = &mut self.sent[partition as usize];
        let frame = SpoolFrame { seq: *seq, payload: PayloadRef::Batch(batch), last };
        *seq += 1;
        self.producer.push(partition, frame).await
    }

    /// End every partition. `empty` has the columns of the output.
    pub async fn finish(mut self, empty: Option<RecordBatch>) -> Result<()> {
        let empty = empty.map_or_else(|| count_batch(0), Ok)?;
        for partition in 0..self.output.partitions {
            self.send(partition, empty.clone(), true).await?;
        }
        self.producer.finish();
        Ok(())
    }
}
