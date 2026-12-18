use super::{BLOCK, Table, codec};
use crate::{
    ArtifactWriter, Store,
    db::{Relation, Transaction, encode},
    history,
    owner::Fence,
    pages,
    payload::MIB,
};
use arrow_array::RecordBatch;
use arrow_select::concat::concat_batches;
use futures::{Stream, TryStreamExt};
use tl_core::{Error, Hash, Result, digest, invalid};
use tl_graph::{LineageId, Schema};
use tl_run::ArtifactId;
use tl_storage::ObjectStore;
use tl_work::{Destination, PortReceipt};

/// A capability for one dense, one-result-per-parent unit. Issuing the
/// next generation invalidates late frames and receipts for this unit.
pub struct DenseWriter<'a, S> {
    store: &'a Store<S>,
    run: String,
    key: Hash,
    generation: u64,
    schema: Schema,
    rows: u64,
}
fn unit(run: &str, d: &Destination) -> Result<Hash> {
    Ok(digest("write-unit", [encode(&(run, &d.output, &d.unit))?]))
}
fn check(tx: &dyn Transaction, f: &Fence, run: &str) -> Result<()> {
    let h = history::active(tx, run)?;
    if h.owner_term != f.term || h.eviction_epoch != f.epoch || h.authorization != f.authorization() {
        return Err(Error::PlanStale);
    }
    Ok(())
}

impl<S: ObjectStore> Store<S> {
    pub fn dense_writer(
        &self,
        run: &str,
        destination: &Destination,
        schema: Schema,
        rows: u64,
    ) -> Result<DenseWriter<'_, S>> {
        if destination.output.node.0.is_empty() || schema.is_empty() || destination.unit.key().is_empty() {
            return Err(invalid("invalid write grant"));
        }
        let key = unit(run, destination)?;
        let generation = self.write(|tx, f| {
            check(tx, f, run)?;
            let current: Option<(u64, Option<PortReceipt>)> = tx.get(Relation::Lease, &key)?;
            if current.as_ref().is_some_and(|(_, receipt)| receipt.is_some()) {
                return Err(invalid("unit already committed"));
            }
            if current.is_none() {
                history::outstanding(tx, run, true)?;
            }
            let next = current.map_or(1, |(g, _)| g + 1);
            tx.put(Relation::Lease, &key, &(next, None::<PortReceipt>))?;
            Ok(next)
        })?;
        Ok(DenseWriter { store: self, run: run.into(), key, generation, schema, rows })
    }
}
impl<S> DenseWriter<'_, S> {
    fn active(&self, tx: &dyn Transaction, f: &Fence) -> Result<()> {
        check(tx, f, &self.run)?;
        let (generation, receipt): (u64, Option<PortReceipt>) =
            tx.get(Relation::Lease, &self.key)?.ok_or(Error::PlanStale)?;
        if generation != self.generation || receipt.is_some() {
            return Err(Error::PlanStale);
        }
        Ok(())
    }
}
impl<S: ObjectStore> ArtifactWriter for DenseWriter<'_, S> {
    async fn persist(
        &self,
        destination: Destination,
        batches: impl Stream<Item = Result<RecordBatch>> + Send,
    ) -> Result<PortReceipt> {
        if unit(&self.run, &destination)? != self.key {
            return Err(Error::PlanStale);
        }
        self.store.read(|tx, f| self.active(tx, f))?;
        let namespace =
            LineageId(digest("dense-result", [encode(&(&destination.output, &destination.unit))?]));
        let mut table = Table::new(&namespace, &self.schema)?;
        let mut frames = std::pin::pin!(batches);
        let mut buffered = Vec::new();
        let mut bytes = 0;
        let mut rows = 0;
        let mut total = 0;
        while let Some(frame) = frames.try_next().await? {
            codec::validate(&self.schema, &frame)?;
            total += frame.num_rows() as u64;
            if total > self.rows {
                return Err(invalid("too many dense results"));
            }
            let mut offset = 0;
            while offset < frame.num_rows() {
                let len = (BLOCK - rows).min(frame.num_rows() - offset);
                let slice = frame.slice(offset, len);
                bytes += slice.get_array_memory_size();
                if bytes > 128 * MIB {
                    return Err(invalid("dense frame exceeds buffer budget"));
                }
                buffered.push(slice);
                rows += len;
                offset += len;
                if rows == BLOCK {
                    self.flush(&mut table, &mut buffered).await?;
                    bytes = 0;
                    rows = 0;
                }
            }
        }
        if total != self.rows {
            return Err(invalid("incomplete dense result"));
        }
        self.flush(&mut table, &mut buffered).await?;
        self.store.write(|tx, f| {
            self.active(tx, f)?;
            let root = table.save(tx, None)?;
            let offsets = pages::save(tx, &("dense", total))?;
            let blobs = self
                .schema
                .iter()
                .any(|field| field.ty == tl_graph::TypeSpec::Blob)
                .then_some(table.blocks.0);
            let receipt = PortReceipt { rows: total, artifact: ArtifactId(root.content), offsets, blobs };
            history::outstanding(tx, &self.run, false)?;
            tx.put(Relation::Lease, &self.key, &(self.generation, Some(&receipt)))?;
            Ok(receipt)
        })
    }
}
impl<S: ObjectStore> DenseWriter<'_, S> {
    async fn flush(&self, table: &mut Table, parts: &mut Vec<RecordBatch>) -> Result<()> {
        if parts.is_empty() {
            return Ok(());
        }
        self.store.read(|tx, f| self.active(tx, f))?;
        let batch = if parts.len() == 1 {
            parts.pop().unwrap()
        } else {
            concat_batches(&parts[0].schema(), parts.iter()).map_err(|e| Error::Schema(e.to_string()))?
        };
        parts.clear();
        self.store.append_blocks(table, &batch).await
    }
}
