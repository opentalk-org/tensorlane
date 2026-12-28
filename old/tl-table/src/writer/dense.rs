use crate::{tables::Tables, writer::*};
use tl_owner::Owner;

pub struct Written {
    pub merged: Option<Coverage>,
    pub ports: Map<PortId, PortReceipt>,
    pub roots: Map<PortId, TableRoot>,
    pub coverage: Coverage,
    pub changes: Option<tl_catalog::Changes>,
    /// The originals under a refreshed table that this unit edited.
    pub original: Option<TableRoot>,
    pub transient: bool,
}

/// A capability for one dense, one-result-per-parent unit. Issuing the
/// next generation invalidates late frames and receipts for this unit.
pub struct DenseWriter<'a, S> {
    store: &'a Owner<S>,
    pub write: WriteUnit,
}

impl<'a, S: ObjectStore> Tables<'a, S> {
    pub fn dense_writer(
        self,
        run: &str,
        destination: &Destination,
        schema: Schema,
        rows: u64,
    ) -> Result<DenseWriter<'a, S>> {
        let output = Destination { output: destination.output.clone(), unit: destination.unit.clone() };
        let write = self.reserve_write(None, run, output, schema, Layout::Dense(rows))?;
        Ok(DenseWriter { store: self.owner, write })
    }
}

impl<S: ObjectStore> ArtifactWriter for DenseWriter<'_, S> {
    async fn persist(
        &self,
        destination: Destination,
        batches: impl Stream<Item = Result<RecordBatch>> + Send,
    ) -> Result<PortReceipt> {
        let (receipt, _, _) = self.write.persist(self.store, destination, batches, || Ok(())).await?;
        Ok(receipt)
    }
}
