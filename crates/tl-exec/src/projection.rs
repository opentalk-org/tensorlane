//! Align one assigned row domain with its projected columns. At most one
//! outstanding page per input. Page boundaries may differ between slots.
use super::{Read, Streams, Task};
use arrow_array::RecordBatch;
use futures_core::Stream;
use futures_util::{StreamExt, future::try_join_all};
use std::pin::Pin;
use tl_core::{Result, invalid};
use tl_graph::SlotKey;
use tl_work::UnitKey;

pub(super) struct Projection<S> {
    slots: Vec<Slot<S>>,
}

struct Slot<S> {
    name: String,
    projected: bool,
    metadata: bool,
    stream: Pin<Box<S>>,
    pending: Option<RecordBatch>,
}

impl<S: Stream<Item = Result<RecordBatch>>> Slot<S> {
    async fn fill(&mut self) -> Result<()> {
        if self.pending.is_some() {
            return Ok(());
        }
        while let Some(next) = self.stream.next().await {
            let batch = next?;
            if self.metadata {
                if batch
                    .schema_ref()
                    .fields()
                    .iter()
                    .map(|f| f.name().as_str())
                    .ne(tl_graph::ROW_COLUMNS.map(|(name, _)| name))
                {
                    return Err(invalid("invalid SQL metadata projection"));
                }
            } else {
                check_slot(&self.name, self.projected, &batch)?;
            }
            if batch.num_rows() != 0 {
                self.pending = Some(batch);
                break;
            }
        }
        Ok(())
    }

    fn take(&mut self, n: usize) -> RecordBatch {
        let batch = self.pending.take().unwrap();
        if n == batch.num_rows() {
            return batch;
        }
        self.pending = Some(batch.slice(n, batch.num_rows() - n));
        batch.slice(0, n)
    }
}

impl<S: Stream<Item = Result<RecordBatch>> + Send + 'static> Projection<S> {
    /// Validate every slot before opening any stream. Preserve caller order.
    pub(super) async fn open(
        task: Task<'_>,
        inputs: &impl Streams<Input = S>,
        unit: &UnitKey,
        names: &[SlotKey],
    ) -> Result<Self> {
        if names.is_empty() {
            return Err(invalid("empty projection"));
        }
        for slot in names {
            Read::Unit { slot, unit }.validate(task)?;
        }
        let slots = try_join_all(names.iter().map(|slot| async move {
            let stream = Box::pin(inputs.input(Read::Unit { slot, unit }).await?);
            Ok::<_, tl_core::Error>(Slot {
                name: slot.clone(),
                projected: task.operation.inputs[slot].column.is_some(),
                metadata: matches!(&task.operation.kind, tl_graph::OpKind::Sql(spec) if spec.system_inputs.contains(slot)),
                stream,
                pending: None,
            })
        }))
        .await?;
        Ok(Self { slots })
    }

    /// The returned batches share a row count. All streams must reach EOF together.
    pub(super) async fn next(&mut self) -> Result<Option<Vec<RecordBatch>>> {
        try_join_all(self.slots.iter_mut().map(Slot::fill)).await?;
        let n = self.slots.iter().map(|s| s.pending.as_ref().map_or(0, RecordBatch::num_rows)).min().unwrap();
        if n == 0 {
            if self.slots.iter().any(|s| s.pending.is_some()) {
                return Err(invalid("input slots have different lengths"));
            }
            return Ok(None);
        }
        Ok(Some(self.slots.iter_mut().map(|s| s.take(n)).collect()))
    }
}

pub(super) fn check_slot(name: &str, projected: bool, batch: &RecordBatch) -> Result<()> {
    if batch.num_columns() != usize::from(projected)
        || projected && batch.schema_ref().field(0).name() != name
    {
        return Err(invalid("invalid projected slot batch"));
    }
    Ok(())
}
