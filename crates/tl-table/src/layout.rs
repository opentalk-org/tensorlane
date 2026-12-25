use crate::table::Table;
use arrow_array::ArrayRef;
use tl_columns::has_inline_blobs;
use tl_core::{Error, Result};

impl Table {
    pub fn subtract_inline(&mut self, columns: &[usize], rows: u64) -> Result<()> {
        if columns.windows(2).any(|p| p[0] >= p[1]) {
            return Err(Error::PlanStale);
        }
        for i in columns {
            let count = self.inline_rows.get_mut(i).ok_or(Error::PlanStale)?;
            *count = count.checked_sub(rows).ok_or(Error::PlanStale)?;
            if *count == 0 {
                self.inline_rows.remove(i);
            }
        }
        Ok(())
    }

    // All values of a block have one Arrow type. Count rows, including
    // nulls, so deleting the final inline or descriptor block is reversible.
    pub(super) fn count_inline(&mut self, columns: &[ArrayRef], rows: u64, remove: bool) -> Result<()> {
        for (i, array) in columns.iter().enumerate() {
            self.count_column(i, array, rows, remove)?;
        }
        Ok(())
    }

    pub(super) fn count_column(&mut self, i: usize, array: &ArrayRef, rows: u64, remove: bool) -> Result<()> {
        let field = self.schema.get(i).ok_or(Error::PlanStale)?;
        if has_inline_blobs(&field.ty, array.data_type()) {
            let prior = self.inline_rows.get(&i).copied().unwrap_or_default();
            let next = if remove { prior.checked_sub(rows) } else { prior.checked_add(rows) }
                .ok_or(Error::PlanStale)?;
            if next == 0 {
                self.inline_rows.remove(&i);
            } else {
                self.inline_rows.insert(i, next);
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{Array, BinaryArray, Int64Array, RecordBatch};
    use arrow_schema::DataType;
    use std::sync::Arc;
    use tl_graph::{Field, TypeSpec};
    use tl_owner::Owner;
    use tl_pack::{INLINE_BYTES, upload_blobs};

    #[tokio::test]
    async fn stored_values_never_keep_the_worker_frame_alive() -> Result<()> {
        // Regression: R1 hung once ~512 MiB of 2 MiB `bytes` outputs were
        // buffered. The descriptors replaced the values, but the remaining
        // `pos` column still sliced each mapped worker frame, so no frame
        // ever returned its RAM credit and the worker waited forever.
        let dir = tempfile::tempdir().unwrap();
        let (objects, _) = tl_storage::Local::open(dir.path().join("objects"), 3, 32 << 20)?;
        let store = Owner::create(dir.path().join("catalog"), objects)?;
        let pos = Arc::new(Int64Array::from(vec![0, 1])) as ArrayRef;
        let data =
            Arc::new(BinaryArray::from_iter_values([vec![1u8; INLINE_BYTES + 1], vec![2u8; 3]])) as ArrayRef;
        let batch = RecordBatch::try_from_iter([("pos", pos.clone()), ("data", data)]).unwrap();
        let schema = vec![Field::new("pos", TypeSpec::Int), Field::new("data", TypeSpec::Bytes)];
        let stored = upload_blobs(&store, &schema, batch, false).await?;
        assert_eq!(stored.column(1).data_type(), &DataType::FixedSizeBinary(52));
        assert_eq!(stored.column(0).as_ref(), pos.as_ref());
        let source = pos.to_data().buffers()[0].as_ptr();
        assert_ne!(stored.column(0).to_data().buffers()[0].as_ptr(), source, "pos still aliases the frame");
        Ok(())
    }
}
