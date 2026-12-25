//! Pages of one collection can keep a column inline in one block and behind
//! descriptors in the next. Joined, all of it is behind descriptors. The bytes
//! of the inline values stay readable here until the job ends, in one file, so
//! a join costs no upload and no memory. A value the call returns is stored
//! like any other value of the pool.
use super::*;
use std::os::unix::fs::FileExt;

#[derive(Default)]
pub(super) struct Joined {
    file: Option<Arc<std::fs::File>>,
    len: u64,
    pub(super) count: usize,
}

impl Files {
    fn hold(&mut self, d: Descriptor, value: &[u8]) -> Result<()> {
        if self.items.contains_key(&d) {
            return Ok(());
        }
        let file = match &self.joined.file {
            Some(file) => file.clone(),
            None => self.joined.file.insert(Arc::new(tempfile::tempfile().map_err(runtime)?)).clone(),
        };
        let mut claim = Claim::disk(value.len() as u64)?;
        let start = self.joined.len;
        file.write_all_at(value, start).map_err(runtime)?;
        self.disk += std::mem::take(&mut claim.0);
        self.joined.len += value.len() as u64;
        self.joined.count += 1;
        self.items
            .insert(d, Arc::new(Item { value: Data::Joined(file, start), durable: Default::default() }));
        Ok(())
    }
}

impl Pool {
    /// Join the pages of one input. They have the same logical columns.
    pub fn join(&self, pages: &[RecordBatch]) -> Result<RecordBatch> {
        let first = pages.first().ok_or(Error::PlanStale)?.schema();
        if pages.iter().all(|page| page.schema_ref().fields() == first.fields()) {
            return arrow_select::concat::concat_batches(&first, pages).map_err(runtime);
        }
        let schema = tl_columns::common_schema(pages)?;
        let mut files = self.own.lock().map_err(|_| Error::PlanStale)?;
        let mut hold = |d, value: &[u8]| files.hold(d, value);
        let parts = pages.iter().map(|page| tl_columns::rebind(page, &schema, &mut hold));
        let parts = parts.collect::<Result<Vec<_>>>()?;
        arrow_select::concat::concat_batches(&schema, &parts).map_err(runtime)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{ArrayRef, BinaryArray, FixedSizeBinaryArray, ListArray, types::Int32Type};
    use arrow_schema::DataType;

    fn page(column: ArrayRef) -> RecordBatch {
        RecordBatch::try_from_iter_with_nullable([("v", column, true)]).unwrap()
    }

    fn list(values: ArrayRef, lengths: &[usize]) -> ArrayRef {
        let field = arrow_schema::Field::new_list_field(values.data_type().clone(), true);
        let offsets = arrow_buffer::OffsetBuffer::from_lengths(lengths.iter().copied());
        Arc::new(ListArray::new(Arc::new(field), offsets, values, None))
    }

    #[tokio::test]
    async fn inline_values_beside_descriptors_stay_readable() {
        // Regression: a small value in one block and a large one in another
        // could not be joined into one list argument.
        let large = tl_columns::blob_descriptor(&[7; 70_000]);
        let stored: ArrayRef =
            Arc::new(FixedSizeBinaryArray::try_from_iter([large.to_vec()].into_iter()).unwrap());
        let inline: ArrayRef =
            Arc::new(BinaryArray::from_iter([Some(&b"ab"[..]), None, Some(b""), Some(b"zz")]));
        for reversed in [false, true] {
            for nested in [false, true] {
                let mut pages = if nested {
                    // The first row lies outside the slice.
                    vec![page(list(inline.clone(), &[1, 0, 3])).slice(1, 2), page(list(stored.clone(), &[1]))]
                } else {
                    vec![page(inline.clone()), page(stored.clone())]
                };
                if reversed {
                    pages.reverse();
                }
                let pool = Pool::default();
                let joined = pool.join(&pages).unwrap();
                assert_eq!(joined.num_rows(), pages.iter().map(RecordBatch::num_rows).sum::<usize>());
                let seen: Vec<Descriptor> =
                    tl_columns::visible_blobs(joined.column(0)).map(|d| d.try_into().unwrap()).collect();
                assert!(seen.contains(&large));
                assert!(pool.lookup(&large).unwrap().is_none(), "stored values are not copied");
                let kept: &[&[u8]] = if nested { &[b"", b"zz"] } else { &[b"ab", b"", b"zz"] };
                assert_eq!(seen.len(), kept.len() + 1);
                for value in kept {
                    let d = tl_columns::blob_descriptor(value);
                    assert!(seen.contains(&d));
                    let read = pool.read(&d, 0..value.len() as u64).await.unwrap().unwrap();
                    assert_eq!(&read[..], *value);
                }
                assert_eq!(pool.own.lock().unwrap().items.len(), kept.len());
            }
        }
        // Equal layouts are joined as they are.
        let pool = Pool::default();
        let plain = pool.join(&[page(inline.clone()), page(inline.clone())]).unwrap();
        assert_eq!(plain.column(0).data_type(), &DataType::Binary);
        let numbers: ArrayRef = Arc::new(arrow_array::PrimitiveArray::<Int32Type>::from(vec![1, 2]));
        assert_eq!(pool.join(&[page(numbers.clone()), page(numbers)]).unwrap().num_rows(), 4);
        assert!(pool.own.lock().unwrap().items.is_empty());
    }
}
