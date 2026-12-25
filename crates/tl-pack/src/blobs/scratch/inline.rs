//! Keep small worker returns inline when the entire visible leaf has one
//! representation. Conversion happens only after invocation validation.
use super::*;
use arrow_array::{Array, ArrayRef, BinaryArray, cast::AsArray};
use arrow_schema::DataType;

impl WorkerBlobs<'_> {
    /// Capture bytes sent on the worker channel. An input descriptor already
    /// in this invocation's scope remains valid without a new upload.
    pub async fn capture(&mut self, data: Bytes) -> Result<Descriptor> {
        if data.len() > 65536 || self.is_temp() || self.pool.is_none() {
            return self.upload(data).await;
        }
        let d = tl_columns::blob_descriptor(&data);
        if self.register(d)? {
            let staged = {
                let mut files = self.pool.as_ref().unwrap().own.lock().map_err(|_| Error::PlanStale)?;
                if files.items.contains_key(&d) {
                    true
                } else if files.memory + data.len() <= POOL_MEMORY
                    && files.items.len() < 65_536
                    && memory(data.len())
                {
                    files.memory += data.len();
                    let item = Item { value: Data::Memory(data.clone()), durable: Default::default() };
                    files.items.insert(d, Arc::new(item));
                    true
                } else {
                    false
                }
            };
            if !staged {
                self.stage(d, data).await?;
            }
        }
        Ok(d)
    }
}

impl Pool {
    fn inline_leaf(&self, array: &ArrayRef, remaining: &mut usize) -> Result<Option<ArrayRef>> {
        let Some(values) = array.as_fixed_size_binary_opt().filter(|a| a.value_length() == 52) else {
            return Ok(None);
        };
        let mut bytes = Vec::with_capacity(array.len());
        let mut size = 0usize;
        for value in values.iter() {
            let Some(d) = value else {
                bytes.push(None);
                continue;
            };
            let Some(item) = self.lookup(d.try_into().map_err(|_| Error::PlanStale)?)? else {
                return Ok(None);
            };
            let Data::Memory(body) = &item.value else { return Ok(None) };
            size += body.len();
            if body.len() > 65536 || size > *remaining {
                return Ok(None);
            }
            bytes.push(Some(body.clone()));
        }
        if bytes.iter().all(Option::is_none) {
            return Ok(None);
        }
        *remaining -= size;
        Ok(Some(Arc::new(BinaryArray::from_iter(bytes))))
    }

    pub(super) fn inline(&self, batch: &mut RecordBatch) -> Result<()> {
        let mut remaining = 16 << 20;
        let mut changed = None;
        for (i, column) in batch.columns().iter().enumerate() {
            if let Some(array) = self.inline_leaf(column, &mut remaining)? {
                let (columns, fields) = changed
                    .get_or_insert_with(|| (batch.columns().to_vec(), batch.schema_ref().fields().to_vec()));
                columns[i] = array;
                fields[i] = Arc::new(fields[i].as_ref().clone().with_data_type(DataType::Binary));
            }
        }
        if let Some((columns, fields)) = changed {
            let schema =
                arrow_schema::Schema::new_with_metadata(fields, batch.schema_ref().metadata().clone());
            *batch = RecordBatch::try_new(Arc::new(schema), columns).map_err(runtime)?;
        }
        Ok(())
    }
}
