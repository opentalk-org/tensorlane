//! Put the content of blob columns into the store, and descriptors in its place.
use std::sync::Arc;

use arrow_array::builder::FixedSizeBinaryBuilder;
use arrow_array::cast::AsArray;
use arrow_array::{Array, ArrayRef, ListArray, StructArray};
use arrow_buffer::NullBuffer;
use arrow_schema::{DataType as D, Field};
use bytes::Bytes;
use futures_util::future::BoxFuture;
use tl_core::{Result, runtime};

use super::super::blobs::Blobs;

/// `array` in the layout of `to`, which differs only where blobs are. Rows that `hidden` masks belong to records
/// that are null, and store nothing.
pub(super) fn store<'a>(
    array: &'a ArrayRef,
    to: &'a Field,
    hidden: Option<NullBuffer>,
    blobs: &'a Blobs,
) -> BoxFuture<'a, Result<ArrayRef>> {
    Box::pin(async move {
        let nulls = array.nulls().cloned();
        let hidden = NullBuffer::union(hidden.as_ref(), nulls.as_ref());
        Ok(match (array.data_type(), to.data_type()) {
            (from, to) if from == to => array.clone(),
            (D::Binary, D::FixedSizeBinary(52)) => {
                let contents = array.as_binary::<i32>();
                let mut descriptors = FixedSizeBinaryBuilder::with_capacity(contents.len(), 52);
                for row in 0..contents.len() {
                    if hidden.as_ref().is_some_and(|hidden| hidden.is_null(row)) {
                        descriptors.append_null();
                        continue;
                    }
                    let content = Bytes::copy_from_slice(contents.value(row));
                    descriptors.append_value(blobs.write(content).await?).map_err(runtime)?;
                }
                Arc::new(descriptors.finish())
            }
            (D::List(_), D::List(item)) => {
                let list = array.as_list::<i32>();
                let values = store(list.values(), item, None, blobs).await?;
                let list = ListArray::try_new(item.clone(), list.offsets().clone(), values, nulls);
                Arc::new(list.map_err(runtime)?)
            }
            (D::Struct(_), D::Struct(fields)) => {
                let mut columns = Vec::with_capacity(fields.len());
                for (column, field) in array.as_struct().columns().iter().zip(fields) {
                    columns.push(store(column, field, hidden.clone(), blobs).await?);
                }
                Arc::new(StructArray::try_new(fields.clone(), columns, nulls).map_err(runtime)?)
            }
            (from, to) => return Err(runtime(format!("{from} values cannot hold blobs of {to}"))),
        })
    })
}
