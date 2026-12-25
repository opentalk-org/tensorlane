//! Copy a whole table without evaluating anything. Its values keep the layout
//! they are stored in, so a large value stays a descriptor of any type.
use crate::{Batches, CatalogView, input::Reader, types};
use arrow_array::RecordBatch;
use futures::{Stream, StreamExt};
use std::sync::Arc;
use tl_core::{Error, Result, invalid};
use tl_graph::Schema;
use tl_work::Scan;

/// The rows of one bound table: its user columns, then `_pos` and `_id`.
pub fn export<B>(
    view: &CatalogView,
    table: &str,
    read: impl Fn(Scan<'_>) -> B + Send + Sync + 'static,
) -> Result<(Schema, Batches)>
where
    B: Stream<Item = Result<RecordBatch>> + Send + 'static,
{
    let (root, input) =
        view.tables.get(table).ok_or_else(|| invalid(format!("unknown SQL input {table}")))?;
    let fields = &input.fields;
    let mut columns =
        (0..fields.len()).filter(|&i| tl_graph::system_type(&fields[i].name).is_none()).collect::<Vec<_>>();
    for (name, _) in tl_graph::ROW_COLUMNS {
        columns.push(fields.iter().position(|field| field.name == name).ok_or(Error::PlanStale)?);
    }
    let schema = columns.iter().map(|&i| fields[i].clone()).collect::<Schema>();
    let read: Reader = Arc::new(move |scan| read(scan).boxed());
    let rows = match &input.aligned {
        Some(layout) if layout.root() == root => {
            let native = Arc::new(types::bound(input)?.project(&columns).map_err(tl_core::runtime)?);
            layout.open(&native, &columns, &read)?
        }
        Some(_) => return Err(invalid("wrong SQL row root")),
        None => read(Scan { root, schema: fields, projection: &columns }),
    };
    let rows = Batches::new(types::arrow(&schema)?, rows);
    Ok((schema, rows))
}
