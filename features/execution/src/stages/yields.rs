//! Turning yielded records into table rows: `_id` from the record's key field or
//! `<parent or call>:<index>`, `_pos` from the parent's position then the yield index.

use std::collections::HashSet;

use arrow::array::RecordBatch;
use fg_core::{Error, Key, Result};
use fg_tables::{KEY_COLUMN, SystemColumns, key_array, with_system_columns};

use crate::runtime::Ctx;
use crate::util::{set_column, strings, u32s};

/// Columns of a yield entry that are bookkeeping, not record fields.
pub const ROW: &str = "__fg_row";
pub const INDEX: &str = "__fg_index";
pub const IDVAL: &str = "__fg_idval";

/// One output row per entry. `owner` gives, per entry, the parent `_id` (or call id),
/// its position prefix, and the cell/call key.
pub struct Owner<'a> {
    pub id: &'a str,
    pub pos: &'a [u64],
    pub key: Option<Key>,
    pub is_parent: bool,
}

pub fn rows_from_entries(
    entries: &RecordBatch,
    owners: &[Owner<'_>],
    table: &str,
    job: &str,
    call: Option<&str>,
) -> Result<RecordBatch> {
    let idx = u32s(entries, INDEX);
    let idval = strings(entries, IDVAL);
    let mut ids = Vec::with_capacity(owners.len());
    let mut seen = HashSet::with_capacity(owners.len());
    for (k, o) in owners.iter().enumerate() {
        let i = idx[k].unwrap_or(0);
        let id = idval[k].clone().unwrap_or_else(|| format!("{}:{i}", o.id));
        if !seen.insert(id.clone()) {
            return Err(Error::Definition(format!(
                "duplicate _id {id:?} in {table}: yielded records need distinct key fields (or key=None)"
            )));
        }
        ids.push(id);
    }
    let positions = owners.iter().zip(&idx).map(|(o, i)| {
        let mut p = o.pos.to_vec();
        p.push(i.unwrap_or(0) as u64);
        p
    });
    let keep: Vec<usize> = (0..entries.num_columns())
        .filter(|c| {
            let n = entries.schema().field(*c).name().clone();
            n != ROW && n != INDEX && n != IDVAL && n != KEY_COLUMN
        })
        .collect();
    let user = entries.project(&keep).map_err(Error::storage)?;
    let parents = owners
        .iter()
        .any(|o| o.is_parent)
        .then(|| owners.iter().map(|o| Some(o.id.to_string())).collect());
    let rows = with_system_columns(
        SystemColumns {
            ids,
            positions: positions.collect(),
            job: Some(job.to_string()),
            parents,
            call: call.map(str::to_string),
        },
        &user,
    )?;
    set_column(
        &rows,
        KEY_COLUMN,
        key_array(owners.iter().map(|o| o.key)),
        Default::default(),
    )
}

/// An op output table that got no rows still has the columns its yielded type declares, so
/// views and outside readers over it work.
pub(crate) async fn ensure_declared(
    ctx: &Ctx,
    table: &str,
    op: &fg_protocol::OpSpec,
) -> Result<()> {
    let Some(hex) = &op.yield_schema else {
        return Ok(());
    };
    if ctx.tables.latest(table).await?.is_some() {
        return Ok(());
    }
    let bytes = (0..hex.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(hex.get(i..i + 2).unwrap_or(""), 16))
        .collect::<std::result::Result<Vec<u8>, _>>()
        .map_err(|e| Error::Planning(format!("op {}: bad yield schema: {e}", op.name)))?;
    let declared = arrow::ipc::convert::try_schema_from_ipc_buffer(&bytes)
        .map_err(|e| Error::Planning(format!("op {}: bad yield schema: {e}", op.name)))?;
    let mut fields = fg_tables::system_fields();
    fields.push(arrow::datatypes::Field::new(
        "type",
        arrow::datatypes::DataType::Utf8,
        true,
    ));
    let user: Vec<_> = declared
        .fields()
        .iter()
        .filter(|f| !fields.iter().any(|s| s.name() == f.name()))
        .map(|f| f.as_ref().clone())
        .collect();
    fields.extend(user);
    ctx.tables
        .create_empty(
            table,
            std::sync::Arc::new(arrow::datatypes::Schema::new(fields)),
        )
        .await
}
