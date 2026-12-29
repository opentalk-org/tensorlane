//! `@key` names the children of one parent, so each key may occur once per
//! logical scope and output table. Different parents may emit equal keys.
use arrow_array::{ArrayRef, RecordBatch};
use std::collections::HashSet;
use tl_core::{Map, Result, invalid};
use tl_graph::{CallSpec, PortId, Schema};

/// Column ordinals of the emitted key in each output, empty without a key.
pub(super) type Columns = Map<PortId, Vec<usize>>;

pub(super) fn columns(call: &CallSpec, outputs: &Map<PortId, Schema>) -> Result<Columns> {
    if call.key.is_empty() {
        return Ok(Columns::new());
    }
    let position = |schema: &Schema, name: &String| {
        schema
            .iter()
            .position(|field| field.name == *name)
            .ok_or_else(|| invalid("missing emitted key column"))
    };
    outputs
        .iter()
        .map(|(port, schema)| {
            Ok((port.clone(), call.key.iter().map(|name| position(schema, name)).collect::<Result<_>>()?))
        })
        .collect()
}

/// Keys that the open scope has emitted. Holds 16 bytes of a cryptographic
/// hash per child, whatever the length of the key.
#[derive(Default)]
pub(super) struct Emitted {
    seen: Map<PortId, HashSet<[u8; 16]>>,
    buffer: Vec<u8>,
}

impl Emitted {
    pub(super) fn open_scope(&mut self) {
        self.seen.values_mut().for_each(HashSet::clear);
    }

    pub(super) fn check(&mut self, columns: &Columns, port: &str, batch: &RecordBatch) -> Result<()> {
        let Some(columns) = columns.get(port) else { return Ok(()) };
        let columns: Vec<ArrayRef> = columns.iter().map(|&i| batch.column(i).clone()).collect();
        let seen = self.seen.entry(port.to_owned()).or_default();
        for row in 0..batch.num_rows() {
            // The encoding of group keys: signed zeros are equal, and null
            // and non-finite values are no identity.
            crate::groups::key(&columns, row, &mut self.buffer)
                .map_err(|_| invalid("emitted @key must be non-null and finite"))?;
            let mut hash = [0; 16];
            hash.copy_from_slice(&tl_core::raw_hash(&self.buffer)[..16]);
            if !seen.insert(hash) {
                return Err(invalid("duplicate emitted @key in one scope"));
            }
        }
        Ok(())
    }
}
