//! Bound a source table before any of its bytes are granted.
use crate::assignment::TableRoot;
use tl_core::{Result, invalid};
use tl_graph::Schema;
use tl_run::SourceTable;

pub(super) fn validate(schema: &Schema, pack: &SourceTable) -> Result<u64> {
    let len = pack.columns.iter().fold(0u64, |n, (_, size, _)| n.saturating_add(*size));
    let rows = pack.blocks.iter().copied().fold(0u64, u64::saturating_add);
    let live = pack.blocks.iter().filter(|n| **n != 0).count();
    let sparse = pack.next_id != rows;
    if schema.is_empty()
        || pack.keys.len() > 8192
        || pack.keys.len() as u64 != if schema.iter().any(|f| f.key) { rows } else { 0 }
        || pack.next_id > i64::MAX as u64
        || pack.positions.is_some() != sparse
        || pack.positions.as_ref().is_some_and(|ids| {
            ids.len() > 8192
                || ids.len() as u64 != rows
                || ids.last().is_some_and(|id| *id >= pack.next_id)
                || ids.windows(2).any(|p| p[0] >= p[1])
        })
        || pack.blocks.len() > 64
        || pack.blocks.iter().any(|&r| r > TableRoot::BLOCK_ROWS as u64 || !sparse && r == 0)
        || schema.len().saturating_mul(pack.blocks.len()) > 256
        || pack.columns.len() != schema.len() * live
        || pack.columns.iter().any(|(id, size, sum)| {
            *size == 0 || blake3::Hash::from_hex(&id.0).is_err() || blake3::Hash::from_hex(sum).is_err()
        })
        || len > 64 << 20
    {
        return Err(invalid("expected a valid source within transfer budget"));
    }
    Ok(len)
}
