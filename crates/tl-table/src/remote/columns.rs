//! Signed reads for one block's allowed columns.
use crate::{overlay::OverlayColumns, remote::*};
use tl_db::Transaction;
use tl_owner::Payloads;

type Reads = Map<usize, Vec<ReadGrant>>;

pub(super) fn issue<S: ObjectStore>(
    payloads: &Payloads<S>,
    tx: &dyn Transaction,
    block: &crate::table::Block,
    schema: &tl_graph::Schema,
    allow: impl Fn(usize) -> bool,
    remaining: &mut usize,
    approved: &mut Set<Hash>,
) -> Result<(Reads, OverlayColumns)> {
    let mut columns = Map::new();
    let mut slices = Map::new();
    if block.columns.len() != schema.len() {
        return Err(Error::PlanStale);
    }
    for (i, field) in schema.iter().enumerate() {
        if !allow(i) {
            continue;
        }
        let ids = block.sources(i);
        if let Some(overlay) = block.slices.get(&i) {
            if field.ty.holds_descriptors() {
                return Err(invalid("joined blob projections require materialized descriptors"));
            }
            *remaining = remaining
                .checked_sub(ids.len().saturating_sub(1))
                .ok_or_else(|| invalid("too many signed overlay ranges"))?;
            slices.insert(i, overlay.clone());
        }
        let mut grants = Vec::new();
        for id in ids {
            if field.ty.holds_descriptors() {
                approved.insert(id.0.clone());
            }
            let p = tl_owner::payload_location(tx, id)?;
            let end = p.offset.checked_add(p.len).ok_or(Error::PlanStale)?;
            grants.push(ReadGrant::extent(payloads.objects(), &p, p.offset..end)?);
        }
        columns.insert(i, grants);
    }
    Ok((columns, slices))
}

pub(super) fn fixed_width(ty: &tl_graph::TypeSpec) -> bool {
    use tl_graph::TypeSpec::*;
    match ty {
        Nullable(inner) => fixed_width(inner),
        ty => matches!(ty, Int | Float | Timestamp | Bool),
    }
}
