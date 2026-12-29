//! Group membership of closed collections, from their key columns alone.
use super::{Pages, key, rows};
use std::{collections::HashMap, sync::Arc};
use tl_core::{Map, Result, invalid, runtime};
use tl_graph::{CallSpec, SlotKey};

/// The keys in encounter order with their row counts over all domains.
/// `memberships` receives the ordinal of the key of every row.
pub(super) fn index(
    domains: &[&SlotKey],
    fields: usize,
    batches: &Pages,
    mut memberships: Option<&mut Map<SlotKey, Vec<u32>>>,
) -> Result<Vec<(Arc<[u8]>, u64)>> {
    let mut positions = HashMap::<Arc<[u8]>, usize>::new();
    let mut ordered = Vec::<(Arc<[u8]>, u64)>::new();
    let mut buffer = Vec::new();
    for &domain in domains {
        let n = rows(batches, domain)?;
        let columns = (0..fields)
            .map(|k| {
                batches
                    .get(&CallSpec::group_slot(domain, k))
                    .filter(|b| b.num_columns() == 1 && b.num_rows() == n)
                    .map(|b| b.column(0).clone())
                    .ok_or_else(|| invalid("missing group key"))
            })
            .collect::<Result<Vec<_>>>()?;
        let mut ids = memberships.as_deref_mut().map(|m| m.entry(domain.clone()).or_default());
        for i in 0..n {
            key(&columns, i, &mut buffer)?;
            let j = match positions.get(buffer.as_slice()) {
                Some(&j) => j,
                None => {
                    let j = ordered.len();
                    let bytes = Arc::<[u8]>::from(buffer.as_slice());
                    positions.insert(bytes.clone(), j);
                    ordered.push((bytes, 0));
                    j
                }
            };
            ordered[j].1 += 1;
            if let Some(ids) = ids.as_deref_mut() {
                ids.push(u32::try_from(j).map_err(runtime)?);
            }
        }
    }
    Ok(ordered)
}
