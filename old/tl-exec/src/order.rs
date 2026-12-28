//! Closed groups keep canonical domain and key positions. Only value
//! projections move, with a single permutation per aligned input domain.
use super::groups::rows;
use arrow_array::{RecordBatch, UInt32Array};
use tl_core::{Map, Result, invalid, runtime};
use tl_graph::{Arg, CallSpec, Delivery, InvocationScope, SlotKey};

type Pages = Map<SlotKey, RecordBatch>;
pub(super) type Order = Map<SlotKey, Vec<u32>>;

// Link the slots of each scope in canonical order, then walk each list
// once in delivery order. Membership comes from the same pass that verifies
// the worker's grouped output keys. No key re-encoding or row sort.
fn within(scope: InvocationScope, memberships: Option<&[u32]>, arrival: Vec<u32>) -> Result<UInt32Array> {
    let parent = |i: usize| -> Result<usize> {
        Ok(match scope {
            InvocationScope::Window { keys: 0, count } => i / count as usize,
            InvocationScope::Ranks { count, .. } => i % count as usize,
            _ => *memberships.and_then(|ids| ids.get(i)).ok_or_else(|| invalid("missing group membership"))?
                as usize,
        })
    };
    let n = arrival.len();
    let mut heads = Vec::new();
    let mut indices = vec![0; n];
    for ordinal in (0..n).rev() {
        let group = parent(ordinal)?;
        if heads.len() <= group {
            heads.resize(group + 1, u32::MAX);
        }
        indices[ordinal] = std::mem::replace(&mut heads[group], ordinal as u32);
    }
    let mut seen = vec![false; n];
    for source in arrival {
        let i = source as usize;
        if i >= n || std::mem::replace(&mut seen[i], true) {
            return Err(invalid("invalid scope delivery order"));
        }
        let head = &mut heads[parent(i)?];
        *head = std::mem::replace(&mut indices[*head as usize], source);
    }
    Ok(indices.into())
}

pub(super) fn apply(call: &CallSpec, pages: &mut Pages, memberships: &Order, order: Order) -> Result<()> {
    if order.is_empty() {
        return Ok(());
    }
    let mut positions = Map::new();
    for (domain, sequence) in order {
        if sequence.len() != rows(pages, &domain)? {
            return Err(invalid("incomplete scope delivery order"));
        }
        let indices = within(call.scope, memberships.get(&domain).map(Vec::as_slice), sequence)?;
        positions.insert(domain, indices);
    }
    for arg in call.args.values() {
        if let Arg::Input { domain, value, delivery: Delivery::List | Delivery::Iterator } = arg
            && let Some(indices) = positions.get(domain)
        {
            for slot in value.slots() {
                let batch = pages.get_mut(slot).ok_or_else(|| invalid("missing ordered projection"))?;
                *batch = arrow_select::take::take_record_batch(batch, indices).map_err(runtime)?;
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn restricts_the_permutation_to_window_and_group_members() {
        let window = InvocationScope::Window { keys: 0, count: 2 };
        let delivery = vec![6, 4, 5, 1, 2, 0, 3];
        let index = within(window, None, delivery.clone()).unwrap();
        assert_eq!(index.values(), &[1, 0, 2, 3, 4, 5, 6]);
        let groups = vec![0, 0, 1, 0, 1, 0, 1];
        let grouped = within(InvocationScope::Keyed { keys: 1 }, Some(&groups), delivery).unwrap();
        assert_eq!(grouped.values(), &[5, 1, 6, 0, 4, 3, 2]);
        assert!(within(window, None, vec![1, 1]).is_err());
        assert!(within(window, None, vec![1, 2]).is_err());
    }

    #[test]
    fn compares_every_short_permutation_to_direct_group_gather() {
        let cases = [
            (InvocationScope::Window { keys: 0, count: 3 }, [0, 0, 0, 1, 1]),
            (
                InvocationScope::Ranks { count: 2, assignment: tl_graph::RankAssignment::RoundRobinV1 },
                [0, 1, 0, 1, 0],
            ),
            (InvocationScope::Keyed { keys: 1 }, [2, 0, 2, 0, 4]),
            (InvocationScope::Window { keys: 1, count: 2 }, [0, 2, 0, 1, 1]),
        ];
        for (scope, ids) in cases {
            for mut ordinal in 0..120 {
                let mut arrival = vec![0, 1, 2, 3, 4];
                for end in (1..=5).rev() {
                    arrival.swap(ordinal % end, end - 1);
                    ordinal /= end;
                }
                let mut expected = [0; 5];
                for group in 0..=4 {
                    let mut source = arrival.iter().filter(|&&i| ids[i as usize] == group);
                    for (n, &key) in ids.iter().enumerate() {
                        if key == group {
                            expected[n] = *source.next().unwrap();
                        }
                    }
                    assert!(source.next().is_none());
                }
                let actual = within(scope, Some(&ids), arrival).unwrap();
                assert_eq!(actual.values(), &expected);
            }
        }
    }
}
