//! Calls of one actor keep their source order, also when an earlier call
//! waits for a table that is declared later or in another file.
use super::dependencies;
use crate::{Index, Item, Map, Set};

/// The actors that an expression calls, also through `fn` macros.
pub(super) fn called(idx: &Index, file: &str, collect: impl FnOnce(&mut Set<String>)) -> Set<String> {
    let mut refs = Set::new();
    collect(&mut refs);
    let mut pending: Vec<_> = refs.iter().map(|name| idx.resolve(file, name)).collect();
    let (mut seen, mut actors) = (Set::new(), Set::new());
    while let Some(name) = pending.pop() {
        let Some(item) = idx.defs.get(&name).filter(|_| seen.insert(name.clone())) else { continue };
        match item {
            Item::Op(_, _, Some(_), _) => {
                actors.insert(name);
            }
            Item::Fn(..) => {
                let mut refs = Set::new();
                dependencies(item, &mut refs);
                let file = crate::split(&name).0;
                pending.extend(refs.iter().map(|name| idx.resolve(file, name)));
            }
            _ => (),
        }
    }
    actors
}

/// Order each call of an actor after all earlier ones in its file, except
/// those that read its own result: they have to follow it.
pub(super) fn chain<'a>(readers: &mut [Vec<usize>], calls: impl Iterator<Item = (&'a str, Set<String>)>) {
    let mut sites = Map::<_, Vec<usize>>::new();
    for (i, (file, actors)) in calls.enumerate() {
        for actor in actors {
            let before = sites.entry((file, actor)).or_default();
            if !before.is_empty() {
                let after = reachable(readers, i);
                let mut open: Vec<_> = before.iter().copied().filter(|j| !after.contains(j)).collect();
                // The nearest call already follows every call before it but
                // the ones that read its result. Only those need own edges.
                while let Some(last) = open.pop() {
                    let after = if open.is_empty() { Set::new() } else { reachable(readers, last) };
                    readers[last].push(i);
                    open.retain(|j| after.contains(j));
                }
            }
            before.push(i);
        }
    }
}

fn reachable(readers: &[Vec<usize>], from: usize) -> Set<usize> {
    let (mut found, mut pending) = (Set::new(), vec![from]);
    while let Some(i) = pending.pop() {
        pending.extend(readers[i].iter().filter(|&&j| found.insert(j)));
    }
    found
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Every graph of four calls of one actor and two other steps, with up
    /// to one input each: the order is complete and never contradicts a read.
    #[test]
    fn calls_follow_all_earlier_ones_that_do_not_read_them() {
        const CALLS: usize = 4;
        const STEPS: usize = 6;
        for mut code in 0..(STEPS + 1).pow(CALLS as u32 + 1) {
            let mut readers = vec![Vec::new(); STEPS];
            for i in 0..=CALLS {
                let parent = code % (STEPS + 1);
                code /= STEPS + 1;
                if parent < STEPS && parent != i {
                    readers[parent].push(i);
                }
            }
            if (0..STEPS).any(|i| reachable(&readers, i).contains(&i)) {
                continue;
            }
            let reads = readers.clone();
            let calls = (0..STEPS).map(|i| {
                ("main.tlane", if i < CALLS { Set::from(["actor".to_owned()]) } else { Set::new() })
            });
            chain(&mut readers, calls);
            for i in 0..STEPS {
                assert!(!reachable(&readers, i).contains(&i), "cycle in {reads:?}");
            }
            for late in 0..CALLS {
                for early in 0..late {
                    let ordered = reachable(&readers, early).contains(&late);
                    assert!(ordered || reachable(&readers, late).contains(&early), "{reads:?}");
                    assert!(ordered || !direct(&reads, late, early), "{reads:?}");
                }
            }
        }
    }

    /// Whether source order must hold: no call up to `early` reads a result
    /// of a call from `late` on.
    fn direct(reads: &[Vec<usize>], late: usize, early: usize) -> bool {
        (late..4).all(|call| reachable(reads, call).iter().all(|&reader| reader > early))
    }
}
