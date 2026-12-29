//! From the receipts of a stage to its outputs. Pure: the same receipts in any order give the same result.
use tl_core::{Map, Result, Set, invalid};
use tl_types::{
    Completion, PackReceipt, ParentOffset, PeerId, PortCompletion, PortOutput, PortRoutes, RouteRun,
    TableRoot, UnitKey,
};

/// Port of an operation that returns a single value.
const VALUE: &str = "value";

/// What a dispatched partition has to deliver.
#[derive(Clone, Debug, Default)]
pub(super) struct Expected {
    pub unit_key: UnitKey,
    /// Whether the output must be in the store. Temporary outputs only stream.
    pub durable: bool,
    /// Parent rows known so far: those asked for, and those of incomplete receipts.
    pub parents: Set<u64>,
    /// Parent rows that no attempt has finished yet.
    pub failed: Set<u64>,
    /// Parent rows that some attempt finished. Later attempts do not count them again.
    pub finished: Set<u64>,
    /// Rows of the latest attempt without parents, if it was not complete.
    pub lost_rows: u64,
    /// Number of the first attempt.
    pub first_attempt: u32,
    /// Attempts that were handed out, each with its worker.
    pub workers: Map<u32, PeerId>,
}

/// Ports that every partition of a stage reports, also empty ones. None means a single value.
pub(super) type Ports = Set<String>;

/// What a receipt says about one port.
#[derive(Clone, Copy)]
struct Delivered<'a> {
    rows: u64,
    parents: &'a [ParentOffset],
    runs: &'a [RouteRun],
}

/// The declared ports of `receipt` in order, or its single output. `None` for a port that it lacks.
fn delivered<'a>(ports: &Ports, receipt: &'a PackReceipt) -> Vec<Option<Delivered<'a>>> {
    if ports.is_empty() {
        return vec![Some(Delivered { rows: receipt.rows, parents: &receipt.parent_offsets, runs: &[] })];
    }
    let port = |name| {
        let output = receipt.union_routes.get(name)?;
        let PortRoutes { parent_offsets, runs } = &output.routes;
        Some(Delivered { rows: output.rows, parents: parent_offsets, runs })
    };
    ports.iter().map(port).collect()
}

/// One parent of a receipt over all of its ports.
pub(super) struct Parent {
    pub rows: u64,
    /// Whether every port has all of its rows.
    pub completed: bool,
    /// Position among the parents of the receipt.
    index: usize,
    /// Its first row in the emission order of all ports.
    start: u64,
}

pub(super) fn parents(ports: &Ports, receipt: &PackReceipt) -> Map<u64, Parent> {
    let found = delivered(ports, receipt);
    let listed = found.iter().flatten().map(|port| port.parents).max_by_key(|parents| parents.len());
    let mut start = 0;
    let parent = |(index, listed): (usize, &ParentOffset)| {
        let own = found.iter().map(|port| {
            let own = port.as_ref()?.parents.get(index)?;
            (own.parent_row == listed.parent_row).then_some(own)
        });
        let rows = own.clone().flatten().map(|own| own.child_len).sum();
        let completed = own.into_iter().all(|own| own.is_some_and(|own| own.completed));
        start += rows;
        (listed.parent_row, Parent { rows, completed, index, start: start - rows })
    };
    listed.into_iter().flatten().enumerate().map(parent).collect()
}

fn sum(rows: impl IntoIterator<Item = u64>) -> Option<u64> {
    rows.into_iter().try_fold(0_u64, u64::checked_add)
}

/// Whether `parents` are different ones and have `rows` rows together. None are fine for any output.
fn counts(parents: &[ParentOffset], rows: u64) -> bool {
    let distinct: Set<_> = parents.iter().map(|parent| parent.parent_row).collect();
    parents.is_empty()
        || distinct.len() == parents.len() && sum(parents.iter().map(|parent| parent.child_len)) == Some(rows)
}

/// Whether the runs of all ports together name each of `rows` rows once.
fn covers(ports: &[&PortOutput], rows: u64) -> bool {
    let mut runs: Vec<_> = ports.iter().flat_map(|port| &port.routes.runs).collect();
    if runs.is_empty() {
        return true;
    }
    runs.sort_unstable_by_key(|run| run.start);
    let end = runs
        .iter()
        .try_fold(0_u64, |end, run| end.checked_add(run.len).filter(|_| run.len > 0 && run.start == end));
    end == Some(rows)
        && ports.iter().all(|port| sum(port.routes.runs.iter().map(|run| run.len)) == Some(port.rows))
}

/// Refuse a receipt whose numbers contradict each other. It comes from another peer.
pub(super) fn check(receipt: &PackReceipt) -> Result<()> {
    let ports: Vec<_> = receipt.union_routes.values().collect();
    let sound = match ports.first() {
        None => counts(&receipt.parent_offsets, receipt.rows),
        Some(first) => {
            let listed = |port: &PortOutput| -> Vec<_> {
                port.routes.parent_offsets.iter().map(|p| (p.parent_row, p.completed)).collect()
            };
            let parents = listed(first);
            receipt.extents.is_empty()
                && receipt.parent_offsets.is_empty()
                && sum(ports.iter().map(|port| port.rows)) == Some(receipt.rows)
                && ports.iter().all(|port| counts(&port.routes.parent_offsets, port.rows))
                && ports.iter().all(|port| listed(port) == parents)
                && covers(&ports, receipt.rows)
        }
    };
    if sound {
        Ok(())
    } else {
        Err(invalid(format!("the receipt of stage {:?} contradicts itself", receipt.stage)))
    }
}

/// Whether the output of `receipt` is where its consumers look for it.
pub(super) fn is_stored(expected: &Expected, receipt: &PackReceipt) -> bool {
    receipt.durable || !expected.durable
}

/// Whether `receipt` alone delivers all of its partition. A retry of only the failed parents does not.
pub(super) fn is_complete(expected: &Expected, ports: &Ports, receipt: &PackReceipt) -> bool {
    let found = parents(ports, receipt);
    is_stored(expected, receipt)
        && ports.iter().all(|port| receipt.union_routes.contains_key(port))
        && found.values().all(|parent| parent.completed)
        && expected.parents.iter().all(|parent| found.contains_key(parent))
}

/// Rows of one port of a merged partition, numbered from 0.
#[derive(Clone, Default)]
struct Part {
    rows: u64,
    routes: PortRoutes,
}

impl Part {
    fn parent(&mut self, parent_row: u64, child_len: u64, completed: bool) {
        self.routes.parent_offsets.push(ParentOffset {
            parent_row,
            child_start: self.rows,
            child_len,
            completed,
        });
        self.rows += child_len;
    }

    fn run(&mut self, start: u64, len: u64) {
        match self.routes.runs.last_mut() {
            Some(last) if last.start + last.len == start => last.len += len,
            _ => self.routes.runs.push(RouteRun { start, len }),
        }
    }
}

/// One partition after its attempts are merged.
pub(super) struct Partition {
    /// As many as the declared ports, or one for a single value.
    ports: Vec<Part>,
    pub complete: bool,
}

/// Merge the attempts of one partition. A complete one stands alone. Otherwise each parent comes, with all
/// of its ports, from the latest attempt that finished it, as a retry may only run the parents that failed.
pub(super) fn merge<'a>(
    expected: &Expected,
    ports: &Ports,
    attempts: impl DoubleEndedIterator<Item = &'a PackReceipt>,
) -> Partition {
    let mut usable: Vec<_> = attempts.rev().filter(|receipt| is_stored(expected, receipt)).collect();
    let whole = usable.iter().find(|receipt| is_complete(expected, ports, receipt)).copied();
    if let Some(receipt) = whole {
        usable = vec![receipt];
    }
    let mut merged = vec![Part::default(); ports.len().max(1)];
    let found: Vec<_> =
        usable.iter().map(|receipt| (delivered(ports, receipt), parents(ports, receipt))).collect();
    if let Some((delivered, parents)) = found.first()
        && parents.is_empty()
        && expected.parents.is_empty()
    {
        // Without parents only a missing port makes an attempt incomplete. Its other rows are there.
        for (part, port) in merged.iter_mut().zip(delivered) {
            let Some(port) = port else { continue };
            *part = Part {
                rows: port.rows,
                routes: PortRoutes { runs: port.runs.to_vec(), ..Default::default() },
            };
        }
        return Partition { ports: merged, complete: whole.is_some() };
    }
    let all: Set<u64> = found.iter().flat_map(|(_, parents)| parents.keys()).copied().collect();
    let all = if whole.is_some() { all } else { all.union(&expected.parents).copied().collect() };
    let (mut total, mut complete) = (0, !all.is_empty());
    for row in all {
        let finished = found.iter().find_map(|(delivered, parents)| {
            parents.get(&row).filter(|parent| parent.completed).map(|parent| (delivered, parent))
        });
        let Some((delivered, parent)) = finished else {
            // Rows of an unfinished parent are not part of the output.
            merged.iter_mut().for_each(|part| part.parent(row, 0, false));
            complete = false;
            continue;
        };
        for (part, port) in merged.iter_mut().zip(delivered) {
            // A completed parent has all of its ports.
            let Some(port) = port else { continue };
            part.parent(row, port.parents[parent.index].child_len, true);
            let (from, to) = (parent.start, parent.start + parent.rows);
            let first = port.runs.partition_point(|run| run.start + run.len <= from);
            for run in port.runs[first..].iter().take_while(|run| run.start < to) {
                let start = run.start.max(from);
                part.run(total + start - from, (run.start + run.len).min(to) - start);
            }
        }
        total += parent.rows;
    }
    Partition { ports: merged, complete }
}

/// A completion that more partitions may join, and the rows that it has over all ports.
type Open = (Completion, u64);

/// Seal one completion per unit key. Partitions follow their numbers, and parents get consecutive ranges of
/// output rows over all partitions with the same key. Receipts are keyed by partition and attempt.
pub(super) fn fold(
    expected: &Map<u32, Expected>,
    ports: &Ports,
    receipts: &Map<(u32, u32), PackReceipt>,
) -> Vec<Completion> {
    let (mut order, mut sealed): (Vec<&UnitKey>, Map<&UnitKey, Open>) = Default::default();
    let names: Vec<&str> =
        if ports.is_empty() { vec![VALUE] } else { ports.iter().map(String::as_str).collect() };
    for (&partition, expected) in expected {
        let attempts = receipts.range((partition, 0)..=(partition, u32::MAX)).map(|(_, receipt)| receipt);
        let partition = merge(expected, ports, attempts);
        let key = &expected.unit_key;
        let (completion, total) = sealed.entry(key).or_insert_with(|| {
            order.push(key);
            let port =
                |name: &&str| PortCompletion { port: (*name).into(), table: TableRoot::default(), rows: 0 };
            let ports = names.iter().map(port).collect();
            (Completion { unit_key: key.clone(), ports, ..Completion::default() }, 0)
        });
        let parents = &partition.ports[0].routes.parent_offsets;
        let (scopes, completed) = if parents.is_empty() {
            (1, u64::from(partition.complete))
        } else {
            (parents.len() as u64, parents.iter().filter(|parent| parent.completed).count() as u64)
        };
        completion.scopes += scopes;
        completion.completed += completed;
        let base = *total;
        for (port, part) in completion.ports.iter_mut().zip(partition.ports) {
            let parents = part.routes.parent_offsets.into_iter();
            let parents = parents.map(|p| ParentOffset { child_start: port.rows + p.child_start, ..p });
            if ports.is_empty() {
                completion.parent_offsets.extend(parents);
            } else {
                let routes = completion.union_routes.entry(port.port.clone()).or_default();
                routes.parent_offsets.extend(parents);
                let runs = part.routes.runs.into_iter();
                routes.runs.extend(runs.map(|run| RouteRun { start: base + run.start, ..run }));
            }
            port.rows += part.rows;
            port.table.rows = port.rows;
            *total += part.rows;
        }
    }
    order.into_iter().filter_map(|key| sealed.remove(key)).map(|(completion, _)| completion).collect()
}

#[cfg(test)]
#[path = "fold_tests.rs"]
mod tests;
