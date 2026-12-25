//! Preserve the positions seen since each direct consumer's last publication.
//! The planner still checks the exact projected versions before using a mask.
use crate::commits::Entry;
use serde::{Deserialize, Serialize};
use tl_catalog::{ProbeResult, ProbeSpec, TableRoot};
use tl_core::{Error, Hash, Map, Result, Set};
use tl_db::{Transaction, encode};
use tl_graph::NodeId;
use tl_table::{GroupDelta, Position, Table};
use tl_work::WorkIndex;

#[derive(Serialize, Deserialize)]
pub struct ChangeObserver {
    columns: Vec<usize>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(super) grouping: Vec<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    detail: Option<(Hash, usize)>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pending: Option<(Hash, WorkIndex)>,
}

impl ChangeObserver {
    pub(super) fn new(columns: Vec<usize>) -> Self {
        Self { columns, grouping: Vec::new(), pending: None, detail: None }
    }

    pub(super) fn estimated_size(&self) -> usize {
        self.detail.as_ref().map_or(0, |(_, bytes)| *bytes)
            + if self.pending.is_some() { 256 } else { 0 }
            + (self.columns.len() + self.grouping.len()) * 8
    }

    fn groups(&mut self, tx: &dyn Transaction, edit: &GroupDelta, budget: &mut usize) -> Result<()> {
        let Some((_, union)) = edit.groups.iter().find(|(cols, _)| *cols == self.grouping) else {
            self.pending = None;
            self.detail = None;
            return Ok(());
        };
        // Check patch coverage before taking/wiping existing state so we can
        // fall back to unioning the prior bucket mask when cell detail is absent.
        let patch_ok = edit.patch.as_ref().filter(|patch| {
            !self.columns.iter().any(|field| !patch.fields.contains(field))
                && patch.keys.contains_key(&self.grouping)
        });
        let Some(patch) = patch_ok else {
            self.detail = None;
            self.pending = union_buckets(tx, self.pending.take(), union)?;
            return Ok(());
        };
        let keys = &patch.keys[&self.grouping];
        let previous = self.pending.take();
        let detail = self.detail.take();
        let previous = match previous {
            Some((original, mask))
                if mask.generation == union.generation || crate::entry::table_live(tx, &original)? =>
            {
                Some((original, mask))
            }
            _ => None,
        };
        let mut rows = Map::new();
        if previous.is_some() {
            // An earlier insert, delete or large edit left only its buckets.
            let Some((page, _)) = detail else {
                self.pending = union_buckets(tx, previous, union)?;
                return Ok(());
            };
            for row in tl_owner::load_page::<Vec<Row>>(tx, &page)? {
                rows.insert(row.at, row);
            }
        }
        let prior_keys = endpoints(&rows);
        for (&at, cells) in &patch.cells {
            let (before, after) = keys.get(&at).ok_or(Error::PlanStale)?;
            for (&field, (old, new)) in cells {
                if self.columns.binary_search(&field).is_err() {
                    continue;
                }
                let row = rows.entry(at).or_insert_with(|| Row {
                    at,
                    first: before.clone(),
                    last: after.clone(),
                    original: Map::new(),
                });
                row.last.clone_from(after);
                if row.original.entry(field).or_insert_with(|| old.clone()) == new {
                    row.original.remove(&field);
                }
            }
        }
        rows.retain(|_, row| !row.original.is_empty());
        if rows.is_empty() {
            return Ok(());
        }
        let bytes = encode(&rows.values().collect::<Vec<_>>())?;
        if bytes.len() > *budget {
            return Ok(());
        }
        *budget -= bytes.len();
        self.detail = Some((tl_owner::save_page_bytes(tx, &bytes)?, bytes.len()));
        self.pending = Some(if let Some((original, mask)) = previous {
            let keys = endpoints(&rows);
            let current =
                if keys == prior_keys { mask } else { tl_owner::select_buckets(tx, keys, union.generation)? };
            (original, current)
        } else {
            let mask = edit
                .projected_groups
                .iter()
                .find(|((keys, fields), _)| *keys == self.grouping && *fields == self.columns)
                .map_or(union, |(_, mask)| mask);
            (edit.before.content.clone(), mask.clone())
        });
        Ok(())
    }
}

// A union would retain intermediate keys after two moves. Keep only the
// original value of each still-changed field and the two endpoint keys.
#[derive(Serialize, Deserialize)]
struct Row {
    at: Position,
    first: Hash,
    last: Hash,
    original: Map<usize, Hash>,
}

fn endpoints(rows: &Map<Position, Row>) -> Set<Hash> {
    rows.values().flat_map(|row| [row.first.clone(), row.last.clone()]).collect()
}

/// Add the buckets of another edit to those already waiting, if any wait.
fn union_buckets(
    tx: &dyn Transaction,
    pending: Option<(Hash, WorkIndex)>,
    next: &WorkIndex,
) -> Result<Option<(Hash, WorkIndex)>> {
    let Some((original, prior)) = pending else { return Ok(None) };
    if !can_union(tx, &original, &prior, next)? {
        return Ok(None);
    }
    Ok(tl_owner::merge_selections(tx, &prior, next)?.map(|mut merged| {
        merged.generation = next.generation;
        (original, merged)
    }))
}

fn can_union(tx: &dyn Transaction, original: &str, prior: &WorkIndex, next: &WorkIndex) -> Result<bool> {
    if prior.generation == next.generation {
        return Ok(true);
    }
    crate::entry::table_live(tx, original)
}

pub(super) fn advance(
    tx: &dyn Transaction,
    observers: &mut Map<NodeId, ChangeObserver>,
    edit: Option<&GroupDelta>,
    root: &TableRoot,
) -> Result<()> {
    // Share one encoded page's worth of new detail fairly across observers
    // touched by this edit. Untouched observers keep their existing state.
    let active_groups = edit.map_or(0, |edit| {
        observers
            .values()
            .filter(|observer| {
                !observer.grouping.is_empty()
                    && edit.before.rows <= root.rows
                    && edit.before.rows == root.rows
                    && (edit.tail.is_some()
                        || edit.append
                        || observer
                            .columns
                            .iter()
                            .any(|&c| edit.before.columns.get(c) != root.columns.get(c)))
            })
            .count()
    });
    let fair_share = tl_owner::MAX_PAGE
        .checked_div(active_groups)
        .map_or(tl_owner::MAX_PAGE, |s| s.clamp(16_384, tl_owner::MAX_PAGE));
    let mut remaining_budget = tl_owner::MAX_PAGE;
    for observer in observers.values_mut() {
        if let Some(edit) = edit
            && edit.before.rows != root.rows
            && !observer.grouping.is_empty()
        {
            // Every inserted and deleted member affects its bucket, including
            // when only the first-occurrence order changes. Position masks
            // are unsafe after deletion, but key identities remain valid.
            observer.detail = None;
            let previous = observer.pending.take();
            if let Some((_, mask)) = edit.groups.iter().find(|(cols, _)| *cols == observer.grouping) {
                observer.pending = match previous {
                    Some((original, prior)) if can_union(tx, &original, &prior, mask)? => {
                        tl_owner::merge_selections(tx, &prior, mask)?.map(|mut merged| {
                            merged.generation = mask.generation;
                            (original, merged)
                        })
                    }
                    _ => Some((edit.before.content.clone(), mask.clone())),
                };
            }
            continue;
        }
        let Some(edit) = edit.filter(|d| d.before.rows <= root.rows) else {
            observer.pending = None;
            observer.detail = None;
            continue;
        };
        let fields = observer
            .columns
            .iter()
            .copied()
            .filter(|&c| match &edit.tail {
                Some((changed, _)) => changed.contains(&c),
                None => edit.before.columns.get(c) != root.columns.get(c),
            })
            .collect::<Vec<_>>();
        if fields.is_empty() && edit.tail.is_none() && !edit.append {
            // Untouched observer: preserve its pending mask and detail.
            continue;
        }
        if !observer.grouping.is_empty() {
            let mut observer_budget = remaining_budget.min(fair_share);
            let before = observer_budget;
            observer.groups(tx, edit, &mut observer_budget)?;
            remaining_budget = remaining_budget.saturating_sub(before - observer_budget);
            continue;
        }
        let mask =
            edit.columns.iter().find(|(cols, _)| *cols == fields).map_or(&edit.selection, |(_, index)| index);
        let merged;
        let mask = match &edit.tail {
            None => mask,
            Some((_, tail)) if fields.is_empty() => tail,
            Some((_, tail)) => {
                let Some(both) = tl_owner::merge_selections(tx, mask, tail)? else {
                    observer.pending = None;
                    continue;
                };
                merged = both;
                &merged
            }
        };
        observer.pending = match observer.pending.take() {
            Some((original, previous)) if can_union(tx, &original, &previous, mask)? => {
                if original == root.content {
                    None
                } else {
                    tl_owner::merge_selections(tx, &previous, mask)?.map(|mut merged| {
                        merged.generation = mask.generation;
                        (original, merged)
                    })
                }
            }
            _ => Some((edit.before.content.clone(), mask.clone())),
        };
    }
    Ok(())
}

pub fn collect_pending(
    tx: &dyn Transaction,
    id: &NodeId,
    entry: &Entry,
    spec: &ProbeSpec,
    facts: &mut ProbeResult,
) -> Result<()> {
    let Some(change) = &entry.delta else { return Ok(()) };
    // A mixed edit has no producer-wide mask. Even immediate observers
    // need their projected prefix unioned with the complete suffix.
    let mixed = !change.append
        && entry
            .node
            .tables
            .get("")
            .and_then(|t| t.root.as_ref())
            .is_some_and(|root| root.domain != change.before.domain);
    let mut roots = Map::new();
    for (consumer, observer) in &entry.observers {
        let Some((original, mask)) = &observer.pending else { continue };
        if (mixed || change.append && !observer.grouping.is_empty() || original != &change.before.content)
            && spec.nodes.contains(consumer)
        {
            let live = mask.generation == facts.epoch || crate::entry::table_live(tx, original)?;
            if !live {
                continue;
            }
            if !roots.contains_key(original) {
                let base = if original == &change.before.content {
                    change.before.clone()
                } else {
                    Table::open(tx, original)?.root
                };
                roots.insert(original, base);
            }
            let mut restamped = mask.clone();
            restamped.generation = facts.epoch;
            let target = if observer.grouping.is_empty() {
                &mut facts.accumulated
            } else {
                &mut facts.accumulated_buckets
            };
            target.insert(consumer.clone(), (id.clone(), roots[original].clone(), restamped));
        }
    }
    Ok(())
}

#[test]
fn group_detail_caps_keep_the_immediate_mask() -> Result<()> {
    use tl_db::{Backend, Database};
    use tl_graph::LineageId;
    use tl_table::{Groups, register_groups};
    use tl_work::UnitKey;

    let dir = tempfile::tempdir().unwrap();
    let db = Backend::connect(dir.path(), true)?;
    let source = LineageId("source".into());
    let projected = vec![1, 2, 3];
    db.transaction(true, |tx| {
        register_groups(tx, &source, vec![1], projected.clone())?;
        // Exercise the exact per-edit capture budget: 1 extra cell fits, 2 exceed.
        let per_row_slots = 3usize;
        let full_rows = tl_stream::PATCH_BUDGET / per_row_slots;
        let leftover = tl_stream::PATCH_BUDGET - full_rows * per_row_slots;
        let rows: Vec<_> = (0..full_rows as u64).collect();
        let mask = tl_owner::save_selection(tx, [(UnitKey::Chunk("block".into()), rows.clone())], 1)?;
        for extra in [leftover, leftover + 1] {
            let mut groups = Groups::load(tx, &source, true)?;
            let pair = |_, _| Ok(("a".repeat(64), "b".repeat(64)));
            let flags = vec![true; full_rows];
            groups.capture(0, 2, &rows, &flags, pair)?;
            groups.capture(0, 3, &rows[..extra], &flags[..extra], pair)?;
            for _ in 0..2 {
                groups.track(0, &rows, &Map::new(), |_| Ok(vec!["c".repeat(64); full_rows]))?;
            }
            let mut delta = GroupDelta {
                before: TableRoot::default(),
                append: false,
                tail: None,
                selection: mask.clone(),
                columns: Vec::new(),
                groups: Vec::new(),
                projected_groups: Vec::new(),
                patch: None,
            };
            groups.save(tx, 1, &mut delta)?;
            assert_eq!(delta.groups[0].1.units, 1);
            assert_eq!(delta.patch.is_some(), extra == leftover, "wrong capture limit");
            let mut observer = ChangeObserver::new(projected.clone());
            observer.grouping = vec![1];
            let mut budget = tl_owner::MAX_PAGE;
            observer.groups(tx, &delta, &mut budget)?;
            if extra == leftover + 1 {
                assert!(observer.pending.is_none());
                continue;
            }
            // A 21,845-row patch exceeds MAX_PAGE (64 KiB), so detail is skipped.
            assert!(observer.pending.is_none() && observer.detail.is_none());
        }
        // Exercise the exact MAX_PAGE byte-limit boundary with a small patch.
        let small = vec![0u64, 1, 2, 3];
        let small_mask = tl_owner::save_selection(tx, [(UnitKey::Chunk("block".into()), small.clone())], 1)?;
        let mut groups = Groups::load(tx, &source, true)?;
        let pair = |_, _| Ok(("a".repeat(64), "b".repeat(64)));
        let flags = vec![true; small.len()];
        groups.capture(0, 2, &small, &flags, pair)?;
        for _ in 0..2 {
            groups.track(0, &small, &Map::new(), |_| Ok(vec!["c".repeat(64); small.len()]))?;
        }
        let mut delta = GroupDelta {
            before: TableRoot::default(),
            append: false,
            tail: None,
            selection: small_mask,
            columns: Vec::new(),
            groups: Vec::new(),
            projected_groups: Vec::new(),
            patch: None,
        };
        groups.save(tx, 1, &mut delta)?;
        assert!(delta.patch.is_some());
        let mut observer = ChangeObserver::new(projected);
        observer.grouping = vec![1];
        let mut budget = tl_owner::MAX_PAGE;
        observer.groups(tx, &delta, &mut budget)?;
        let bytes = tl_owner::MAX_PAGE - budget;
        assert!(bytes > 0);
        budget = bytes;
        observer.groups(tx, &delta, &mut budget)?;
        assert_eq!(budget, 0, "rejected detail at the exact byte limit");
        budget = bytes - 1;
        observer.groups(tx, &delta, &mut budget)?;
        assert!(observer.pending.is_none() && observer.detail.is_none());
        Ok(())
    })
}
