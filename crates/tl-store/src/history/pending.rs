//! Preserve the positions seen since each direct consumer's last publication.
//! The planner still checks the exact projected versions before using a mask.
use super::{Delta, Entry, groups::Position};
use crate::{
    data::table,
    db::{Transaction, encode},
    pages, selections,
};
use serde::{Deserialize, Serialize};
use tl_catalog::{ProbeResult, ProbeSpec, TableRoot};
use tl_core::{Error, Hash, Map, Result, Set};
use tl_graph::NodeId;
use tl_work::WorkIndex;

#[derive(Serialize, Deserialize)]
pub(super) struct Observer {
    columns: Vec<usize>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(super) grouping: Vec<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    detail: Option<(Hash, usize)>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pending: Option<(Hash, WorkIndex)>,
}

impl Observer {
    pub(super) fn new(columns: Vec<usize>) -> Self {
        Self { columns, grouping: Vec::new(), pending: None, detail: None }
    }

    fn groups(&mut self, tx: &dyn Transaction, edit: &Delta, budget: &mut usize) -> Result<()> {
        let previous = self.pending.take();
        let detail = self.detail.take();
        let Some(patch) = &edit.patch else { return Ok(()) };
        if self.columns.iter().any(|field| !patch.fields.contains(field)) {
            return Ok(());
        }
        let Some(keys) = patch.keys.get(&self.grouping) else { return Ok(()) };
        let Some((_, union)) = edit.groups.iter().find(|(cols, _)| *cols == self.grouping) else {
            return Ok(());
        };
        let previous = previous.filter(|(_, mask)| mask.generation == union.generation);
        let mut rows = Map::new();
        if previous.is_some() {
            let Some((page, _)) = detail else { return Ok(()) };
            for row in pages::load::<Vec<Row>>(tx, &page)? {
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
        self.detail = Some((pages::save_bytes(tx, &bytes)?, bytes.len()));
        self.pending = Some(if let Some((original, mask)) = previous {
            let keys = endpoints(&rows);
            let current =
                if keys == prior_keys { mask } else { selections::buckets(tx, keys, union.generation)? };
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

pub(super) fn advance(
    tx: &dyn Transaction,
    observers: &mut Map<NodeId, Observer>,
    edit: Option<&Delta>,
    root: &TableRoot,
) -> Result<()> {
    // Share one encoded page's worth of detail across all observers of
    // this source. Overflow drops only the optional cumulative proof.
    let mut budget = pages::MAX_PAGE;
    for observer in observers.values_mut() {
        let Some(edit) = edit.filter(|d| observer.grouping.is_empty() || (!d.append && d.tail.is_none()))
        else {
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
            if let Some((_, bytes)) = observer.detail {
                if bytes > budget {
                    observer.detail = None;
                    observer.pending = None;
                } else {
                    budget -= bytes;
                }
            }
            continue;
        }
        if !observer.grouping.is_empty() {
            observer.groups(tx, edit, &mut budget)?;
            continue;
        }
        let mask =
            edit.columns.iter().find(|(cols, _)| *cols == fields).map_or(&edit.selection, |(_, index)| index);
        let merged;
        let mask = match &edit.tail {
            None => mask,
            Some((_, tail)) if fields.is_empty() => tail,
            Some((_, tail)) => {
                let Some(both) = selections::union(tx, mask, tail)? else {
                    observer.pending = None;
                    continue;
                };
                merged = both;
                &merged
            }
        };
        observer.pending = match observer.pending.take() {
            Some((original, previous)) if previous.generation == mask.generation => {
                if original == root.content {
                    None
                } else {
                    selections::union(tx, &previous, mask)?.map(|merged| (original, merged))
                }
            }
            _ => Some((edit.before.content.clone(), mask.clone())),
        };
    }
    Ok(())
}

pub(super) fn collect(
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
        if (mixed || original != &change.before.content)
            && mask.generation == facts.epoch
            && spec.nodes.contains(consumer)
        {
            if !roots.contains_key(original) {
                let base = if original == &change.before.content {
                    change.before.clone()
                } else {
                    table(tx, original)?.root
                };
                roots.insert(original, base);
            }
            let target = if observer.grouping.is_empty() {
                &mut facts.accumulated
            } else {
                &mut facts.accumulated_buckets
            };
            target.insert(consumer.clone(), (id.clone(), roots[original].clone(), mask.clone()));
        }
    }
    Ok(())
}

#[test]
fn group_detail_caps_keep_the_immediate_mask() -> Result<()> {
    use super::groups::{Groups, register};
    use crate::db::{Backend, Database};
    use tl_graph::LineageId;
    use tl_work::UnitKey;

    let dir = tempfile::tempdir().unwrap();
    let db = Backend::connect(dir.path(), true)?;
    let source = LineageId("source".into());
    let projected = vec![1, 2, 3];
    db.transaction(true, |tx| {
        register(tx, &source, vec![1], projected.clone())?;
        // 85 changed values plus both key snapshots per row use 255 slots.
        // One more changed value fits the capture, two exceed it.
        let rows: Vec<_> = (0..85).collect();
        let mask = selections::selection(tx, [(UnitKey::Chunk("block".into()), rows.clone())], 1)?;
        for extra in [1, 2] {
            let mut groups = Groups::load(tx, &source, true)?;
            let pair = |_, _| Ok(("a".repeat(64), "b".repeat(64)));
            groups.capture(0, 2, &rows, &[true; 85], pair)?;
            groups.capture(0, 3, &rows[..extra], &[true; 2][..extra], pair)?;
            for _ in 0..2 {
                groups.track(0, &rows, &Map::new(), |_| Ok(vec!["c".repeat(64); 85]))?;
            }
            let mut delta = Delta {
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
            assert_eq!(delta.patch.is_some(), extra == 1, "wrong capture limit");
            let mut observer = Observer::new(projected.clone());
            observer.grouping = vec![1];
            let mut budget = pages::MAX_PAGE;
            observer.groups(tx, &delta, &mut budget)?;
            if extra == 2 {
                assert!(observer.pending.is_none());
                continue;
            }
            let bytes = pages::MAX_PAGE - budget;
            assert!(bytes > 0);
            budget = bytes;
            observer.groups(tx, &delta, &mut budget)?;
            assert_eq!(budget, 0, "rejected detail at the exact byte limit");
            budget = bytes - 1;
            observer.groups(tx, &delta, &mut budget)?;
            assert!(observer.pending.is_none() && observer.detail.is_none());
        }
        Ok(())
    })
}
