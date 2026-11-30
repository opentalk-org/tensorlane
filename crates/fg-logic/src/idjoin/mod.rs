//! Commit validation: the streaming `_id` merge-join over sorted hashes, shared by the node's emit
//! dedupe and the coordinator's round, and the schema check.

use crate::merge::kway;
use arrow_schema::{DataType, Schema};
use fg_model::{ids::JobId, key::Key, pos::Pos};
use std::collections::{BTreeMap, BTreeSet};

/// One side of the join, oldest first: a committed `_id` run newer than the head the node probed,
/// or a part. `ids` are sorted by hash.
pub struct Side<'a> {
    pub job: JobId,
    pub ids: &'a [(Key, Pos)],
}

#[derive(Clone, PartialEq, Eq, Debug)]
pub enum Verdict {
    /// The id again within one side: emit dedupe drops this row.
    Drop(Pos),
    /// Another job wrote the id before: its old row is deleted in the same round.
    Upsert {
        old: Pos,
    },
    Fail(Fail),
}

/// Fails the job, with both sides as evidence.
#[derive(Clone, PartialEq, Eq, Debug)]
pub enum Fail {
    /// One job wrote the id in two parts.
    Duplicate { id: Key, first: Pos, second: Pos },
    Type {
        column: String,
        first: (DataType, Pos),
        second: (DataType, Pos),
    },
}

pub fn join(sides: &[Side]) -> Vec<Verdict> {
    let ids = sides
        .iter()
        .map(|s| s.ids.iter().map(|(k, p)| (k, p)))
        .collect();
    let mut out = vec![];
    let mut prev: Option<(&Key, usize, &Pos)> = None;
    for (id, s, pos) in kway(ids) {
        match prev {
            Some((k, side, _)) if k == id && side == s => {
                out.push(Verdict::Drop(pos.clone()));
                continue;
            }
            Some((k, side, first)) if k == id && sides[side].job == sides[s].job => {
                let (first, second) = (first.clone(), pos.clone());
                out.push(Verdict::Fail(Fail::Duplicate {
                    id: *id,
                    first,
                    second,
                }));
            }
            Some((k, _, old)) if k == id => out.push(Verdict::Upsert { old: old.clone() }),
            _ => {}
        }
        prev = Some((id, s, pos));
    }
    out
}

/// Emit dedupe on the node: drops the rows `join` drops within one part.
pub fn dedupe(ids: &mut Vec<(Key, Pos)>) {
    let side = Side { job: JobId(0), ids };
    let dropped = join(&[side]).into_iter().map(|v| match v {
        Verdict::Drop(pos) => pos,
        v => unreachable!("one side gives only drops: {v:?}"),
    });
    let dropped: BTreeSet<Pos> = dropped.collect();
    ids.retain(|(_, pos)| !dropped.contains(pos));
}

/// The first column that two parts type differently; `Null` widens to any type. Each part comes
/// with its schema and its first row's position.
pub fn types(parts: &[(&Schema, Pos)]) -> Option<Fail> {
    let mut seen: BTreeMap<&str, (&DataType, &Pos)> = BTreeMap::new();
    let fields = parts
        .iter()
        .flat_map(|(s, pos)| s.fields().iter().map(move |f| (f, pos)));
    for (f, pos) in fields.filter(|(f, _)| *f.data_type() != DataType::Null) {
        let (t, first) = *seen.entry(f.name()).or_insert((f.data_type(), pos));
        if t != f.data_type() {
            let (first, second) = (
                (t.clone(), first.clone()),
                (f.data_type().clone(), pos.clone()),
            );
            return Some(Fail::Type {
                column: f.name().clone(),
                first,
                second,
            });
        }
    }
    None
}

#[cfg(test)]
mod tests;
