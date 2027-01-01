//! Which commits have which versions of the tables that the source names. Nothing here reads the store.
#[cfg(test)]
mod tests;

use std::cmp::{Ordering, Reverse};
use std::collections::btree_map::Entry;
use std::sync::Arc;

use tl_core::{Hash, Map, Result, Set, digest};
use tl_plan::CostHistory;
use tl_run::CommitId;
use tl_tables::table_version;
use tl_types::{Commit, OriginId, TableRoot, TargetKey};

use super::storage::Keeper;
use crate::sql::names_column;

/// A commit that has a version of a table.
pub(super) struct Place {
    pub id: CommitId,
    pub commit: Arc<Commit>,
    /// What it calls the result with the rows.
    pub target: TargetKey,
}

/// A version of a table.
pub(super) struct Found {
    pub version: Hash,
    /// The oldest commit that has it. While commits are still read, all that are the oldest by the clock.
    pub oldest: Vec<Place>,
    /// The numbers of all commits that have it, as `Walk` counts them.
    holders: Vec<usize>,
    /// When the last of them was replaced by a commit without it. `None` while something keeps it.
    pub replaced_ms: Option<u64>,
    /// How many commits before the oldest one are of the same millisecond.
    step: usize,
    pub root: TableRoot,
    /// The results behind the columns that the source adds to it.
    pub added: Vec<TableRoot>,
    pub columns: Vec<String>,
    /// When a commit gave the columns these names last. The head of the selected branch is newer than all others.
    named_ms: u64,
    pub keepers: Set<Keeper>,
    /// The selected branch has it now.
    pub current: bool,
    /// Whether a run can compute it again, and what that took.
    pub computed: bool,
    pub cost: Option<CostHistory>,
}

impl Found {
    /// The commit that made it.
    pub fn made(&self) -> Option<&Place> {
        self.oldest.first()
    }

    pub fn made_ms(&self) -> u64 {
        self.made().map_or(0, |place| place.commit.created_ms)
    }

    /// Take in the same version of another commit. The order in which they come does not matter.
    fn merge(&mut self, mut other: Self) {
        match other.made_ms().cmp(&self.made_ms()) {
            Ordering::Less => self.oldest = other.oldest,
            Ordering::Equal => self.oldest.append(&mut other.oldest),
            Ordering::Greater => {}
        }
        // An edit can give the columns other names and leave the data as it is.
        if (other.named_ms, &other.columns) > (self.named_ms, &self.columns) {
            (self.named_ms, self.columns) = (other.named_ms, other.columns);
        }
        self.holders.append(&mut other.holders);
        self.keepers.append(&mut other.keepers);
        self.current |= other.current;
    }

    /// Note when it was replaced. A version can come back, and other branches can have it for longer, so the last time
    /// counts.
    fn retire(&mut self, children: &[Vec<Child>]) {
        if self.current || !self.keepers.is_empty() {
            return;
        }
        self.holders.sort_unstable();
        let lacks =
            |child: &&Child| child.0.is_none_or(|number| self.holders.binary_search(&number).is_err());
        let next = self.holders.iter().flat_map(|number| &children[*number]);
        self.replaced_ms = next.filter(lacks).map(|(_, made_ms)| *made_ms).max();
    }

    /// Leave only the first commit. The clock cannot tell a commit from its parent if they are of the same millisecond.
    fn settle(&mut self, parents: &Parents) {
        let steps = |place: &Place| {
            let mut older = parents.get(&place.id).and_then(|(_, parent)| parent.as_ref());
            let mut step = 0;
            while let Some((_, parent)) =
                older.and_then(|id| parents.get(id)).filter(|(ms, _)| *ms == place.commit.created_ms)
            {
                (step, older) = (step + 1, parent.as_ref());
            }
            step
        };
        let places = std::mem::take(&mut self.oldest).into_iter().map(|place| (steps(&place), place));
        let first = places.min_by(|(a, x), (b, y)| (a, &x.id, &x.target).cmp(&(b, &y.id, &y.target)));
        if let Some((step, place)) = first {
            self.step = step;
            self.oldest.push(place);
        }
    }
}

/// A table of the source with all that its code has made, also under earlier names.
#[derive(Default)]
pub(super) struct Listed {
    /// The result with its rows, now or in the newest version.
    pub target: TargetKey,
    /// The current names first. No other table has any of them.
    pub names: Vec<String>,
    /// The selected branch still names it.
    pub in_code: bool,
    /// The oldest version first.
    pub versions: Vec<Found>,
}

/// The store that a commit takes for its own. That is 0 for this one, and another for a fetched commit.
pub(super) fn home(commit: &Commit) -> OriginId {
    commit.origin_table.first().copied().unwrap_or_default()
}

/// A table by its root. Equal roots are the same data only if their commits number the stores alike.
pub(super) type Data = (Vec<OriginId>, Hash);

pub(super) fn data(commit: &Commit, version: Hash) -> Data {
    let local = commit.origin_table.is_empty();
    (if local { vec![0] } else { commit.origin_table.clone() }, version)
}

/// When each commit was made, and its parent.
pub(super) type Parents = Map<CommitId, (u64, Option<CommitId>)>;

/// The number of a commit whose tables count, and when it was made.
type Child = (Option<usize>, u64);

/// What the commits of all histories have.
#[derive(Default)]
pub(super) struct Walk {
    versions: Map<TargetKey, Map<Data, Found>>,
    /// When each result had each name for the last time.
    named: Map<(TargetKey, String), u64>,
    pub parents: Parents,
    /// The commits whose tables count, in the order in which they came.
    numbers: Map<CommitId, usize>,
    /// Versions so far.
    pub count: usize,
}

/// What a commit says about a result with a name.
#[derive(Default)]
struct Named<'a> {
    names: Vec<&'a str>,
    /// Columns with a result of their own.
    added: Vec<(&'a str, &'a TargetKey)>,
}

/// The results that a commit has names for. A column belongs to the table that it was added to.
fn named(commit: &Commit) -> Map<&TargetKey, Named<'_>> {
    let (columns, tables): (Vec<_>, Vec<_>) =
        commit.names.iter().partition(|(name, _)| names_column(commit, name));
    let mut found = Map::<_, Named>::new();
    for (name, target) in tables {
        found.entry(target).or_default().names.push(name);
    }
    for (name, target) in columns {
        let Some((path, column)) = name.rsplit_once('.') else { continue };
        let row = commit.names.get(path).filter(|row| *row != target);
        if let Some(table) = row.and_then(|row| found.get_mut(row)) {
            table.added.push((column, target));
        }
    }
    found
}

impl Walk {
    /// Add the tables of a commit, and return all results that belong to one of them. The selected branch has those of
    /// its head now.
    pub fn add(
        &mut self,
        id: &CommitId,
        commit: &Arc<Commit>,
        keepers: &Set<Keeper>,
        head: bool,
    ) -> Result<Set<TargetKey>> {
        let mut listed = Set::new();
        let next = self.numbers.len();
        let number = *self.numbers.entry(id.clone()).or_insert(next);
        for (target, Named { names, added }) in named(commit) {
            let seen = if head { u64::MAX } else { commit.created_ms };
            for name in names {
                let last = self.named.entry((target.clone(), name.to_owned())).or_default();
                *last = seen.max(*last);
            }
            let Some(root) = commit.tables.get(target) else { continue };
            let added: Vec<_> =
                added.into_iter().filter_map(|(name, of)| Some((name, of, commit.tables.get(of)?))).collect();
            let mut columns = Vec::new();
            let schema = commit.schemas.get(target).into_iter().flatten().map(|field| field.name.as_str());
            for name in schema.chain(added.iter().map(|(name, ..)| *name)) {
                if !columns.iter().any(|known| known == name) {
                    columns.push(name.to_owned());
                }
            }
            listed.insert(target.clone());
            listed.extend(added.iter().map(|(_, of, _)| (*of).clone()));
            // Two names can add the same column.
            let added: Map<_, _> = added.into_iter().map(|(_, of, root)| (of, root)).collect();
            let mut version = table_version(root)?;
            if !added.is_empty() {
                let more = added.values().map(|root| table_version(root)).collect::<Result<Set<_>>>()?;
                version = digest("stored-table-v1", std::iter::once(version).chain(more));
            }
            let place = Place { id: id.clone(), commit: commit.clone(), target: target.clone() };
            let found = Found {
                version: version.clone(),
                oldest: vec![place],
                holders: vec![number],
                replaced_ms: None,
                step: 0,
                root: root.clone(),
                added: added.into_values().cloned().collect(),
                columns,
                named_ms: seen,
                keepers: keepers.clone(),
                current: head,
                computed: false,
                cost: None,
            };
            match self.versions.entry(target.clone()).or_default().entry(data(commit, version)) {
                Entry::Occupied(mut known) => known.get_mut().merge(found),
                Entry::Vacant(place) => {
                    place.insert(found);
                    self.count += 1;
                }
            }
        }
        Ok(listed)
    }

    /// Bring together what belongs to one table: results that shared a name at any time, except that the names of the
    /// head, and then the newer ones, say which table that is.
    pub fn finish(self) -> Vec<Listed> {
        let Self { versions, named, parents, numbers, .. } = self;
        let mut children = vec![Vec::<Child>::new(); numbers.len()];
        for (id, (made_ms, parent)) in &parents {
            if let Some(parent) = parent.as_ref().and_then(|parent| numbers.get(parent)) {
                children[*parent].push((numbers.get(id).copied(), *made_ms));
            }
        }
        let mut newest = Map::<(Reverse<u64>, TargetKey), Vec<String>>::new();
        for ((target, name), seen) in named {
            newest.entry((Reverse(seen), target)).or_default().push(name);
        }
        let (mut tables, mut targets, mut names) =
            (Vec::<Listed>::new(), Map::<TargetKey, usize>::new(), Map::<String, usize>::new());
        for ((Reverse(seen), target), called) in newest {
            let known = targets.get(&target).or_else(|| called.iter().find_map(|name| names.get(name)));
            let place = known.copied().unwrap_or(tables.len());
            if place == tables.len() {
                let in_code = seen == u64::MAX;
                tables.push(Listed { target: target.clone(), in_code, ..Listed::default() });
            }
            targets.entry(target).or_insert(place);
            for name in called {
                if let Entry::Vacant(free) = names.entry(name) {
                    tables[place].names.push(free.key().clone());
                    free.insert(place);
                }
            }
        }
        let mut merged: Vec<_> = tables.iter().map(|_| Map::<Data, Found>::new()).collect();
        for (target, versions) in versions {
            let Some(place) = targets.get(&target) else { continue };
            for (data, found) in versions {
                match merged[*place].entry(data) {
                    Entry::Occupied(mut known) => known.get_mut().merge(found),
                    Entry::Vacant(free) => {
                        free.insert(found);
                    }
                }
            }
        }
        for (table, versions) in tables.iter_mut().zip(merged) {
            table.versions = versions.into_values().collect();
            for found in &mut table.versions {
                found.settle(&parents);
                found.retire(&children);
            }
            let age = |found: &Found| (found.made_ms(), found.step);
            table.versions.sort_by(|a, b| (age(a), &a.version).cmp(&(age(b), &b.version)));
            if let Some(newest) = table.versions.last().and_then(Found::made).filter(|_| !table.in_code) {
                table.target = newest.target.clone();
            }
        }
        tables.retain(|table| !table.versions.is_empty());
        tables
    }
}
