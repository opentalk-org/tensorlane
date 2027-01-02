//! Runs that start from another version than the one that their branch has.
use tl_core::{Error, Result, Set};
use tl_types::{Commit, CommitMeta};

use super::{Given, Head, Prepared, key, writable};
use crate::access::{Access, Demand};
use crate::engine::LocalEngine;
use crate::publish::continues;
use crate::refs::{Side, doubtful, forbid, vetted};

impl LocalEngine {
    /// The head of a branch, or the commit `from` with the ref of that branch. A run that `replaces` the branch finds
    /// nothing else there. The branch gets data of the seed, so it has to take every commit behind that.
    pub(super) async fn seeded(
        &self,
        access: &Access<'_>,
        branch: &str,
        from: Option<&str>,
        replaces: bool,
    ) -> Result<Head> {
        let mut tip = self.head(branch).await?;
        if replaces {
            forbid(branch, &tip.rules()?)?;
        }
        let Some(from) = from.filter(|from| tip.id.as_deref() != Some(*from)) else { return Ok(tip) };
        writable(branch, &tip.commit)?;
        let refs = self.stores().refs();
        let ours = Side { origin: 0, tables: self.stores().tables(), refs: &**refs, name: "this store" };
        let demand = self.demand(Some(access.caller), branch, &tip.rules()?);
        // A new branch goes on from the seed, which says enough. Others only get its tables.
        let unseen = !replaces && tip.id.is_some();
        let found = match unseen || demand != Demand::Nothing {
            true => doubtful(&ours, &from.to_owned(), tip.id.as_ref()).await?,
            false => Vec::new(),
        };
        vetted(&found, branch, demand)?;
        let gits = || found.iter().filter(|_| unseen).map(|(_, git)| git.as_ref());
        let overridden = gits().flatten().any(|git| git.deps_overridden);
        let dirty = gits().any(|git| {
            git.is_none_or(|git| git.dirty_worktree || (demand == Demand::Nothing && git.git_sha.is_empty()))
        });
        let untracked =
            demand != Demand::Nothing && gits().any(|git| git.is_none_or(|git| git.git_sha.is_empty()));
        if replaces {
            tip = Head { state: tip.state, ..Head::default() };
        }
        let commit = self.commit(from).await?;
        let meta = self.meta(&commit).await?;
        let (state, tip) = (tip.state.clone(), Some(Box::new(tip)));
        Ok(Head { id: Some(from.to_owned()), commit, state, meta, tip, dirty, overridden, untracked })
    }
}

impl Head {
    /// What the branch has now.
    pub fn latest(&self) -> &Self {
        self.tip.as_deref().unwrap_or(self)
    }

    /// Refuse to replace edits that the branch has and the seed does not. Tables also have to mean the same in
    /// both versions, which name other stores by their place in a list.
    pub(super) fn same_sources(&self, given: &Given) -> Result<()> {
        let Some(tip) = self.tip.as_ref().filter(|tip| tip.id.is_some()) else { return Ok(()) };
        let (ours, theirs) = (&self.commit.origin_table, &tip.commit.origin_table);
        let differs = |(id, root)| tip.commit.tables.get(&key(id, "")).is_some_and(|there| there != root);
        if !(continues(ours, theirs) || continues(theirs, ours)) || given.sources.iter().any(differs) {
            return Err(Error::PlanStale);
        }
        Ok(())
    }
}

impl Prepared {
    /// What the next version of the branch has before the results of the run: everything that is there, with what
    /// the plan selects as the seed has it. A new branch starts as a copy of the seed.
    pub(crate) fn start(&self) -> (Commit, CommitMeta) {
        let seed = &self.head;
        let Some(tip) = seed.tip.as_ref().filter(|tip| tip.id.is_some()) else {
            return (seed.commit.clone(), seed.meta.clone());
        };
        let (mut commit, mut meta) = (tip.commit.clone(), tip.meta.clone());
        if !continues(&commit.origin_table, &seed.commit.origin_table) {
            commit.origin_table.clone_from(&seed.commit.origin_table);
            commit.origins.clone_from(&seed.commit.origins);
        }
        let known = seed.commit.tables.keys().map(|target| &target.node).chain(seed.meta.nodes.keys());
        let moved: Set<_> =
            known.filter(|id| self.plan.resolved().nodes.contains_key(*id)).cloned().collect();
        commit.tables.retain(|target, _| !moved.contains(&target.node));
        commit.schemas.retain(|target, _| !moved.contains(&target.node));
        commit.answers.retain(|id, _| !moved.contains(id));
        commit.loop_checkpoints.retain(|id, _| !moved.contains(id));
        meta.nodes.retain(|id, _| !moved.contains(id));
        meta.computed.retain(|id| !moved.contains(id));
        let tables = seed.commit.tables.iter().filter(|(target, _)| moved.contains(&target.node));
        commit.tables.extend(tables.map(|(target, root)| (target.clone(), root.clone())));
        let schemas = seed.commit.schemas.iter().filter(|(target, _)| moved.contains(&target.node));
        commit.schemas.extend(schemas.map(|(target, schema)| (target.clone(), schema.clone())));
        for id in &moved {
            commit.answers.extend(seed.commit.answers.get(id).map(|known| (id.clone(), known.clone())));
            let loops = seed.commit.loop_checkpoints.get(id);
            commit.loop_checkpoints.extend(loops.map(|known| (id.clone(), known.clone())));
            meta.nodes.extend(seed.meta.nodes.get(id).map(|node| (id.clone(), node.clone())));
            meta.computed.extend(seed.meta.computed.get(id).cloned());
        }
        (commit, meta)
    }
}
