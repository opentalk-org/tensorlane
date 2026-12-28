//! Capture immutable history and writable roots under one catalog revision.
//! No inventory transaction spans a consumer poll or a payload operation.
use crate::collector::Collector;
use tl_core::{Error, Result};
use tl_db::{Inventory, Relation};
use tl_history::{Certificate, Commit, advance_branch, gc_policy};
use tl_owner::PackRecord;
use tl_run::{GcCandidate, GcPolicy};

/// Matches the planner's page bound in tl-gc.
const PLAN_PAGE: usize = 128;

/// Results that the tip of `main` holds only because every commit keeps the
/// results before it: its code no longer has them. The caller compiles that
/// code. Such a result is not protected by `main` itself, though it still is
/// by any other branch, tag, pin or run, and by `main` in `protect_branches`.
#[derive(Clone, Debug, Default)]
pub struct Superseded {
    /// The commit this was read from. Collection refuses another one.
    pub tip: Option<tl_run::CommitId>,
    /// By lineage, when the last commit whose code had it was made. Its age
    /// counts from there, not from the later commits that carried it along.
    pub seen: tl_core::Map<tl_core::Hash, u64>,
}

impl<S> Collector<'_, S> {
    pub fn gc_policy(self, update: Option<GcPolicy>) -> Result<GcPolicy> {
        let Some(next) = update else { return self.owner.read(|tx, _| gc_policy(tx)) };
        next.validate()?;
        self.owner.write(|tx, _| {
            crate::schedule::follow(tx, next.auto, tl_owner::unix_now())?;
            tx.put(Relation::Authority, "gc-policy", &next)
        })?;
        Ok(next)
    }

    pub fn collect(
        self,
        config: &GcPolicy,
        superseded: &Superseded,
        dry_run: bool,
        mut plan: impl FnMut(&[GcCandidate], u64) -> Result<Vec<bool>>,
    ) -> Result<u64> {
        // A dry run may preview a proposed policy: protection then follows
        // the proposal. A real collection applies only the stored policy.
        let (mut revision, mut head, proposed) = self.owner.read(|tx, f| {
            let stored = gc_policy(tx)?;
            if (!dry_run && &stored != config) || !tx.page(Relation::Authority, "active:", "")?.is_empty() {
                return Err(Error::PlanStale);
            }
            let proposed = (&stored != config)
                .then(|| {
                    config.validate().and_then(|()| serde_json::to_string(config).map_err(tl_core::runtime))
                })
                .transpose()?;
            let head = f.head(tx, "main")?;
            if !superseded.seen.is_empty() && superseded.tip != head.expected {
                return Err(Error::PlanStale);
            }
            Ok((tx.revision(), head, proposed))
        })?;
        let tip = head.clone();
        let superseded = |lineage: &str| superseded.seen.get(lineage).copied();
        let check = |tx: &dyn tl_db::Transaction| {
            if tx.revision() == revision { Ok(()) } else { Err(Error::PlanStale) }
        };
        let mut remaining = 0u64;
        let mut after = String::new();
        loop {
            let more = self.owner.read(|tx, _| {
                check(tx)?;
                let keys = tx.page(Relation::Pack, "", &after)?;
                let Some(last) = keys.last() else { return Ok(false) };
                after.clone_from(last);
                for key in keys {
                    let pack: PackRecord = tx.get(Relation::Pack, &key)?.ok_or(Error::PlanStale)?;
                    remaining = remaining.checked_add(pack.bytes).ok_or(Error::PlanStale)?;
                }
                Ok(true)
            })?;
            if !more {
                break;
            }
        }
        let inventory = Inventory::new()?;
        after.clear();
        let mut entries = tl_history::Entries::default();
        // Which certificates name what, read once rather than per candidate.
        loop {
            let more = self.owner.read(|tx, _| {
                check(tx)?;
                let keys = tx.page(Relation::Proof, "", &after)?;
                let Some(last) = keys.last() else { return Ok(false) };
                after.clone_from(last);
                for key in &keys {
                    let certificate: Certificate = tx.get(Relation::Proof, key)?.ok_or(Error::PlanStale)?;
                    certificate.names().try_for_each(|name| inventory.name(name, key))?;
                }
                Ok(true)
            })?;
            if !more {
                break;
            }
        }
        after.clear();
        loop {
            let page = self.owner.read(|tx, _| {
                check(tx)?;
                tx.page(Relation::Commit, "", &after)
            })?;
            let Some(last) = page.last() else { break };
            after.clone_from(last);
            for id in page {
                tl_history::history(self.owner).each_node(&id, &mut entries, check, |header, entry| {
                    let node = &entry.node;
                    let Some(key) = &node.execution else { return Ok(()) };
                    if entry.source || node.origin.is_some() || node.version.is_some() {
                        return Ok(());
                    }
                    let left = superseded(&node.lineage_hash);
                    let metric = header.metrics.get(&tl_graph::LineageId(node.lineage_hash.clone()));
                    for (port, _) in node.tables.iter().filter(|(_, table)| table.root.is_some()) {
                        let mut shared = None;
                        let bytes = match inventory.bytes(key, port)? {
                            Some(existing) => existing,
                            None => {
                                match self.candidate(
                                    key,
                                    port,
                                    left.map(|_| &tip),
                                    proposed.as_deref(),
                                    Some((&inventory, &tip)),
                                )? {
                                    Some(((stamp, (_, bytes, _)), users)) if stamp == revision => {
                                        shared = users;
                                        bytes
                                    }
                                    Some(_) => return Err(Error::PlanStale),
                                    None => 0,
                                }
                            }
                        };
                        let mut item = GcCandidate {
                            execution: key.clone(),
                            port: port.clone(),
                            last_seen: left.unwrap_or(header.created_at),
                            bytes,
                            rebuild_usd: None,
                            break_even_days: None,
                            together: 1,
                        };
                        if bytes > 0
                            && let Some(price) = &config.gc_pricing
                            && let Some(measured) = metric
                        {
                            let mut sample = measured.cost_sample();
                            sample.bytes = bytes;
                            let effective = price.resolve(None, &measured.placements);
                            let rebuild = effective.compute_usd(&sample);
                            let days = effective.break_even_days(&sample);
                            if days.is_finite() && days > 0. {
                                item.rebuild_usd = Some(rebuild);
                                item.break_even_days = Some(days);
                            }
                        }
                        inventory.record(item, shared)?;
                    }
                    Ok(())
                })?;
            }
        }
        let initial = remaining;
        // The pure planner sees one bounded page at a time. Each accepted
        // withdrawal must directly follow the inventory revision.
        let mut apply = |page: &mut Vec<GcCandidate>| -> Result<()> {
            if page.is_empty() {
                return Ok(());
            }
            let selected = plan(page, remaining)?;
            if selected.len() != page.len() {
                return Err(Error::PlanStale);
            }
            for (item, chosen) in page.drain(..).zip(selected) {
                if !chosen {
                    continue;
                }
                remaining = remaining.checked_sub(item.bytes).ok_or(Error::PlanStale)?;
                if !dry_run {
                    revision = self.withdraw(
                        &item.execution,
                        &item.port,
                        head.eviction_epoch,
                        Some((&head, revision)),
                    )?;
                    head.eviction_epoch = self.owner.head("main")?.eviction_epoch;
                }
            }
            Ok(())
        };
        let mut page = Vec::with_capacity(PLAN_PAGE);
        inventory.visit(|item| {
            // Keep outputs that leave together on one page, if one can hold them.
            let begins = page.last().is_none_or(|last: &GcCandidate| last.together <= 1);
            if begins && page.len() + item.together as usize > PLAN_PAGE {
                apply(&mut page)?;
            }
            page.push(item);
            if page.len() == PLAN_PAGE { apply(&mut page) } else { Ok(()) }
        })?;
        apply(&mut page)?;
        Ok(initial - remaining)
    }

    /// Only an explicit failure policy can expire retry references. Keep
    /// publication records and revision ownership for idempotent replay.
    pub fn expire_failures(
        self,
        config: &GcPolicy,
        dry_run: bool,
        mut release: impl FnMut(&tl_run::RunId, &tl_run::GitRevision) -> Result<()>,
    ) -> Result<u64> {
        use Relation::Authority;
        let Some(seconds) = config.keep_failed else { return Ok(0) };
        let now = tl_owner::unix_now();
        let Some(cutoff) = now.checked_sub(seconds.max(config.keep_history).max(config.grace_s())) else {
            return Ok(0);
        };
        let mut after = String::new();
        let mut count = 0;
        let eligible = |tx: &dyn tl_db::Transaction, snapshot: &tl_history::Commit| {
            let h = &snapshot.header;
            Ok::<_, Error>(
                h.created_at <= cutoff
                    && !config.protect_branches.contains(&h.branch)
                    && !tx.protected(&snapshot.nodes.0, None)?,
            )
        };
        let check = |tx: &dyn tl_db::Transaction| {
            if (!dry_run && &gc_policy(tx)? != config) || !tx.page(Authority, "active:", "")?.is_empty() {
                return Err(Error::PlanStale);
            }
            Ok(())
        };
        let exclusive = || self.owner.exclusive();
        loop {
            let work = |tx: &dyn tl_db::Transaction, f: &tl_owner::Fence| {
                check(tx)?;
                let keys = tx.page(Relation::Branch, "failed/", &after)?;
                let start = count;
                for name in &keys {
                    let head = f.head(tx, name)?;
                    let Some(id) = &head.expected else { continue };
                    let snapshot = Commit::load(tx, id)?;
                    if !eligible(tx, &snapshot)? {
                        continue;
                    }
                    let h = snapshot.header;
                    if h.git.run_id != name["failed/".len()..]
                        || !matches!(h.status.as_str(), "cancelled" | "failed" | "partial")
                    {
                        return Err(Error::PlanStale);
                    }
                    count += 1;
                    if !dry_run {
                        advance_branch(tx, &head, None, now)?;
                        let latest = format!("failed:{}", h.branch);
                        if tx.get::<String>(Authority, &latest)?.as_ref() == Some(&h.git.run_id) {
                            tx.remove(Authority, &latest)?;
                        }
                        // Archive packs and backup watermarks can depend on
                        // earlier revisions. Never prune an archived chain.
                        let sha = h.git.git_sha;
                        if tx.lookup(Authority, &format!("git/index/{sha}"))?.is_none() {
                            tx.save(Authority, &format!("git/released/{sha}"), &[])?;
                            tx.put(Authority, &format!("git/release/{sha}"), id)?;
                        }
                    }
                }
                if !dry_run && count > start {
                    tl_owner::advance_epoch(tx, f)?;
                }
                Ok(keys.into_iter().last())
            };
            let next = if dry_run {
                self.owner.read(work)?
            } else {
                let _exclusive = exclusive()?;
                self.owner.write(work)?
            };
            let Some(key) = next else { break };
            after = key;
        }
        after.clear();
        if !dry_run {
            loop {
                let pending = self.owner.read(|tx, _| tx.page(Authority, "git/release/", &after))?;
                if pending.is_empty() {
                    break;
                }
                for key in pending {
                    let _exclusive = exclusive()?;
                    self.owner.write(|tx, f| {
                        check(tx)?;
                        let Some(id) = tx.get::<String>(Authority, &key)? else { return Ok(()) };
                        let saved = Commit::load(tx, &id)?;
                        let git = &saved.header.git;
                        let sha = tl_run::GitRevision::parse(&git.git_sha)?;
                        if key != format!("git/release/{}", sha.as_str())
                            || tx.get::<String>(Relation::Revision, sha.as_str())?.as_ref()
                                != Some(&git.run_id)
                            || !matches!(saved.header.status.as_str(), "failed" | "partial" | "cancelled")
                            || f.head(tx, &format!("failed/{}", git.run_id))?.expected.is_some()
                        {
                            return Err(Error::PlanStale);
                        }
                        if eligible(tx, &saved)?
                            && tx.lookup(Authority, &format!("git/index/{}", sha.as_str()))?.is_none()
                        {
                            // The repository checks backup refs and performs an
                            // idempotent SHA comparison while the owner is fenced.
                            release(&git.run_id, &sha)?;
                            tx.remove(Authority, &key)?;
                        }
                        Ok(())
                    })?;
                    after = key;
                }
            }
        }
        Ok(count)
    }
}
