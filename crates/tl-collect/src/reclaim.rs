//! A port tombstone carries the next block to consider. Each page rechecks
//! current locations. A fresh completion removes its tombstone and cursor.
use crate::{Collector, users::Rules};
use tl_core::{Error, Result, invalid};
use tl_db::{Inventory, Relation, Transaction};
use tl_owner::{Fence, Head, PackRecord, advance_epoch, is_lost, propagate_loss, serves_offline};
use tl_pack::Location;
use tl_run::ArtifactId;
use tl_table::Extents;

pub(super) fn pack_kind<'a>(key: &'a str, store: &tl_run::StoreId) -> Result<&'a str> {
    let (owner, rest) = key.split_once('/').ok_or(Error::PlanStale)?;
    if owner != store.0 {
        return Err(Error::PlanStale);
    }
    let (kind, _) = rest.rsplit_once('/').ok_or(Error::PlanStale)?;
    if tl_pack::PAYLOAD_KINDS.contains(&kind) { Ok(kind) } else { Err(Error::PlanStale) }
}

fn locations(
    tx: &dyn Transaction,
    fence: &Fence,
    items: &[ArtifactId],
    allow_lost: bool,
    mut visit: impl FnMut(&ArtifactId, Location) -> Result<()>,
) -> Result<()> {
    for chunk in items.chunks(4096) {
        let ids = chunk.iter().map(|id| id.0.as_str()).collect::<Vec<_>>();
        let mut found = 0;
        let mut lost = vec![false; ids.len()];
        tx.resolve_locations(&ids, Some(&mut lost), &mut |i, raw| {
            let loc: Location = tl_db::decode(raw)?;
            if pack_kind(&loc.key, fence.id())?.starts_with("blobs/") {
                tl_owner::check_blob(&loc, fence.id(), &chunk[i], loc.len)?;
            } else if loc.blob_binding.is_some() {
                return Err(Error::PlanStale);
            }
            found += 1;
            visit(&chunk[i], loc)
        })?;
        if allow_lost {
            found += lost.into_iter().filter(|v| *v).count();
        }
        if found != ids.len() {
            return Err(Error::PlanStale);
        }
    }
    Ok(())
}

impl<S: tl_storage::ObjectStore> Collector<'_, S> {
    /// The storage worker copies only surviving ranges. Replacements
    /// commit their new locations before the old pack can enter the queue.
    pub(super) async fn compact_pending(self, worker: Option<&crate::relocation::Relocate>) -> Result<()> {
        let mut after = String::new();
        loop {
            let keys = self.owner.read(|tx, _| tx.page(Relation::Authority, "compact/", &after))?;
            let Some(last) = keys.last() else { return Ok(()) };
            after.clone_from(last);
            for marker in keys {
                let _hold = self.owner.reading()?;
                let key = marker.strip_prefix("compact/").ok_or(Error::PlanStale)?;
                let kind = pack_kind(key, tl_pack::Scoped::store(self.owner))?;
                let live = self.owner.read(|tx, fence| {
                    if tl_owner::pinned_by_backup(tx, key)? {
                        return Ok(None);
                    }
                    let mut live = tl_core::Map::new();
                    if let Some(pack) = tx.get::<PackRecord>(Relation::Pack, key)? {
                        let tag: String = tx.get(Relation::Authority, &marker)?.ok_or(Error::PlanStale)?;
                        if pack.etag != tag {
                            return Err(Error::PlanStale);
                        }
                        locations(tx, fence, &pack.ids, true, |id, loc| {
                            if loc.key == key {
                                if loc.etag != tag {
                                    return Err(Error::PlanStale);
                                }
                                live.insert(id.clone(), loc);
                            }
                            Ok(())
                        })?;
                    }
                    Ok(Some(live))
                })?;
                let Some(live) = live else { continue };
                if self.owner.payloads().objects().namespace().is_some() {
                    let worker = worker.ok_or_else(|| invalid("missing maintenance worker"))?;
                    let mut live = live.into_iter().collect::<Vec<_>>();
                    live.sort_unstable_by_key(|(_, p)| p.offset);
                    self.relocate(worker, kind, &live).await?;
                } else {
                    let (ids, locations) = live.into_iter().unzip();
                    tl_table::tables(self.owner).repack(kind, ids, locations).await?;
                }
                self.owner.write(|tx, _| {
                    if tx.lookup(Relation::Pack, key)?.is_some() {
                        tl_owner::retire_pack(tx, key)?;
                    }
                    tx.remove(Relation::Authority, &marker)
                })?;
            }
        }
    }
}

/// A descriptor block can have more links than one retirement page.
/// Resume within its fixed column set before advancing to the next block.
#[derive(serde::Serialize, serde::Deserialize, PartialEq)]
#[serde(untagged)]
enum Cursor {
    Columns(Extents),
    Descriptors { columns: Extents, after: String },
}

const START: Cursor = Cursor::Columns(Extents::Block(0));

/// The catalog revision a drop decision was read at, then the cached root,
/// its reclaimable bytes and whether recovery or a protected head holds it.
type Candidate = (u64, (ArtifactId, u64, bool));

/// The table an output has in common with others, and how many still use it.
pub(crate) type Shared = Option<(String, u64)>;

fn cursor(tx: &dyn Transaction, root: &str) -> Result<Option<Cursor>> {
    match tx.lookup(Relation::Evicted, root)?.as_deref() {
        Some([]) => Ok(None),
        Some(body) => tl_db::decode(body).map(Some),
        None => Ok((!is_lost(tx, root)?).then_some(START)),
    }
}

/// `policy` previews a proposed GC policy (JSON) in a dry run: the same
/// closure and rules as the stored policy, evaluated against the proposal.
/// The branch of `head` does not protect what it holds itself.
pub(crate) fn protected(
    tx: &dyn Transaction,
    f: &Fence,
    root: &str,
    table: Option<&str>,
    head: Option<&Head>,
    policy: Option<&str>,
) -> Result<bool> {
    if let Some(head) = head {
        tl_owner::check_head(tx, f, head)?;
    }
    if !tx.page(Relation::Authority, "active:", "")?.is_empty() || serves_offline(tx, table)? {
        return Ok(true);
    }
    match policy {
        Some(doc) => {
            let own = |kind: &str, name: &str| kind == "branch" && head.is_some_and(|h| h.branch == name);
            Ok(tx.holders(root, doc)?.iter().any(|(kind, name)| !own(kind, name)))
        }
        None => tx.protected(root, Some(head.map_or("", |h| h.branch.as_str()))),
    }
}

impl<S> Collector<'_, S> {
    /// Withdraw an eligible cached output while retaining historical bytes.
    pub fn evict(self, execution: &str, port: &str, epoch: u64) -> Result<()> {
        self.withdraw(execution, port, epoch, None).map(|_| ())
    }

    pub fn withdraw(
        self,
        execution: &str,
        port: &str,
        mut epoch: u64,
        fence: Option<(&Head, u64)>,
    ) -> Result<u64> {
        let mut head = fence.map(|(head, _)| head.clone());
        let mut expected = fence.map(|(_, revision)| revision);
        loop {
            let _exclusive = self.owner.exclusive()?;
            let (revision, more) = self.owner.write(|tx, f| {
                if f.epoch() != epoch || expected.is_some_and(|r| r != tx.revision()) {
                    return Err(Error::PlanStale);
                }
                let cached = tl_history::cached_root(tx, execution, port)?
                    .ok_or_else(|| invalid("editable sources cannot be evicted"))?;
                if cached.recovery {
                    return Err(invalid("a failed run protects this output"));
                }
                let (root, table) = (cached.root, cached.table);
                let Some(start) = cursor(tx, &root)? else { return Ok((tx.revision(), false)) };
                let next = if head.is_some() {
                    if protected(tx, f, &root, table.as_deref(), head.as_ref(), None)? {
                        return Err(invalid("a tagged run, pin, branch or active run protects this output"));
                    }
                    let rules = Rules { tx, fence: f, head: head.as_ref(), policy: None, named: None };
                    match &table {
                        // Another version still has this very table.
                        Some(table) if rules.sharing(table, execution, port)? != Some(0) => None,
                        Some(table) => page(&rules, table, &start, None)?.1,
                        None => None,
                    }
                } else {
                    if serves_offline(tx, table.as_deref())? || tx.protected(&root, None)? {
                        return Err(invalid("a tagged run or pin protects this output"));
                    }
                    if start != START {
                        return Err(Error::PlanStale);
                    }
                    None
                };
                if let Some(offset) = &next {
                    tx.put(Relation::Evicted, &root, offset)?;
                } else {
                    tx.save(Relation::Evicted, &root, &[])?;
                }
                if start == START {
                    propagate_loss(tx, &root, true)?;
                }
                advance_epoch(tx, f)?;
                Ok((tx.revision(), next.is_some()))
            })?;
            if !more {
                return Ok(revision);
            }
            epoch = epoch.checked_add(1).ok_or(Error::PlanStale)?;
            head.as_mut().ok_or(Error::PlanStale)?.eviction_epoch = epoch;
            expected = Some(revision);
        }
    }

    pub fn drop_candidate(
        self,
        execution: &str,
        port: &str,
        head: &Head,
    ) -> Result<(u64, (ArtifactId, u64, bool))> {
        self.candidate(execution, port, Some(head), None, None)?
            .map(|(candidate, _)| candidate)
            .ok_or_else(|| invalid("editable sources cannot be evicted"))
    }

    /// What withdrawing an output frees. `inventory` holds what every
    /// certificate of this revision names, with the tip that a collection
    /// withdraws for. It also prices a table that several outputs share, as
    /// if all of them went.
    pub(crate) fn candidate(
        self,
        execution: &str,
        port: &str,
        head: Option<&Head>,
        policy: Option<&str>,
        inventory: Option<(&Inventory, &Head)>,
    ) -> Result<Option<(Candidate, Shared)>> {
        let named = inventory.map(|(named, _)| named);
        let tip = inventory.map_or(head, |(_, tip)| Some(tip));
        let Some((revision, root, table, held, mut next, shared)) = self.owner.read(|tx, f| {
            let Some(cached) = tl_history::cached_root(tx, execution, port)? else {
                return Ok(None);
            };
            let (root, table) = (cached.root, cached.table);
            let held = cached.recovery || protected(tx, f, &root, table.as_deref(), head, policy)?;
            let mut start = if held { None } else { cursor(tx, &root)? };
            let mut shared = None;
            if let (Some(table), true) = (&table, start.is_some()) {
                let rules = Rules { tx, fence: f, head: tip, policy, named };
                match rules.sharing(table, execution, port)? {
                    Some(0) => {}
                    Some(others) if named.is_some() => shared = Some((table.clone(), others + 1)),
                    _ => start = None,
                }
            }
            Ok(Some((tx.revision(), root, table, held, start, shared)))
        })?
        else {
            return Ok(None);
        };
        let mut bytes = 0u64;
        let mut visited = None;
        while let (Some(table), Some(index)) = (&table, next.take()) {
            let (size, after) = self.owner.read(|tx, f| {
                if tx.revision() != revision {
                    return Err(Error::PlanStale);
                }
                page(&Rules { tx, fence: f, head: tip, policy, named }, table, &index, Some(&mut visited))
            })?;
            bytes = bytes.checked_add(size).ok_or(Error::PlanStale)?;
            next = after;
        }
        Ok(Some(((revision, (ArtifactId(root), bytes, held)), shared)))
    }
}

/// A repeated column can span many blocks. Preview deduplicates extents
/// on disk. Apply removes each live location in the tombstone transaction.
fn page(
    rules: &Rules,
    table: &str,
    start: &Cursor,
    mut preview: Option<&mut Option<Inventory>>,
) -> Result<(u64, Option<Cursor>)> {
    let tx = rules.tx;
    if (*start == START && is_lost(tx, table)?) || tx.protected(table, None)? {
        return Ok((0, None));
    }
    let saved = tl_table::Table::open(tx, table)?;
    let (block, after) = match start {
        Cursor::Columns(block) => {
            (*block, saved.schema.iter().any(|f| f.ty.holds_descriptors()).then_some(""))
        }
        Cursor::Descriptors { columns, after } => (*columns, Some(after.as_str())),
    };
    let (columns, next) = saved.direct_artifacts(tx, block)?;
    let mut next = next.map(Cursor::Columns);
    if columns.is_empty() {
        return Ok((0, next));
    }
    let mut found = tx.exclusive_columns(&columns, &[table], after)?;
    let mut unused = rules.unused(&found.sharing)?;
    if !unused.is_empty() {
        unused.push(table);
        found = tx.exclusive_columns(&columns, &unused, after)?;
    }
    if let Some(id) = found.resume {
        if id.len() != 64 || after.is_none_or(|key| key >= id.as_str()) {
            return Err(Error::PlanStale);
        }
        next = Some(Cursor::Descriptors { columns: block, after: id });
    }
    let eligible = found.payloads.into_iter().map(ArtifactId).collect::<Vec<_>>();
    if let Some(seen) = preview.as_deref_mut()
        && seen.is_none()
        && next.is_some()
    {
        *seen = Some(Inventory::new()?);
    }
    let mut keys = tl_core::Map::<String, tl_core::Map<_, _>>::new();
    locations(tx, rules.fence, &eligible, *start != START, |id, loc| {
        if columns.contains(id) != loc.blob_binding.is_none() {
            return Err(Error::PlanStale);
        }
        keys.entry(loc.key.clone()).or_default().insert(id.clone(), loc);
        Ok(())
    })?;
    let mut bytes = 0u64;
    let remote = tx.lookup(Relation::Authority, "payload-location")?.is_some();
    for (key, current) in keys {
        if tl_owner::pinned_by_backup(tx, &key)? {
            continue;
        }
        let mut pack: PackRecord = tx.get(Relation::Pack, &key)?.ok_or(Error::PlanStale)?;
        if remote && pack.generation.is_none() && preview.is_none() {
            return Err(invalid("refusing to evict a pack without an immutable provider generation"));
        }
        let members = pack.ids.iter().collect::<tl_core::Set<_>>();
        for (id, part) in &current {
            if !members.contains(id)
                || part.etag != pack.etag
                || part.offset.checked_add(part.len).is_none_or(|end| end > pack.bytes)
            {
                return Err(Error::PlanStale);
            }
            if let Some(Some(seen)) = preview.as_deref()
                && !seen.claim(&id.0)?
            {
                continue;
            }
            bytes = bytes.checked_add(part.len).ok_or(Error::PlanStale)?;
            if preview.is_none() {
                tx.remove(Relation::Location, &id.0)?;
                propagate_loss(tx, &id.0, true)?;
            }
        }
        if preview.is_none() {
            pack.ids.retain(|id| !current.contains_key(id));
            if pack.ids.is_empty() {
                tx.put(Relation::Retired, &key, &pack)?;
                tx.remove(Relation::Pack, &key)?;
            } else {
                // A restart must finish relocating the surviving extents.
                // The old generation remains readable until then.
                tx.put(Relation::Pack, &key, &pack)?;
                tx.put(Relation::Authority, &format!("compact/{key}"), &pack.etag)?;
            }
        }
    }
    Ok((bytes, next))
}
