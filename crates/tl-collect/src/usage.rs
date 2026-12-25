//! Read-only storage accounting for the Workbench: where payload bytes are,
//! which references keep each stored output and what past collections did.
//! Every walk is paged and bounded. Only `record_collection` writes, once per
//! collection, never per row or per object.
use crate::{collector::Collector, reclaim::pack_kind};
use serde::{Deserialize, Serialize};
use tl_core::{Error, Map, Result};
use tl_db::Relation;
use tl_owner::{PackRecord, serves_offline};
use tl_run::GcPolicy;
use tl_storage::ObjectStore;

/// Kept collection records; older ones are removed with each new record.
pub const COLLECTION_LOG: usize = 64;

#[derive(Clone, Copy, Debug, Default, PartialEq, Serialize)]
pub struct Objects {
    pub count: u64,
    pub bytes: u64,
}

impl Objects {
    fn add(&mut self, bytes: u64) -> Result<()> {
        self.count += 1;
        self.bytes = self.bytes.checked_add(bytes).ok_or(Error::PlanStale)?;
        Ok(())
    }
}

/// Physical payload objects the catalog tracks, at one catalog revision.
#[derive(Clone, Debug, Serialize)]
pub struct Footprint {
    /// Live packs by kind, one of `tl_pack::PAYLOAD_KINDS`.
    pub kinds: Map<String, Objects>,
    /// Packs no output references any more, queued for physical deletion.
    pub retired: Objects,
    /// Payloads live in a remote bucket rather than local immutable files.
    pub remote: bool,
    pub revision: u64,
    pub epoch: u64,
}

#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct Holder {
    /// `pin`, `tag`, `branch`, `protected`, `recent_tip`, `failed`,
    /// `history` or `uncertain` (the closure exceeded its bound).
    pub kind: String,
    pub name: String,
    /// A pin's target path, such as `pipeline.tlane:samples`.
    pub path: Option<String>,
}

/// Why automatic collection keeps one cached output.
#[derive(Clone, Debug, Default, PartialEq, Serialize)]
pub struct Holding {
    pub holders: Vec<Holder>,
    /// A failed run's retry still needs this output.
    pub recovery: bool,
    /// An offline import or an active run currently protects it.
    pub offline: bool,
    /// Collection already withdrew it; its bytes are retired or gone.
    pub evicted: bool,
}

/// One real collection, as `tl gc` or the Workbench reported it.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct CollectionRecord {
    pub at: u64,
    pub principal: String,
    pub mode: String,
    pub target: Option<String>,
    pub selected: u64,
    pub reclaimable_bytes: u64,
    pub retired_bytes: u64,
    pub deleted_bytes: u64,
    pub expired_failures: u64,
    /// Run IDs of the failed runs whose refs this collection released,
    /// at most `EXPIRED_LOG`; `expired_failures` keeps the full count.
    #[serde(default)]
    pub expired_runs: Vec<String>,
    /// The daily cleanup of a policy with `auto` started it.
    #[serde(default)]
    pub scheduled: bool,
    /// Why it stopped early. The other fields count what was done by then.
    #[serde(default)]
    pub error: Option<String>,
}

/// Released failed-run IDs kept per log record.
pub const EXPIRED_LOG: usize = 256;

/// Physical totals need the object store's backend, so they sit behind a
/// trait that callers without a storage dependency can name.
impl<S: ObjectStore> Collector<'_, S> {
    /// Sum live and retired packs by kind under one catalog revision.
    pub fn footprint(self) -> Result<Footprint> {
        let mut out = None::<Footprint>;
        for relation in [Relation::Pack, Relation::Retired] {
            let mut after = String::new();
            loop {
                let more = self.owner.read(|tx, f| {
                    let total = out.get_or_insert_with(|| Footprint {
                        kinds: Map::new(),
                        retired: Objects::default(),
                        remote: self.owner.payloads().objects().namespace().is_some(),
                        revision: tx.revision(),
                        epoch: f.epoch(),
                    });
                    if total.revision != tx.revision() {
                        return Err(Error::PlanStale);
                    }
                    let keys = tx.page(relation, "", &after)?;
                    let Some(last) = keys.last() else { return Ok(false) };
                    after.clone_from(last);
                    for key in keys {
                        let pack: PackRecord = tx.get(relation, &key)?.ok_or(Error::PlanStale)?;
                        if relation == Relation::Retired {
                            total.retired.add(pack.bytes)?;
                        } else {
                            let kind = pack_kind(&key, f.id())?.to_owned();
                            total.kinds.entry(kind).or_default().add(pack.bytes)?;
                        }
                    }
                    Ok(true)
                })?;
                if !more {
                    break;
                }
            }
        }
        out.ok_or(Error::PlanStale)
    }
}

impl<S> Collector<'_, S> {
    /// The catalog revision and eviction epoch: accounting caches key on them.
    pub fn accounting_stamp(self) -> Result<(u64, u64)> {
        self.owner.read(|tx, f| Ok((tx.revision(), f.epoch())))
    }

    /// Why automatic collection keeps the cached output `execution:port`
    /// under `policy`, with the rules and closure collection itself uses.
    /// `None` for an output that is not separately cached (an editable source).
    pub fn holding(self, execution: &str, port: &str, policy: &GcPolicy) -> Result<Option<Holding>> {
        let doc = serde_json::to_string(policy).map_err(tl_core::runtime)?;
        self.owner.read(|tx, _| {
            let Some(cached) = tl_history::cached_root(tx, execution, port)? else {
                return Ok(None);
            };
            let mut holders = Vec::new();
            for (kind, name) in tx.holders(&cached.root, &doc)? {
                let pin: Option<tl_owner::PinEntry> =
                    if kind == "pin" { tx.get(Relation::Pin, &name)? } else { None };
                holders.push(Holder { kind, name, path: pin.map(|pin| pin.path) });
            }
            Ok(Some(Holding {
                holders,
                recovery: cached.recovery,
                offline: !tx.page(Relation::Authority, "active:", "")?.is_empty()
                    || serves_offline(tx, cached.table.as_deref())?,
                evicted: tx.lookup(Relation::Evicted, &cached.root)?.is_some(),
            }))
        })
    }

    /// The last `COLLECTION_LOG` real collections, newest first.
    pub fn collections(self) -> Result<Vec<(String, CollectionRecord)>> {
        self.owner.read(|tx, _| {
            let keys = tx.page(Relation::Authority, "gc-log/", "")?;
            let mut out = Vec::with_capacity(keys.len());
            for key in keys.iter().rev().take(COLLECTION_LOG) {
                out.push((key.clone(), tx.get(Relation::Authority, key)?.ok_or(Error::PlanStale)?));
            }
            Ok(out)
        })
    }

    /// Append `record` to the collection log and return its key.
    pub fn record_collection(self, record: &CollectionRecord) -> Result<String> {
        let id = uuid::Uuid::new_v4().simple().to_string();
        let key = format!("gc-log/{:020}-{id}", record.at);
        self.owner.write(|tx, _| {
            tx.put(Relation::Authority, &key, record)?;
            let keys = tx.page(Relation::Authority, "gc-log/", "")?;
            for key in keys.iter().take(keys.len().saturating_sub(COLLECTION_LOG)) {
                tx.remove(Relation::Authority, key)?;
            }
            Ok(())
        })?;
        Ok(key)
    }
}
