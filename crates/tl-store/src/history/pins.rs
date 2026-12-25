//! Pins: named and unnamed holds that keep a commit from collection.
use crate::{
    Store,
    history::refs::{changed, retain},
};
use tl_core::{Error, Map, Result, invalid};
use tl_db::Relation;
use tl_history::{Commit, verified_nodes};
use tl_owner::PinEntry;

pub(super) fn release(tx: &dyn tl_db::Transaction, id: &str, expected: Option<&str>) -> Result<PinEntry> {
    let pin: PinEntry = tx.get(Relation::Pin, id)?.ok_or(Error::PlanStale)?;
    let root = &pin.objects_root;
    if expected.is_some_and(|v| v != pin.commit)
        || pin.id != id
        || !tx.erase(Relation::Link, &format!("{root}:{id}"))?
    {
        return Err(Error::PlanStale);
    }
    tx.remove(Relation::Lost, id)?;
    tx.remove(Relation::Pin, id)?;
    changed(tx)?;
    Ok(pin)
}

pub(super) fn pin_prefix(path: &str) -> String {
    format!("pin/{}/", tl_core::digest("pin-path", [path]))
}

pub(super) fn unpin(tx: &dyn tl_db::Transaction, target: &str) -> Result<PinEntry> {
    if target.starts_with("pin/") && tx.lookup(Relation::Pin, target)?.is_some() {
        return release(tx, target, None);
    }
    let ids = tx.page(Relation::Pin, &pin_prefix(target), "")?;
    let [id] = ids.as_slice() else { return Err(invalid("expected one matching pin, use its ID")) };
    release(tx, id, None)
}

impl<S> Store<S> {
    pub fn unpin(&self, target: &str) -> Result<PinEntry> {
        self.owner.write(|tx, _| unpin(tx, target))
    }

    pub fn pin(
        &self,
        snapshot: &tl_history::ReadSnapshot,
        path: String,
        scope: &[tl_graph::InputRef],
    ) -> Result<PinEntry> {
        self.owner.write(|tx, f| {
            snapshot.check(f)?;
            let revision = &snapshot.base().manifest.id;
            let saved = Commit::load(tx, revision)?;
            let mut root = saved.nodes.clone();
            let mut selected = None;
            if !scope.is_empty() {
                let nodes = verified_nodes(tx, f, &saved, scope.iter().map(|r| &r.node))?;
                let mut links = Map::new();
                for r in scope {
                    let (node, cert) = nodes.get(&r.node).ok_or(Error::PlanStale)?;
                    let port = r.port.clone().unwrap_or_default();
                    let proof = &cert.proof;
                    if !proof.available.contains(&port)
                        || r.column.is_some_and(|c| c >= node.tables[&port].schema.len())
                    {
                        return Err(Error::VersionGone(path.clone()));
                    }
                    selected.get_or_insert_with(|| (f.id(), r, node.snapshot_hash.clone()));
                    for link in
                        [proof.ports[&port].content.clone(), tl_owner::port_id(&proof.execution, &port)]
                    {
                        links.insert(link.clone(), link);
                    }
                }
                root = tl_owner::Tree::default();
                root.update_history(tx, links)?;
            }
            let id = format!("{}{}", pin_prefix(&path), uuid::Uuid::new_v4());
            retain(tx, id, path, &saved, selected, root.0)
        })
    }
}
