//! Pins: versions that collection keeps.
use bytes::Bytes;
use futures_util::TryStreamExt;
use tl_api::Permission;
use tl_core::{Error, Result};
use tl_refs::RefKeys;
use tl_run::Caller;
use tl_tables::{PinKind, PinRef, encode_cbor, table_version};
use tl_types::{Commit, TargetKey};
use uuid::Uuid;

use super::names;
use crate::access;
use crate::engine::LocalEngine;
use crate::plan::Resolved;
use crate::run::update_ref;
use crate::sql::decode;

impl LocalEngine {
    pub(crate) async fn pins(&self, caller: &Caller) -> Result<Vec<(String, PinRef)>> {
        access::enter(&self.config().store_id, caller, Permission::Read)?.reads_all()?;
        let pins = self.listed(RefKeys::pins()).and_then(|entry| {
            let id = entry.key.strip_prefix(RefKeys::pins()).unwrap_or(&entry.key).to_owned();
            std::future::ready(decode(&entry).map(|pin| (id, pin)))
        });
        pins.try_collect().await
    }

    /// Protect a branch, tag or commit from collection as it is now, for the sake of `table` if there is one:
    /// a table or a column of it, as the source names it. Returns the pin and its ID.
    pub(crate) async fn pin(
        &self,
        caller: &Caller,
        reference: &str,
        table: Option<&str>,
    ) -> Result<(String, PinRef)> {
        let access = access::enter(&self.config().store_id, caller, Permission::Branches)?;
        access.whole()?;
        let Resolved { id: commit, commit: version, .. } = self.resolve_for(&access, reference).await?;
        let mut pin = PinRef { run_id: version.git.run_id.clone(), commit, ..PinRef::default() };
        if let Some(name) = table {
            let end = name.split_once(':').and_then(|(file, rest)| Some(file.len() + 1 + rest.find('.')?));
            access.table(&name[..end.unwrap_or(name.len())])?;
            let (target, kind) = self.named(&version, name).await?;
            (pin.kind, pin.label) = (kind, Some(name.to_owned()));
            let gone = || Error::NotFound(format!("this version has no rows of {name}"));
            pin.snapshot_hash = Some(table_version(version.tables.get(&target).ok_or_else(gone)?)?);
            let computed = self.meta(&version).await?.computed.contains(&target.node);
            pin.lineage_hash = computed.then_some(target.node.0);
        }
        let id = Uuid::now_v7().simple().to_string();
        let body = Bytes::from(encode_cbor(&pin)?);
        update_ref(&**self.stores().refs(), &RefKeys::pin(&id), |_| Ok(Some(body.clone()))).await?;
        Ok((id, pin))
    }

    /// The table behind `file.tlane:table` or `file.tlane:table.column`.
    async fn named(&self, commit: &Commit, name: &str) -> Result<(TargetKey, PinKind)> {
        let views = self.views(commit).await?;
        let found = views.get(name).map(|view| (view.row.clone(), PinKind::Table)).or_else(|| {
            let (table, column) = name.rsplit_once('.')?;
            let columns = &views.get(table)?.columns;
            let (_, target, _) = columns.iter().find(|(field, ..)| field.name == column)?;
            Some((target.clone(), PinKind::Column))
        });
        found.ok_or_else(|| Error::NotFound(format!("no table or column {name} here")))
    }

    pub(crate) async fn unpin(&self, caller: &Caller, id: &str) -> Result<bool> {
        access::enter(&self.config().store_id, caller, Permission::Branches)?.whole()?;
        names::id("pin", id)?;
        self.remove(&RefKeys::pin(id)).await
    }

    /// Remove a ref as it is now, and never one that somebody makes in the meantime. Returns whether there was
    /// one.
    pub(crate) async fn remove(&self, key: &str) -> Result<bool> {
        let refs = self.stores().refs();
        let state = refs.get(key).await?;
        if state.body.is_none() {
            return Ok(false);
        }
        match refs.cas(key, state.token.as_ref(), None).await? {
            true => Ok(true),
            false => Err(Error::PlanStale),
        }
    }
}
