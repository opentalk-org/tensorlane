//! Pins: versions that collection keeps.
use bytes::Bytes;
use futures_util::TryStreamExt;
use tl_api::Permission;
use tl_core::{Error, Result};
use tl_refs::RefKeys;
use tl_run::Caller;
use tl_tables::{PinKind, PinRef, decode_cbor, encode_cbor, table_version};
use tl_types::{Commit, TargetKey};
use uuid::Uuid;

use super::names;
use crate::access::{self, Access};
use crate::engine::LocalEngine;
use crate::plan::Resolved;
use crate::sql::{View, decode};

/// What a name in the source stands for.
struct Named {
    target: TargetKey,
    kind: PinKind,
    /// The same by the name of the table that stores it.
    path: String,
    column: Option<usize>,
}

/// The table and the column of `file.tlane:table.column`. The name of a file has a dot too.
fn split_column(name: &str) -> Option<(&str, &str)> {
    let file = name.find(':').map_or(0, |end| end + 1);
    let dot = file + name[file..].rfind('.')?;
    Some((&name[..dot], &name[dot + 1..]))
}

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
        if table.is_none() {
            // It keeps the rows of every table.
            access.releases(None)?;
        }
        let Resolved { id: commit, commit: version, .. } = self.resolve_for(&access, reference).await?;
        let mut pin = PinRef { run_id: version.git.run_id.clone(), commit, ..PinRef::default() };
        if let Some(name) = table {
            let Named { target, kind, path, column } = self.named(&access, &version, name).await?;
            (pin.kind, pin.label) = (kind, Some(name.to_owned()));
            (pin.canonical_path, pin.column, pin.port) = (Some(path), column, target.port.clone());
            let gone = || Error::NotFound(format!("this version has no rows of {name}"));
            pin.snapshot_hash = Some(table_version(version.tables.get(&target).ok_or_else(gone)?)?);
            let computed = self.meta(&version).await?.computed.contains(&target.node);
            pin.lineage_hash = computed.then_some(target.node.0);
        }
        let id = Uuid::now_v7().simple().to_string();
        let body = Bytes::from(encode_cbor(&pin)?);
        match self.stores().tables().keep(&RefKeys::pin(&id), (None, None), body, &pin.commit).await? {
            true => {
                if !access.sees_all() {
                    // The run may be about tables that the caller does not know.
                    pin.run_id.clear();
                }
                Ok((id, pin))
            }
            false => Err(Error::PlanStale),
        }
    }

    /// The table behind `file.tlane:table` or `file.tlane:table.column`.
    async fn named(&self, access: &Access<'_>, commit: &Commit, name: &str) -> Result<Named> {
        let column = split_column(name);
        // Nobody learns whether something exists that they may not see.
        if !column.is_some_and(|(table, _)| access.sees(table)) {
            access.table(name)?;
        }
        let views = self.views(commit).await?;
        // A result of a loop has a dot in its name as well, and is no column.
        access.table(if views.contains_key(name) {
            name
        } else {
            column.map_or(name, |(table, _)| table)
        })?;
        // The table that stores something. A view may only borrow it, and an alias may show only some of it. A caller
        // does not learn the name of a table that it cannot see.
        let owner = |target: &TargetKey| {
            let owns = |view: &View| view.row == *target && view.sources().all(|source| source == target);
            let whole = |view: &View| {
                commit.schemas.get(target).is_some_and(|schema| *view == View::plain(target, schema))
            };
            let owners = views.iter().filter(|(name, view)| owns(view) && access.sees(name));
            owners.min_by_key(|(name, view)| (!whole(view), *name)).map(|(name, view)| (name.clone(), view))
        };
        let table = views.get(name).map(|view| {
            let path = owner(&view.row).map_or_else(|| name.to_owned(), |(owner, _)| owner);
            Named { target: view.row.clone(), kind: PinKind::Table, path, column: None }
        });
        let found = table.or_else(|| {
            let (table, column) = column?;
            let columns = &views.get(table)?.columns;
            let (_, target, place) = columns.iter().find(|(field, ..)| field.name == column)?;
            let own = owner(target).and_then(|(owner, view)| {
                let (field, ..) = view.columns.iter().find(|(_, _, own)| own == place)?;
                Some(format!("{owner}.{}", field.name))
            });
            Some(Named {
                target: target.clone(),
                kind: PinKind::Column,
                path: own.unwrap_or_else(|| name.to_owned()),
                column: Some(*place),
            })
        });
        found.ok_or_else(|| Error::NotFound(format!("no table or column {name} here")))
    }

    pub(crate) async fn unpin(&self, caller: &Caller, id: &str) -> Result<bool> {
        let access = access::enter(&self.config().store_id, caller, Permission::Branches)?;
        access.whole()?;
        names::id("pin", id)?;
        let (refs, key) = (self.stores().refs(), RefKeys::pin(id));
        let state = refs.get(&key).await?;
        let Some(body) = &state.body else { return Ok(false) };
        let pin: PinRef = decode_cbor(body)?;
        // Whoever could have made the pin may remove it.
        let name = pin.label.as_deref().or(pin.canonical_path.as_deref());
        access.releases(match pin.kind {
            PinKind::Commit => None,
            PinKind::Table => name,
            PinKind::Column => name.map(|name| split_column(name).map_or(name, |(table, _)| table)),
        })?;
        match refs.cas(&key, state.token.as_ref(), None).await? {
            true => Ok(true),
            false => Err(Error::PlanStale),
        }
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
