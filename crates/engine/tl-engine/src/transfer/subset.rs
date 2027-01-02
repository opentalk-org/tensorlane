//! Copy some tables of a branch as they are.
use tl_core::{Error, Map, Result, Set};
use tl_types::{Commit, TargetKey};

use super::place::{Destination, Selection};
use crate::engine::LocalEngine;
use crate::refs::Side;
use crate::sql::View;

impl LocalEngine {
    /// Copy the data of the `wanted` tables of `commit` to `sink`. Also returns the number of new objects.
    pub(super) async fn subset(
        &self,
        wanted: &[String],
        (source, commit): (&Side<'_>, &Commit),
        (sink, to): (&Side<'_>, &Destination),
        branch: &str,
    ) -> Result<(Selection, u64)> {
        let names = named(wanted, &self.views(commit).await?, branch)?;
        // The columns of one table can be in several results.
        let picked: Set<&TargetKey> = names.values().flat_map(View::sources).collect();
        let (mut roots, mut schemas, mut changed) = (Vec::new(), Vec::new(), Map::new());
        for target in &picked {
            let gone = || Error::NotFound(format!("branch {branch} has no rows of {}", target.node));
            let schema = commit.schemas.get(*target).ok_or_else(gone)?;
            let root = commit.tables.get(*target).ok_or_else(gone)?;
            if to.base.tables.get(*target) != Some(root) || to.base.schemas.get(*target) != Some(schema) {
                changed.insert((*target).clone(), schema);
            }
            roots.push(root.clone());
            schemas.push(schema.clone());
        }
        to.check(&names, &changed)?;
        let meta = self.meta(commit).await?;
        let computed = picked.iter().map(|target| &target.node).filter(|node| meta.computed.contains(*node));
        let computed = computed.cloned().collect();
        let (roots, copied) =
            self.stores().tables().transfer_tables(source.origin, &sink.tables, &roots).await?;
        let tables = picked.into_iter().cloned().zip(schemas.into_iter().zip(roots)).collect();
        Ok((Selection { names, tables, computed }, copied))
    }
}

/// The tables that `wanted` stands for, each `file.tlane:table` or all of a `file.tlane`.
fn named(wanted: &[String], views: &Map<String, View>, branch: &str) -> Result<Map<String, View>> {
    let mut names = Map::new();
    for target in wanted.iter().collect::<Set<_>>() {
        let found: Vec<_> = if target.ends_with(".tlane") && !target.contains(':') {
            let file = format!("{target}:");
            views.range(file.clone()..).take_while(|(name, _)| name.starts_with(&file)).collect()
        } else {
            views.get_key_value(target).into_iter().collect()
        };
        if found.is_empty() {
            return Err(Error::NotFound(format!("branch {branch} has no table {target}")));
        }
        names.extend(found.into_iter().map(|(name, view)| (name.clone(), view.clone())));
    }
    Ok(names)
}
