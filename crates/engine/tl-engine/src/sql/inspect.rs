//! Rows of one version for an editor or a page, with what is known about the tables they come from.
use std::sync::Arc;

use tl_api::{ColumnInfo, Inspection, Permission, Query, Snapshot as Described, TableInfo};
use tl_core::{Error, Map, Result, Set, invalid};
use tl_graph::{Compilation, NodeId};
use tl_run::{Caller, CommitId};
use tl_sql::PreparedQuery;
use tl_tables::{BatchStream, column_roots};
use tl_types::{Commit, TargetKey};

use super::{Snapshot, View, pages, schema, unknown};
use crate::access::{self, Access};
use crate::engine::LocalEngine;
use crate::plan::{Head, Resolved};

/// How the source calls an operation.
pub(super) fn operation(source: Option<&Compilation>, node: &NodeId) -> Option<String> {
    let mut names = source?.names.ops.iter();
    names.find(|(_, nodes)| nodes.contains(node)).map(|(name, _)| name.clone())
}

fn one<'a>(tables: &Set<&'a str>) -> Result<&'a str> {
    match tables.iter().next() {
        Some(name) if tables.len() == 1 => Ok(name),
        _ => Err(invalid("a page and a trace need a query of exactly one stored table")),
    }
}

impl LocalEngine {
    /// Run a query over one version, and over one block of a table if `read` names one.
    pub(crate) async fn inspect(
        &self,
        caller: &Caller,
        branch: &str,
        query: &Query,
        read: &Inspection,
    ) -> Result<(Described, BatchStream)> {
        let access = access::enter(&self.config().store_id, caller, Permission::Read)?;
        let commit = self.inspected(&access, branch, read).await?;
        let query = PreparedQuery::parse(query)?;
        let (mut stored, mut system) = (Set::new(), false);
        for (qualifier, name) in query.tables() {
            if qualifier.is_some() {
                return Err(invalid("an inspection reads one version, so its tables have no qualifier"));
            }
            if schema(name).is_some() {
                access.reads_all()?;
                system = true;
            } else {
                access.table(name)?;
                stored.insert(name);
            }
        }
        let paged = read.block.is_some() || read.position.is_some() || read.trace;
        if system && paged {
            return Err(invalid("a system table has no blocks and no traces"));
        }
        let source = self.source_of(&read.commit, &commit).await;
        let views = self.views(&commit).await?;
        // Only a caller that sees every table may learn which run and which code made them.
        let git = if access.sees_all() { commit.git.clone() } else { Default::default() };
        let mut described = Described {
            commit: read.commit.clone(),
            git_sha: git.git_sha,
            run_id: git.run_id,
            ..Described::default()
        };
        if read.trace {
            let position = read.position.ok_or_else(|| invalid("a trace needs the position of a row"))?;
            let cell = (one(&stored)?, position, read.trace_column.as_deref());
            let (lineage, traced) = self.lineage(&access, (&commit, &views), cell, source.as_deref()).await?;
            (described.lineage, described.traced) = (Some(lineage), traced);
        } else if read.trace_column.is_some() {
            return Err(invalid("only a trace has a column"));
        }
        let mut page = None;
        if paged {
            one(&stored)?;
        }
        for name in stored {
            let view = views.get(name).ok_or_else(|| unknown(name, &commit))?;
            let place = (read.block.unwrap_or(0), read.position);
            let (info, rows) = self.described(&commit, view, place, source.as_deref()).await?;
            described.tables.insert(name.to_owned(), info);
            page = paged.then_some(rows);
        }
        let first = Snapshot {
            branch: read.live.then(|| branch.to_owned()),
            id: Some(read.commit.clone()),
            commit,
            page,
            ..Snapshot::default()
        };
        Ok((described, pages(self.answer(query, first, &[], access.heads_only()).await?)))
    }

    /// The version that an inspection names. A live one is the tip of its branch.
    async fn inspected(&self, access: &Access<'_>, branch: &str, read: &Inspection) -> Result<Commit> {
        access.branch(branch)?;
        if read.live || access.heads_only() {
            let Resolved { id, commit, .. } = self.resolve_head(branch).await?;
            if id == read.commit {
                return Ok(commit);
            }
            // An older version could be one of another branch.
            return Err(if read.live {
                Error::PlanStale
            } else {
                Error::PermissionDenied("this token only allows the newest version of a branch".into())
            });
        }
        self.commit(&read.commit).await
    }

    /// The code behind a version, which adds names to what the version tells itself. The rows of a version that
    /// was pulled are here even if its code is not.
    pub(super) async fn source_of(&self, id: &CommitId, commit: &Commit) -> Option<Arc<Compilation>> {
        let run = &commit.git.run_id;
        if run.is_empty() {
            return None;
        }
        let head = Head { id: Some(id.clone()), commit: commit.clone(), ..Head::default() };
        let source = self.earlier(&head).await.ok()?;
        if self.known_compilation(run).is_none() {
            self.remember_compilation(run, &source);
        }
        Some(source)
    }

    /// What is known about a table, and the positions of the rows in one of its blocks.
    async fn described(
        &self,
        commit: &Commit,
        view: &View,
        (block, position): (u64, Option<u64>),
        source: Option<&Compilation>,
    ) -> Result<(TableInfo, std::ops::Range<u64>)> {
        let table = |target: &TargetKey| {
            let gone = || Error::NotFound(format!("this version has no rows of {}", target.node));
            commit.tables.get(target).ok_or_else(gone)
        };
        let root = table(&view.row)?;
        let page = self.tables_of(commit).block_page(root, block, position).await?;
        let page = page.ok_or_else(|| {
            Error::NotFound(match position {
                Some(position) => format!("the table has no row {position}"),
                None => format!("the table has no block {block}"),
            })
        })?;
        let mut versions = Map::new();
        let mut columns = Map::new();
        for (field, target, column) in &view.columns {
            if !versions.contains_key(target) {
                let width = commit.schemas.get(target).map_or(0, Vec::len);
                versions.insert(target, column_roots(table(target)?, width)?);
            }
            let info = ColumnInfo {
                producer: target.node.0.clone(),
                version: versions[target].get(*column).cloned(),
                key: field.key,
                display_type: field.ty.to_string(),
            };
            columns.insert(field.name.clone(), info);
        }
        let port = view.row.port.clone().unwrap_or_default();
        let info = TableInfo {
            rows: root.rows,
            blocks: page.blocks,
            block: page.block,
            next: (page.block + 1).min(page.blocks),
            producer: view.row.node.0.clone(),
            domain: format!("{}:{port}", view.row.node.0),
            port,
            columns,
            operation: operation(source, &view.row.node),
        };
        Ok((info, page.rows))
    }
}
