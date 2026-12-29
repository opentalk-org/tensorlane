//! Queries and the schema of a branch.
use futures::{StreamExt, stream};
use tl_api::{Inspection, ProjectSchema, Query, Reply, SchemaActor, SchemaColumn, SchemaTable, Source};
use tl_core::{Error, Map, Result};
use tl_engine::BatchStream;
use tl_graph::TypeSpec;
use tl_run::{Caller, CommitId, Scope};

use super::{Task, unavailable};
use crate::http::{Answer, record};

impl Task {
    /// The version behind a name that is no branch. A branch that nobody wrote to yet has none.
    async fn tagged(&self, caller: &Caller, name: &str) -> Result<Option<CommitId>> {
        let engine = &self.entry.project.engine;
        if engine.branches(caller).await?.iter().any(|head| head.name == name) {
            return Ok(None);
        }
        // Whoever sees only some tables gets the last version that changed one of them, which has the same rows.
        match engine.log(caller, name, 1).await {
            Ok(entries) => Ok(entries.into_iter().next().map(|entry| entry.commit)),
            Err(Error::NotFound(_)) => Ok(None),
            Err(error) => Err(error),
        }
    }

    pub(super) async fn sql(
        &self,
        caller: &Caller,
        branch: String,
        query: &Query,
        pin: Option<(Option<String>, CommitId)>,
        arrow: bool,
    ) -> Result<Answer> {
        let reference = match pin {
            None => branch,
            Some((None, commit)) => commit,
            Some((Some(_), _)) => return Err(unavailable("a query over another store")),
        };
        let batches = self.entry.project.engine.sql(caller, &reference, query).await?;
        Ok(self.rows(caller, batches, arrow))
    }

    /// What is known about one version, and the rows of a query over it.
    pub(super) async fn inspect(
        &self,
        caller: &Caller,
        branch: &str,
        query: &Query,
        read: &Inspection,
    ) -> Result<Answer> {
        let (snapshot, batches) = self.entry.project.engine.inspect(caller, branch, query, read).await?;
        let snapshot = record("Snapshot", &snapshot)?.into();
        Ok(match self.rows(caller, batches, false) {
            Answer::Lines(rows) => Answer::Lines(stream::iter([Ok(snapshot)]).chain(rows).boxed()),
            other => other,
        })
    }

    fn rows(&self, caller: &Caller, batches: BatchStream, arrow: bool) -> Answer {
        let open = self.server.queries.get(&self.entry.project.name).cloned();
        let limits = caller.scope.limits;
        // The count of open queries is that of these references.
        let batches = batches.map(move |batch| {
            let _open = &open;
            batch
        });
        Answer::rows(Box::pin(batches), (limits.rows, limits.bytes), arrow)
    }

    pub(super) async fn schema(
        &self,
        caller: &Caller,
        branch: String,
        commit: Option<CommitId>,
    ) -> Result<Answer> {
        let project = &self.entry.project;
        let commit = match commit {
            Some(commit) => {
                self.check_source(caller, &Source::Recorded(commit.clone())).await?;
                Some(commit)
            }
            None => self.tagged(caller, &branch).await?,
        };
        caller.scope.branch(&branch)?;
        let source = commit.clone().map_or(Source::Current, Source::Recorded);
        let no_previews = Map::new();
        let (frozen, heads) = tokio::try_join!(
            project.sources.freeze(&branch, &source, &no_previews),
            project.engine.branches(caller)
        )?;
        let (scope, names) = (&caller.scope, &frozen.compilation.names);
        let shown =
            names.tables.iter().filter(|(name, _)| !names.unresolved.contains(*name) && scope.sees(name));
        let tables = shown.map(|(name, table)| SchemaTable {
            target: name.clone(),
            external: names.editable.contains(name),
            columns: table
                .schema
                .iter()
                .filter(|field| !table.temp.contains(&field.name))
                .map(|field| SchemaColumn {
                    name: field.name.clone(),
                    ty: field.ty.to_string(),
                    nullable: matches!(field.ty, TypeSpec::Nullable(_)),
                    is_key: field.key,
                    is_media: field.ty.contains_blob(),
                })
                .collect(),
        });
        let methods = |name: &String| {
            frozen.actors.get(name).map(|methods| methods.keys().cloned().collect()).unwrap_or_default()
        };
        let actors = names.actors.keys().filter(|name| scope.offers(name));
        let actors = actors.map(|name| SchemaActor { target: name.clone(), methods: methods(name) });
        let apps = frozen.apps.iter().filter(|app| within(scope, app)).cloned();
        let schema = ProjectSchema {
            branches: heads.into_iter().map(|head| head.name).collect(),
            tables: tables.collect(),
            actors: actors.collect(),
            apps: apps.collect(),
            branch,
            commit,
        };
        Answer::one(Reply::Schema(Box::new(schema)))
    }
}

/// Whether a caller may learn about an app: only if it sees all tables that the app names.
fn within(scope: &Scope, app: &tl_api::SchemaApp) -> bool {
    app.read.iter().chain(&app.write).all(|table| scope.sees(table))
}
