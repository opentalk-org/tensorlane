//! Queries and the schema of a branch.
use futures::{StreamExt, stream};
use tl_api::{
    Access, BranchHead, Inspection, Permission, ProjectSchema, Query, Reply, SchemaActor, SchemaColumn,
    SchemaTable, Source,
};
use tl_core::{Error, Map, Result};
use tl_engine::BatchStream;
use tl_graph::TypeSpec;
use tl_run::{Caller, CommitId, Scope};

use super::{Task, unavailable};
use crate::http::{Answer, record};

/// Versions that are searched for one with a source.
const VERSIONS: usize = 1000;

impl Task {
    /// The version behind a name that is no branch, if there is one.
    async fn tagged(&self, caller: &Caller, name: &str) -> Result<Option<CommitId>> {
        let engine = &self.entry.project.engine;
        // Whoever sees only some tables gets the last version that changed one of them, which has the same rows.
        match engine.log(caller, name, 1).await {
            Ok(entries) => Ok(entries.into_iter().next().map(|entry| entry.commit)),
            Err(Error::NotFound(_)) => Ok(None),
            Err(error) => Err(error),
        }
    }

    /// The code that made the rows of a branch that the caller sees. A run with replaced dependencies has no source
    /// of its own, so that of the last version before it counts.
    ///
    /// The history that the caller sees may lack the newest versions, or whose runs made them. The schema has to
    /// describe the branch as it is now, and it still shows only what the caller sees.
    async fn made(&self, head: &BranchHead) -> Result<Source> {
        let project = &self.entry.project;
        let server = Caller::unlimited("schema", project.store.clone());
        // Most often the head has a source, and then no other version is read.
        for limit in [1, VERSIONS] {
            let versions = project.engine.log(&server, &head.commit, limit).await?;
            if let Some(version) = versions.into_iter().find(|version| !version.git_sha.is_empty()) {
                return Ok(Source::Recorded(version.commit));
            }
        }
        Err(Error::NotFound(format!("no recent version of {} has a source, run it first", head.name)))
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
        let open = self.server.query(&self.entry.project.name);
        let limits = caller.scope.limits;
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
        caller.scope.branch(&branch)?;
        let named = commit.clone().map_or(Source::Current, Source::Recorded);
        let ((), heads) =
            tokio::try_join!(self.check_source(caller, &named), project.engine.branches(caller))?;
        let head = heads.iter().find(|head| head.name == branch);
        let (commit, source) = match (commit, head) {
            (Some(commit), _) => (Some(commit), named),
            (None, Some(head)) => (None, self.made(head).await?),
            // A branch that nobody wrote to yet has the current code.
            (None, None) => {
                let commit = self.tagged(caller, &branch).await?;
                (commit.clone(), commit.map_or(Source::Current, Source::Recorded))
            }
        };
        let frozen = project.sources.freeze(&branch, &source, &Map::new()).await?;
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
        let apps = frozen.apps.iter().filter(|app| within(scope, app));
        let apps = apps.map(|app| shown_app(&self.entry.access, app));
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

/// An app without the names of actors and secrets that a caller could do nothing with.
fn shown_app(access: &Access, app: &tl_api::SchemaApp) -> tl_api::SchemaApp {
    use Permission::{Call, ReadSecret, Secrets, UseSecret};
    let mut app = app.clone();
    app.actors.retain(|name| access.require(Call, Some(name)).is_ok());
    app.secrets.retain(|name| {
        access.require(Secrets, None).is_ok()
            || [UseSecret, ReadSecret].iter().any(|may| access.require(*may, Some(name)).is_ok())
    });
    app
}

/// Whether a caller may learn about an app: only if it sees all tables that the app names.
fn within(scope: &Scope, app: &tl_api::SchemaApp) -> bool {
    app.read.iter().chain(&app.write).all(|table| scope.sees(table))
}
