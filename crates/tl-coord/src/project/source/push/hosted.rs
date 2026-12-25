//! Two co-located owners exchange a typed export. The client can select the
//! receiving project but cannot edit the inventory, Git closure or grants.
use super::{
    ArtifactReader, Caller, Error, File, Project, Relay, Result, Store, SyncStore, incoming, invalid,
    preview, runtime,
};
use crate::project::{AssignedQuery, QueryResult};
use tl_core::Map;
use tl_pack::{Outbound, PackGrant, ReadGrant, VerifyPack};
use tl_run::{Origin, SourcePack};
use tl_store::{SeedInputs, SliceWriter, TransferTarget};

pub struct StoreTransfer {
    origin: Origin,
    push: Option<Box<tl_api::Publication>>,
    seed: SeedInputs,
    git: File,
    data: Option<(SourcePack, Outbound, Vec<ReadGrant>)>,
    slice: Option<SliceExport>,
}

/// The signed source assignment holds the exporting read snapshot until the
/// destination node has written every block of the slice.
pub struct SliceExport {
    statement: String,
    table: String,
    pub job: QueryResult<AssignedQuery>,
}

impl StoreTransfer {
    pub fn origin(&self) -> &Origin {
        &self.origin
    }
}

impl<S> Project<S>
where
    Store<S>: SyncStore + ArtifactReader + Clone + Send + 'static,
{
    pub async fn delegate(
        &self,
        caller: &Caller,
        branch: String,
        action: tl_api::Delegation,
    ) -> Result<StoreTransfer>
    where
        tl_store::QueryAccess<S>: tl_store::SignedReads,
    {
        use tl_api::Delegation;
        let (data, push, slice) = match action {
            Delegation::Fetch => (false, None, None),
            Delegation::Pull => (true, None, None),
            Delegation::Publish(request) => (true, Some(request), None),
            Delegation::Slice(statement) => (false, None, Some(statement)),
        };
        let (origin, mut seed, git) = self.export_source(caller, branch.clone()).await?;
        seed.native();
        let slice = match slice {
            Some(statement) => {
                let table = slice_table(&statement)?;
                let query = Self::pull_query(&table, Some(&statement));
                let commit = origin.commit.clone();
                let (_, job) = self.shared_query(caller, branch, query, commit, table.clone()).await?;
                Some(SliceExport { statement, table, job })
            }
            None => None,
        };
        let data = if data {
            let store = self.store.clone();
            let pin = origin.clone();
            Some(tokio::task::spawn_blocking(move || store.export(pin, true)).await.map_err(runtime)??)
        } else {
            None
        };
        Ok(StoreTransfer { origin, seed, git, data, push, slice })
    }

    pub async fn receive_transfer<'a>(
        &'a self,
        caller: &Caller,
        remote: String,
        transfer: StoreTransfer,
        upload: Relay<'a, (Vec<ReadGrant>, Vec<PackGrant>), Vec<String>>,
        verify: Relay<'a, tl_job::QueryAssignment<VerifyPack>, ()>,
        slice: Relay<'a, (SliceExport, SliceWriter<S>), SliceWriter<S>>,
    ) -> Result<(Origin, Option<String>)> {
        self.authorize(caller)?;
        let StoreTransfer { origin, seed, git, data, push, slice: export } = transfer;
        if &origin.store == self.store() || !tl_run::remote_name(&remote) || tl_run::override_store(&remote) {
            return Err(invalid("invalid hosted transfer scope"));
        }
        if let Some(request) = push {
            let (mut pack, guard, reads) = data.ok_or(Error::PlanStale)?;
            if pack.origin != origin {
                return Err(Error::PlanStale);
            }
            let tl_api::Publication { source, destination, expected } = *request;
            pack.expected = expected;
            // Only a verified original execution delivered directly by its
            // owner can qualify. Client manifests never enter this path.
            let trusted = seed.clean.as_ref() == Some(&pack.git)
                && super::clean(&destination, &origin.git, &source, &pack.git);
            let id = self
                .install(
                    caller,
                    destination,
                    pack,
                    git,
                    trusted,
                    (Box::new(move |writes| upload((reads, writes))), verify),
                )
                .await?;
            drop(guard);
            return Ok((origin, Some(id)));
        }
        let name = format!("{remote}/{}", origin.branch);
        self.track(caller, remote, origin.clone(), seed, git).await?;
        if let Some(export) = export {
            let id = self.receive_slice(name, &origin, export, slice).await?;
            return Ok((origin, Some(id)));
        }
        let Some((pack, guard, reads)) = data else { return Ok((origin, None)) };
        let _active = self.reserve().await?;
        let (_, tracked, copy) = self.store.history().tracking(&name)?;
        if tracked != origin || pack.origin != origin {
            return Err(Error::PlanStale);
        }
        if copy.is_some() {
            return Ok((origin, copy));
        }
        let archives = self.archives();
        let (pack, schema, bindings) = tokio::task::spawn_blocking(move || {
            let repo = archives.mirror(&pack.origin)?;
            let current = preview::archived(&repo, pack.origin.git.clone())?.current;
            let (schema, names) = incoming(current, &pack)?;
            let mut bindings = Map::new();
            for (name, t) in names.tables {
                if t.ephemeral || names.unresolved.contains(&name) {
                    continue;
                }
                let Some(op) = schema.get(&t.row.node.0) else { continue };
                let port = t.row.port.as_deref().unwrap_or_default();
                if op.outputs.get(port) != Some(&t.schema)
                    || !t.schema.iter().enumerate().all(|(i, f)| t.columns.get(&f.name) == Some(&t.row.at(i)))
                {
                    return Err(invalid("hosted pull requires fully exposed stored ports"));
                }
                bindings.insert(name, t.row.target());
            }
            Ok::<_, Error>((pack, schema, bindings))
        })
        .await
        .map_err(runtime)??;
        let _reader = self.store.history().read_branch("main")?;
        let id = self
            .copy_snapshot(
                TransferTarget::Offline { name, bindings },
                pack,
                schema,
                Box::new(move |writes| upload((reads, writes))),
                verify,
            )
            .await?;
        drop(guard);
        Ok((origin, Some(id)))
    }
}

impl<S> Project<S>
where
    Store<S>: SyncStore + ArtifactReader + Clone + Send + 'static,
{
    /// Commit only after the node's final response, under a fresh check that
    /// the tracked origin is unchanged. A slice has its own offline identity.
    async fn receive_slice<'a>(
        &'a self,
        name: String,
        origin: &Origin,
        mut export: SliceExport,
        relay: Relay<'a, (SliceExport, SliceWriter<S>), SliceWriter<S>>,
    ) -> Result<String> {
        let _active = self.reserve().await?;
        let (_, tracked, _) = self.store.history().tracking(&name)?;
        Self::check_assignment(export.job.batches(), origin, &export.table, Some(&export.statement))?;
        if tracked != *origin {
            return Err(Error::PlanStale);
        }
        let namespace =
            tl_core::digest("offline-slice-v1", [&name, &origin.commit, &export.table, &export.statement]);
        let (statement, table) = (export.statement.clone(), export.table.clone());
        let _reader = self.store.history().read_branch("main")?;
        let root = relay((export, self.store.clone().slice_writer(namespace))).await?.finish()?;
        let (store, commit) = (self.store.clone(), origin.commit.clone());
        let tables = Map::from([(table, root)]);
        tokio::task::spawn_blocking(move || {
            store.history().publish_pull(&name, &commit, Some(statement), tables, Map::new(), Map::new())
        })
        .await
        .map_err(runtime)?
    }
}

/// A slice reads exactly one unqualified stored table of the offered commit.
pub fn slice_table(statement: &str) -> Result<String> {
    let query = tl_api::Query { statement: statement.into(), parameters: Default::default() };
    let parsed = tl_sql::PreparedQuery::parse(&query)?;
    let mut names = parsed.tables();
    match (names.next(), names.next()) {
        (Some((None, table)), None) if table.contains(':') => Ok(table.to_owned()),
        _ => Err(invalid("a slice reads one stored table, such as \"flow.tlane:input\"")),
    }
}
