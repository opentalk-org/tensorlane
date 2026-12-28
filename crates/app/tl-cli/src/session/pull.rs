//! Relay opaque scoped assignment metadata over authenticated streams. The
//! embedded node downloads directly and acknowledges each complete table.
use super::{Item, Session};
use std::path::Path;
use tl_api::{Delegation, Operation, Pull, Query, Reply};
use tl_core::{Error, Result, invalid};
use tl_net::{Payload, PeerStream};
use tl_run::Origin;

impl Session {
    pub(super) async fn tracked(&self, name: &str) -> Result<(String, Origin, Option<String>)> {
        let mut responses = self.request(Operation::Tracked(name.into())).await?;
        let Some(Item::Control(Reply::Tracking(canonical, origin, offline))) = responses.next().await? else {
            return Err(invalid("missing tracking record"));
        };
        responses.end("unexpected tracking response").await?;
        Ok((canonical, *origin, offline))
    }

    pub(crate) async fn pull(&self, remote: String, branch: String, slice: Option<String>) -> Result<String> {
        if self.hosted {
            // A joined destination node evaluates the slice over signed reads.
            let action = slice.map_or(Delegation::Pull, Delegation::Slice);
            let (_, id) = self.hosted_copy(remote, branch, action, None).await?;
            return id.ok_or(Error::PlanStale);
        }
        let name = format!("{remote}/{branch}");
        let origin = self.fetch(remote, branch).await?;
        self.materialize(&name, Some(origin), slice, false).await
    }

    /// Admission uses the tracked revision, never implicitly advances it.
    /// `again` copies what an earlier pull of the same revision left out.
    pub(super) async fn materialize(
        &self,
        reference: &str,
        expected: Option<Origin>,
        slice: Option<String>,
        again: bool,
    ) -> Result<String> {
        let (name, origin, downloaded) = self.tracked(reference).await?;
        let (remote, branch) = name.split_once('/').ok_or(Error::PlanStale)?;
        if expected.is_some_and(|o| o != origin) || !tl_run::remote_name(remote) || branch != origin.branch {
            return Err(Error::PlanStale);
        }
        if slice.is_none()
            && !again
            && let Some(id) = downloaded
        {
            return Ok(id);
        }
        if self.hosted {
            // A remote server cannot choose another login on the user's behalf.
            if name != reference || slice.is_some() {
                return Err(invalid("use the full alias:project/branch for a hosted seed"));
            }
            return self
                .hosted_copy(remote.into(), branch.into(), Delegation::Pull, Some(origin))
                .await?
                .1
                .ok_or(Error::PlanStale);
        }
        let branch = origin.branch;
        let source = Self::upstream(remote).await?;
        if source.store != origin.store {
            return Err(Error::PlanStale);
        }
        let commit = origin.commit;
        let mut tables = Vec::new();
        if let Some(text) = &slice {
            let query = Query { statement: text.clone(), parameters: Default::default() };
            let parsed = tl_sql::PreparedQuery::parse(&query)?;
            let mut names = parsed.tables();
            let Some((None, table)) = names.next() else {
                return Err(invalid("expected one unqualified slice input"));
            };
            if !table.contains(':') || names.next().is_some() {
                return Err(invalid("slice requires one stored table"));
            }
            tables.push(table.to_owned());
        } else {
            let page = source.snapshot_tables(branch.clone(), commit.clone(), None).await?;
            if page.next.is_some() {
                return Err(invalid("pull exceeds 256 tables"));
            }
            tables = page.names;
        }
        if tables.is_empty() {
            return Err(invalid("no materialized tables to pull"));
        }
        let export =
            Pull { name: branch, commit: commit.clone(), slice: slice.clone(), tables: tables.clone() };
        let request = Pull { name, commit, slice, tables };
        let mut upstream = source.request(Operation::Pull(Box::new(export))).await?;
        let mut output = self.request(Operation::Pull(Box::new(request))).await?;
        while let Some(item) = upstream.next().await? {
            let Item::Source(frame) = item else {
                return Err(invalid("expected pull grant"));
            };
            let Payload::Bytes(data) = &*frame else {
                return Err(invalid("unexpected pull descriptor"));
            };
            output.lane.as_ref().unwrap().send(Payload::Bytes(data.clone())).await?;
            output.relay(&upstream).await?;
        }
        let Some(Item::Control(Reply::Moved(Some(id)))) = output.next().await? else {
            return Err(invalid("missing pull receipt"));
        };
        output.end("unexpected pull response").await?;
        Ok(id)
    }
}

impl Session {
    pub(crate) async fn promote(
        &self,
        name: &str,
        to: &str,
        destination: Option<String>,
        source: tl_run::Preview,
        copy: crate::CopyPack,
    ) -> Result<String> {
        if self.hosted || !tl_run::remote_name(to) {
            return Err(invalid("expected a fetched alias:project/branch for promotion"));
        }
        let remote = Session::connect(Path::new(to), None).await?;
        let origin = if name.contains(':') { Some(self.tracked(name).await?) } else { None };
        let destination = destination
            .unwrap_or_else(|| origin.as_ref().map_or_else(|| name.to_owned(), |(_, o, _)| o.branch.clone()));
        if origin.as_ref().is_none_or(|(_, o, _)| o.store != remote.store) {
            let expected = self.observed(to, &destination, &remote).await?;
            let Some((canonical, origin, _)) = origin else {
                return self.upload_to(remote, name, destination, None, expected, copy).await;
            };
            let (alias, branch) = canonical.split_once('/').ok_or(Error::PlanStale)?;
            if !tl_run::remote_name(alias) || origin.branch != branch {
                return Err(Error::PlanStale);
            }
            let upstream = Session::connect(Path::new(alias), None).await?;
            if upstream.store != origin.store {
                return Err(Error::PlanStale);
            }
            return upstream.upload_to(remote, branch, destination, Some(origin), expected, copy).await;
        }
        let (_, origin, _) = origin.ok_or(Error::PlanStale)?;
        let push = tl_api::Promotion { destination, origin, source };
        let mut response = remote.request(Operation::Promote(Box::new(push))).await?;
        let Some(Item::Control(Reply::Moved(Some(id)))) = response.next().await? else {
            return Err(invalid("missing publication receipt"));
        };
        response.end("unexpected push response").await?;
        Ok(id)
    }
}

impl super::Responses {
    pub(super) async fn relay(&mut self, to: &Self) -> Result<()> {
        let Some(Item::Source(frame)) = self.next().await? else {
            return Err(invalid("expected transfer grant or receipt"));
        };
        let Payload::Bytes(data) = &*frame else {
            return Err(invalid("unexpected transfer descriptor"));
        };
        to.lane.as_ref().unwrap().send(Payload::Bytes(data.clone())).await
    }

    /// Passes a scan's request for later grants to the store that owns the
    /// input, and its answer back.
    pub(super) async fn relay_page(&mut self, request: &Payload, inputs: &mut [Self]) -> Result<()> {
        let Payload::Bytes(data) = request else { return Err(invalid("unexpected page request")) };
        let (input, root, start): (usize, tl_core::Hash, u64) =
            serde_json::from_slice(&data[1..]).map_err(|_| invalid("invalid page request"))?;
        let owner = inputs.get_mut(input).ok_or(Error::PlanStale)?;
        let mut packet = vec![tl_api::EDIT_FRAGMENT];
        serde_json::to_writer(&mut packet, &(root, start)).map_err(tl_core::runtime)?;
        owner.lane.as_ref().ok_or(Error::PlanStale)?.send(Payload::Bytes(packet.into())).await?;
        owner.relay(self).await
    }

    pub(super) async fn finish_read(self) -> Result<()> {
        let ack = vec![tl_api::EDIT_FRAGMENT, b'[', b']'];
        self.lane.as_ref().unwrap().send(Payload::Bytes(ack.into())).await?;
        self.end("unexpected read acknowledgement").await
    }
}

impl Session {
    /// A sole upstream can execute the entire query. For joins across stores
    /// retain each exporting reader until the embedded worker finishes.
    pub(super) async fn sql_request(
        &self,
        branch: String,
        query: Query,
    ) -> Result<(super::Responses, Vec<super::Responses>)> {
        let mut inputs = Vec::new();
        if !self.hosted && query.statement.contains(':') && query.statement.contains('/') {
            let parsed = tl_sql::PreparedQuery::parse(&query)?;
            for (name, table) in parsed.tables() {
                let Some(name) = name.filter(|s| s.contains(':')) else { continue };
                let (remote, source) =
                    name.split_once('/').ok_or_else(|| invalid("expected alias:project/branch"))?;
                if !tl_run::remote_name(remote) {
                    return Err(invalid("expected one fetched SQL origin"));
                }
                let (_, origin, offline) = self.tracked(name).await?;
                if offline.is_some() {
                    continue;
                }
                if inputs.len() == 8 {
                    return Err(invalid("mixed SQL exceeds eight remote inputs"));
                }
                let upstream = Session::connect(Path::new(remote), None).await?;
                if origin.store != upstream.store || source != origin.branch {
                    return Err(Error::PlanStale);
                }
                if parsed.tables().all(|(alias, _)| alias == Some(name)) {
                    let op = Operation::Sql {
                        branch: origin.branch,
                        query,
                        pin: Some((Some(name.into()), origin.commit)),
                    };
                    return Ok((upstream.request(op).await?, vec![]));
                }
                let export = Pull {
                    name: origin.branch,
                    commit: origin.commit,
                    slice: None,
                    tables: vec![table.into()],
                };
                let reader = upstream.request(Operation::Pull(Box::new(export))).await?;
                inputs.push(((name.to_owned(), table.to_owned()), reader));
            }
        }
        if inputs.is_empty() {
            return Ok((self.request(Operation::Sql { branch, query, pin: None }).await?, vec![]));
        }
        let (tables, mut readers): (Vec<_>, Vec<_>) = inputs.into_iter().unzip();
        let local = self.request(Operation::Federated(branch, query, tables)).await?;
        for reader in &mut readers {
            reader.relay(&local).await?;
        }
        Ok((local, readers))
    }
}

impl Session {
    async fn observed(&self, to: &str, destination: &str, remote: &Self) -> Result<Option<Origin>> {
        match self.tracked(&format!("{to}/{destination}")).await {
            Ok((_, tip, _)) if tip.store == remote.store => Ok(Some(tip)),
            Ok(_) => Err(Error::PlanStale),
            Err(Error::VersionGone(_)) => Ok(None),
            Err(e) => Err(e),
        }
    }

    pub(crate) async fn hosted_push(
        &self,
        alias: &str,
        branch: String,
        to: &str,
        destination: Option<String>,
        source: tl_run::Preview,
    ) -> Result<String> {
        if !self.hosted || !tl_run::remote_name(to) || !tl_lang::valid_reference(&branch) {
            return Err(invalid("expected a hosted branch and destination project"));
        }
        let receiver = Self::connect(Path::new(to), None).await?;
        let destination = destination.unwrap_or_else(|| branch.clone());
        let expected = self.observed(to, &destination, &receiver).await?;
        let push = tl_api::Publication { source, destination, expected };
        receiver
            .receive(self, alias.into(), branch, None, Delegation::Publish(Box::new(push)))
            .await?
            .1
            .ok_or(Error::PlanStale)
    }

    /// The receiving owner must claim the grant before the source session
    /// releases it. The ticket stays off disk and never reaches a worker.
    pub(super) async fn hosted_copy(
        &self,
        remote: String,
        branch: String,
        action: Delegation,
        expected: Option<Origin>,
    ) -> Result<(Origin, Option<String>)> {
        if !tl_run::remote_name(&remote) || tl_run::override_store(&remote) {
            return Err(invalid("expected a registered source project"));
        }
        let upstream = Self::connect(Path::new(&remote), None).await?;
        self.receive(&upstream, remote, branch, expected, action).await
    }

    async fn receive(
        &self,
        upstream: &Self,
        remote: String,
        branch: String,
        expected: Option<Origin>,
        action: Delegation,
    ) -> Result<(Origin, Option<String>)> {
        if upstream.store == self.store || !upstream.hosted {
            return Err(invalid("expected a different hosted project"));
        }
        let data = !matches!(action, Delegation::Fetch);
        let mut offer = upstream
            .request(Operation::Delegate { branch: branch.clone(), target: self.store.clone(), action })
            .await?;
        let Some(Item::Control(Reply::Origin(offered))) = offer.next().await? else {
            return Err(Error::PlanStale);
        };
        if offered.store != upstream.store
            || offered.branch != branch
            || expected.is_some_and(|pin| pin != *offered)
        {
            return Err(Error::PlanStale);
        }
        let Some(Item::Source(frame)) = offer.next().await? else { return Err(Error::PlanStale) };
        let Payload::Bytes(bytes) = &*frame else { return Err(Error::PlanStale) };
        let ticket = serde_json::from_slice(&bytes[1..]).map_err(|_| Error::PlanStale)?;
        drop(frame);
        let mut result = self.request(Operation::Receive { remote, ticket }).await?;
        if !matches!(result.next().await?, Some(Item::Control(Reply::Claimed))) {
            return Err(Error::PlanStale);
        }
        offer.finish_read().await?;
        let Some(Item::Control(Reply::Origin(origin))) = result.next().await? else {
            return Err(Error::PlanStale);
        };
        let Some(Item::Control(Reply::Moved(id))) = result.next().await? else {
            return Err(Error::PlanStale);
        };
        result.end("unexpected hosted transfer receipt").await?;
        if offered != origin || id.is_some() != data {
            return Err(Error::PlanStale);
        }
        Ok((*origin, id))
    }
}
