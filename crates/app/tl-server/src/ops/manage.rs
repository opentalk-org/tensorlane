//! Collection, pins, comparisons, secrets and tokens.
use tl_api::{Change, Gc, Maintenance, Reply, Secrets, Tokens};
use tl_core::{Error, Result, invalid};
use tl_engine::{PinKind, PinRef, TableDiff};
use tl_run::{Caller, GcPolicy};
use tl_types::GcMode;

use super::{Task, unavailable};
use crate::http::{Answer, complete, lines};
use crate::source::Project;

fn change(change: Change) -> Reply {
    Reply::Change(Box::new(change))
}

fn pinned((id, pin): (String, PinRef)) -> Reply {
    let kind = match pin.kind {
        PinKind::Commit => "commit",
        PinKind::Table => "table",
        PinKind::Column => "column",
    };
    change(Change::Pin {
        kind: kind.into(),
        id,
        path: pin.label.unwrap_or_default(),
        canonical_path: None,
        column: None,
        port: None,
        commit: pin.commit,
        lineage: pin.lineage_hash,
        snapshot: pin.snapshot_hash,
    })
}

/// Tables whose rows differ between two versions. `port` is the name of the table.
async fn diff(project: &Project, caller: &Caller, range: &str) -> Result<Vec<Reply>> {
    let (before, after) =
        range.split_once("..").ok_or_else(|| invalid("a range has the form before..after"))?;
    let tables = project.engine.diff(caller, before, after).await?.into_iter();
    let output = |table: TableDiff| {
        change(Change::Output {
            lineage: table.target.node.0,
            port: table.target.port.unwrap_or(table.name),
            block: None,
            before: table.before,
            after: table.after,
        })
    };
    Ok(tables.map(output).collect())
}

async fn collect(project: &Project, caller: &Caller, gc: Gc) -> Result<Vec<Reply>> {
    if gc.drop.is_some() {
        return Err(unavailable("withdrawing one table"));
    }
    if gc.policy.is_some() && !gc.dry_run {
        return Err(invalid("only a dry run takes another policy"));
    }
    let own = gc.policy.as_deref().map(serde_json::from_str::<GcPolicy>).transpose();
    let own = own.map_err(|error| invalid(format!("policy: {error}")))?;
    let state = project.engine.gc_stamp(caller).await?;
    if gc.stamp.is_some_and(|seen| seen != state) {
        return Err(Error::PlanStale);
    }
    let policy = own.as_ref().unwrap_or(&project.retention);
    let done = project.engine.gc(caller, GcMode::Manual, gc.dry_run, policy).await?;
    let bytes = |when: bool| if when { done.deleted_bytes } else { 0 };
    let mut changes = vec![change(Change::Collection {
        dry_run: gc.dry_run,
        target: None,
        protected: false,
        retired_bytes: 0,
        expired_failures: 0,
        reclaimable_bytes: bytes(gc.dry_run),
        deleted_bytes: bytes(!gc.dry_run),
        selected: done.deleted_objects,
        selected_bytes: done.deleted_bytes,
        stamp: state,
    })];
    if gc.dry_run && !gc.brief {
        let left = project.engine.leftovers(caller, &gc.branch, policy).await?.into_iter();
        changes.extend(left.map(|left| change(Change::candidate(left, policy, done.server_time_ms))));
    }
    Ok(changes)
}

impl Task {
    pub(super) async fn maintain(&self, caller: Caller, work: Maintenance) -> Result<Answer> {
        let (project, by) = (self.entry.project.clone(), caller.clone());
        match work {
            Maintenance::Policy(None) => Answer::one(change(Change::Policy(project.retention.clone()))),
            // The host configures it, for all replicas.
            Maintenance::Policy(Some(_)) => Err(unavailable("another policy")),
            Maintenance::Diff { range } => Answer::many(diff(&project, &caller, &range).await?),
            Maintenance::Pins => Answer::many(project.engine.pins(&caller).await?.into_iter().map(pinned)),
            Maintenance::Gc(gc) => {
                let work = async move { lines(&collect(&project, &caller, gc).await?) };
                self.change(&by, work).await
            }
            Maintenance::Pin { target, reference } => {
                let work = async move {
                    let at = reference.as_deref().unwrap_or(&project.branch);
                    let pin = match target.contains(".tlane:") {
                        true => project.engine.pin(&caller, at, Some(&target)).await?,
                        false => project.engine.pin(&caller, &target, None).await?,
                    };
                    lines(&[pinned(pin)])
                };
                self.change(&by, work).await
            }
            Maintenance::Unpin(id) => {
                let work = async move {
                    match project.engine.unpin(&caller, &id).await? {
                        true => Ok(Default::default()),
                        false => Err(Error::NotFound(format!("no pin {id}"))),
                    }
                };
                self.change(&by, work).await
            }
        }
    }

    pub(super) async fn secrets(&self, caller: Caller, secrets: Secrets) -> Result<Answer> {
        let project = self.entry.project.clone();
        match secrets {
            Secrets::List => Answer::one(Reply::Secrets(project.vault.list().await?)),
            Secrets::Get { name } => Answer::one(Reply::Secret(project.vault.get(&name).await?)),
            Secrets::Set { name, value } => {
                let work = async move { project.vault.set(&name, &value).await.map(|()| Default::default()) };
                self.change(&caller, work).await
            }
            Secrets::Remove { name } => {
                let work = async move { project.vault.remove(&name).await.map(|()| Default::default()) };
                self.change(&caller, work).await
            }
        }
    }

    pub(super) async fn tokens(&self, caller: Caller, tokens: Tokens) -> Result<Answer> {
        let (server, store) = (self.server.clone(), self.entry.project.store.clone());
        match tokens {
            Tokens::List => Answer::one(Reply::Tokens(server.registry.list(&store).await?)),
            Tokens::Create { name, preset, access } => {
                let mut access = *access;
                if let Some(preset) = preset {
                    access.add(&preset)?;
                }
                // Nobody keeps the answer, because it has the secret. A repeated request replaces the token.
                let work = async move {
                    server.registry.create_once(&store, &name, access, caller.once.as_ref()).await
                };
                let (token, secret) = complete(work).await?;
                Answer::one(Reply::Token { token: Box::new(token), secret })
            }
            Tokens::Revoke { token } => {
                let work =
                    async move { server.registry.revoke(&store, &token).await.map(|()| Default::default()) };
                self.change(&caller, work).await
            }
        }
    }
}
