//! Collection, pins, comparisons, secrets and tokens.
use tl_api::{Change, CollectionMode, Gc, Maintenance, Reply, Secrets, Tokens};
use tl_core::{Error, Result, invalid, runtime};
use tl_engine::{PinKind, PinRef};
use tl_run::{Caller, GcPolicy};
use tl_types::GcMode;

use super::Task;
use crate::http::{Answer, complete, lines};
use crate::server::Server;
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
        canonical_path: pin.canonical_path,
        column: pin.column,
        port: pin.port,
        commit: pin.commit,
        lineage: pin.lineage_hash,
        snapshot: pin.snapshot_hash,
    })
}

/// What differs between two versions: source, operations, results and what those took.
async fn diff(project: &Project, caller: &Caller, range: &str) -> Result<Vec<Reply>> {
    let (before, after) =
        range.split_once("..").ok_or_else(|| invalid("a range has the form before..after"))?;
    let compared = project.engine.compare_commits(caller, before, after).await?;
    Ok(compared.changes.into_iter().map(change).collect())
}

fn policy(text: &str) -> Result<GcPolicy> {
    serde_json::from_str(text).map_err(|error| invalid(format!("policy: {error}")))
}

/// One collection of a project at a time runs here, so that none of them changes what another one has checked.
async fn collect(server: &Server, project: &Project, caller: &Caller, gc: Gc) -> Result<Vec<Reply>> {
    if gc.policy.is_some() && !gc.dry_run {
        return Err(invalid("only a dry run takes another policy"));
    }
    let own = gc.policy.as_deref().map(policy).transpose()?;
    let turn = server.collections.get(&project.name).ok_or_else(|| runtime("a project without a turn"))?;
    let _turn = turn.lock().await;
    // Everything else is read after this, so a change in between makes the stamp look old and never too new.
    let state = project.engine.gc_stamp(caller).await?;
    let policy = match own {
        Some(own) => own,
        None => project.retention.policy().await?,
    };
    let policy = &policy;
    if let Some(table) = gc.drop {
        // Withdrawing takes no stamp, so this asks again with the policy at hand. It never deletes what a branch,
        // tag or pin needs, and fails if the branch moves.
        if let Some(seen) = gc.stamp
            && (seen != state || project.engine.gc_stamp(caller).await? != seen)
        {
            return Err(Error::PlanStale);
        }
        let left = project.engine.withdraw(caller, &gc.branch, &table, gc.dry_run, policy).await?.candidate;
        return Ok(vec![change(Change::Collection {
            dry_run: gc.dry_run,
            target: Some(table),
            protected: left.protected,
            retired_bytes: if gc.dry_run { 0 } else { left.bytes },
            expired_failures: 0,
            reclaimable_bytes: left.bytes,
            deleted_bytes: 0,
            selected: 1,
            selected_bytes: left.bytes,
            stamp: state,
        })]);
    }
    let mode = match gc.mode {
        CollectionMode::Manual => GcMode::Manual,
        CollectionMode::Auto => GcMode::Auto,
        CollectionMode::Compact => GcMode::Compact,
        CollectionMode::Full => GcMode::Full,
    };
    let done = project.engine.gc_with(caller, mode, gc.dry_run, policy, gc.stamp).await?;
    if let Some(counts) = server.counts.get(&project.name).filter(|_| !gc.dry_run) {
        counts.free(done.deleted_bytes);
    }
    let bytes = |when: bool| if when { done.deleted_bytes } else { 0 };
    let mut changes = vec![change(Change::Collection {
        dry_run: gc.dry_run,
        target: None,
        protected: false,
        retired_bytes: 0,
        expired_failures: done.expired_failures,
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
            Maintenance::Policy(None) => {
                Answer::one(change(Change::Policy(project.retention.policy().await?)))
            }
            Maintenance::Policy(Some(text)) => {
                let policy = policy(&text)?;
                policy.validate()?;
                let work = async move {
                    project.retention.change(&policy).await?;
                    lines(&[change(Change::Policy(policy))])
                };
                self.change(&by, work).await
            }
            Maintenance::Diff { range } => Answer::many(diff(&project, &caller, &range).await?),
            Maintenance::Pins => Answer::many(project.engine.pins(&caller).await?.into_iter().map(pinned)),
            Maintenance::Gc(gc) => {
                let server = self.server.clone();
                let work = async move { lines(&collect(&server, &project, &caller, gc).await?) };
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
                let (token, secret) = complete(self.admitted(work)).await?;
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
