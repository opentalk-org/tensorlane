//! Reads of code, versions and storage, and changes to services.
use super::{Caller, ObjectStore, Port, Project, Reply};
use tl_api::{Operation, ServiceChange, Storage};
use tl_core::{Result, invalid, runtime};

/// Move an answer the engine built into the shared type, without encoding it.
fn answer<T: serde::de::DeserializeOwned>(value: serde_json::Value) -> Result<T> {
    serde_json::from_value(value).map_err(runtime)
}

pub(super) async fn dispatch<S: ObjectStore + Clone + 'static>(
    port: Port<'_>,
    owner: &Project<S>,
    caller: &Caller,
    operation: Operation,
) -> Result<()> {
    let reply = match operation {
        Operation::PlanFingerprint { branch } => {
            Reply::PlanFingerprint(owner.plan_fingerprint(caller, branch).await?)
        }
        Operation::PlanFiles { branch, commit } => {
            Reply::PlanFiles(Box::new(owner.plan_files(caller, branch, commit).await?))
        }
        Operation::Editor { branch, at, requests } => {
            let at = owner.revision(caller, &branch, at).await?;
            let answers = owner.editor(caller, branch, at, requests).await?;
            Reply::Editor(answers.into_iter().map(answer).collect::<Result<_>>()?)
        }
        Operation::Changes(mut request) => {
            for side in [&mut request.from, &mut request.to] {
                *side = owner.revision(caller, &request.branch, std::mem::take(side)).await?;
            }
            Reply::Changes(answer(owner.changes(caller, *request).await?)?)
        }
        Operation::BranchHeads { branch } => Reply::BranchHeads(owner.branch_heads(caller, &branch)?),
        Operation::Storage(Storage::Usage { branch }) => {
            Reply::Storage(answer(owner.storage_usage(caller, branch).await?)?)
        }
        Operation::Storage(Storage::Evicted { commit }) => {
            Reply::Storage(answer(owner.evicted(caller, commit).await?)?)
        }
        Operation::Service { name, change } => {
            match change {
                ServiceChange::Scale(replicas) => owner.scale_online_service(caller, &name, replicas)?,
                ServiceChange::Drain => owner.drain_online_service(caller, &name)?,
            }
            return Ok(());
        }
        _ => return Err(invalid("reserved control stream")),
    };
    port.send(reply).await
}
