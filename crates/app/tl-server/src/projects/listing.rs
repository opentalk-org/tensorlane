//! One line for each project: whether it opens, and what happened there last.
use serde_json::{Value, json};
use tl_api::{Operation, Reply, RunState};
use tl_core::Result;

use super::{branch, told};
use crate::neighbours::{Presence, Seen, Slot};
use crate::server::Server;

/// The project as the list shows it. One whose store does not answer still has a name, and says why.
pub(super) async fn item(server: &Server, seen: &Seen, fingerprints: &[String]) -> Value {
    let name = seen.slot.name();
    // The usual branch may be none of theirs. `about` then finds another one.
    let branch = Some(seen.slot.branch()).filter(|branch| seen.access.scope().enters(branch));
    let mut item = json!({ "name": name, "branch": branch, "state": "open" });
    let presence = match &seen.slot {
        Slot::Open(_) if server.removed(name) => {
            item["state"] = "removed".into();
            return item;
        }
        Slot::Open(project) => Ok(Presence::Here(project.store.clone())),
        Slot::Listed(listed) => listed.host.store(),
    };
    let known = match presence {
        Ok(Presence::Here(_)) => about(server, seen, &mut item, fingerprints).await,
        Ok(Presence::Empty) => {
            item["state"] = "empty".into();
            Ok(())
        }
        Ok(Presence::Hosted) => {
            item["state"] = "hosted".into();
            Ok(())
        }
        Err(error) => Err(error),
    };
    if let Err(error) = known {
        item["state"] = "failed".into();
        item["overview"] = json!({ "error": told(server, &error) });
    }
    item
}

async fn about(server: &Server, seen: &Seen, item: &mut Value, fingerprints: &[String]) -> Result<()> {
    let entry = server.look(seen).await?;
    let (project, caller) = (&entry.project, entry.caller(entry.access.scope()));
    let heads = project.engine.branches(&caller).await?;
    let updated = heads.iter().map(|head| head.updated_at).max();
    item["summary"] = json!({ "branches": heads.len(), "updated_at": updated, "run": null });
    let Some(branch) = branch(&entry).await? else { return Ok(()) };
    item["branch"] = json!(branch);
    let head = heads.iter().find(|head| head.name == branch);
    item["overview"] = json!({ "head": head.map(|head| &head.commit),
        "updated_at": head.map(|head| head.updated_at), "run": null });
    if let Some(found) = project.engine.run_info(&caller, &branch, None).await? {
        let progress = &found.info.progress;
        let (state, commit) = match &progress.state {
            RunState::Queued | RunState::Running => ("running", None),
            RunState::Succeeded(commit) => ("ok", Some(commit)),
            RunState::Partial(commit) => ("failed", Some(commit)),
            RunState::Failed => ("failed", None),
            RunState::Cancelled => ("interrupted", None),
        };
        // Only the end of the run that made the head is known without reading more.
        let finished = head.filter(|head| Some(&head.commit) == commit).map(|head| head.updated_at);
        item["overview"]["run"] = json!({ "state": state, "finished_at": finished,
            "message": found.info.run_message, "error": found.info.error.as_ref().map(ToString::to_string) });
        item["summary"]["run"] = json!(progress);
    }
    let asked = Operation::PlanFingerprint { branch };
    if fingerprints.iter().any(|name| name == seen.slot.name())
        && entry.access.allows(&asked).is_ok()
        && let Some(extension) = &project.extension
        && let Some(replies) = extension.answer(&caller, asked).await?
        && let Some(Reply::PlanFingerprint(print)) = replies.first()
    {
        item["fingerprint"] = json!(print.fingerprint);
    }
    Ok(())
}
