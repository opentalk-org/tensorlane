//! SDK entry point. Source bytes and branch selection are revalidated by
//! the project owner. The client never opens a catalog or an object store.
use super::plan;
use tl_api::{EditAction, EditRequest, Target};
use tl_core::{Result, invalid};

pub fn local_edit(
    store: Option<String>,
    branch: Option<String>,
    address: String,
    action: String,
    locked: bool,
) -> Result<u8> {
    let action = match action.as_str() {
        "append" => EditAction::Append,
        "upsert" => EditAction::Upsert,
        "delete" => EditAction::Delete,
        _ => return Err(invalid("expected append, upsert or delete")),
    };
    let (store, root, selection) = plan::prepare(store, branch, (address, Vec::new()), None, None, locked)?;
    if !selection.overrides.is_empty() {
        return Err(invalid("edit sources require pinned dependencies"));
    }
    let Target::File { path, mut names } = selection.selection.target else {
        return Err(invalid("expected file.tlane:table"));
    };
    let name = names.pop().ok_or_else(|| invalid("expected file.tlane:table"))?;
    let request = EditRequest {
        source: selection.source,
        path,
        name,
        action,
        locked,
        branch: selection.branch,
        local_branch: selection.local_branch,
        user_branch: selection.user_branch,
    };
    let commit = plan::submit(&store, &root, |session| async move {
        session.edit(request, std::io::stdin().lock()).await
    })?;
    crate::tools::emit(|out| {
        serde_json::to_writer(&mut *out, &serde_json::json!({"commit_id": commit}))?;
        writeln!(out)
    })?;
    Ok(0)
}
