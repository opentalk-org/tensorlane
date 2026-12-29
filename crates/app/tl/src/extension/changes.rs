//! What differs between the files of two versions, as Git tells it.
use serde_json::{Value, json};
use tl_api::{ChangedFile, ChangesRequest, Json, Revision};
use tl_core::{Map, Result, invalid, repo_path, runtime};
use tl_repo::{Content, EMPTY_TREE, GitRepository};
use tl_run::{Caller, CommitId, GitRevision, Preview};

use super::HostOperations;
use super::code::{Code, find};
use crate::source::{blocking, repository};

/// Files that one comparison lists. It says whether there are more.
const FILES: usize = 2000;
/// Lines of one page of a file.
const LINES: u64 = 2000;
/// The largest file whose whole text is sent.
const TEXT: u64 = 1 << 20;

struct Side {
    /// `None` before the first version.
    code: Option<Code>,
    commit: Option<CommitId>,
}

async fn side(host: &HostOperations, caller: &Caller, branch: &str, at: Revision) -> Result<Side> {
    let commit = if let Revision::Commit(id) = &at { Some(id.clone()) } else { None };
    if at == Revision::Empty {
        return Ok(Side { code: None, commit });
    }
    if matches!(at, Revision::Proposed(..) | Revision::Checkout) && host.fixed().await? {
        return Err(invalid("a hosted project has no checkout to compare"));
    }
    Ok(Side { code: Some(find(host, caller, branch, at).await?), commit })
}

fn tree(repo: &GitRepository, code: Option<&Code>) -> Result<(GitRevision, Map<String, Preview>)> {
    let Some(code) = code else { return Ok((GitRevision::parse(EMPTY_TREE)?, Map::new())) };
    let (source, overrides) = code.freeze(repo)?;
    Ok((repo.source_tree(&source)?, overrides))
}

fn content(content: Content) -> Value {
    match content {
        Content::Absent => Value::Null,
        Content::Text(text) => json!({ "text": text }),
        Content::Opaque { bytes } => json!({ "bytes": bytes }),
    }
}

fn file(repo: &GitRepository, trees: [GitRevision; 2], file: &ChangedFile) -> Result<Value> {
    let path = repo_path(&file.path)?;
    let old = file.old_path.as_deref().map(repo_path).transpose()?;
    let paths: Vec<&str> = [path].into_iter().chain(old).collect();
    let patch = repo.file_patch(trees.clone(), repo, &paths, file.from, LINES)?;
    let hunks = patch.hunks.iter().map(|hunk| {
        json!({ "old": hunk.old_start, "new": hunk.new_start, "lines": hunk.lines, "words": hunk.words })
    });
    let hunks: Vec<Value> = hunks.collect();
    let mut answer = json!({ "path": path, "binary": patch.binary, "hunks": hunks, "next": patch.next });
    // Later pages need the texts no more.
    if file.from == 0 {
        answer["before"] = content(repo.content(&trees[0], old.unwrap_or(path), TEXT)?);
        answer["after"] = content(repo.content(&trees[1], path, TEXT)?);
    }
    Ok(answer)
}

/// Dependencies that other code replaces on one side only, or with something else.
fn replaced([old, new]: [&Map<String, Preview>; 2]) -> Vec<Value> {
    let aliases = old.keys().chain(new.keys().filter(|alias| !old.contains_key(*alias)));
    let changed = aliases.filter(|alias| old.get(*alias) != new.get(*alias));
    let entry = |alias: &String| {
        let status = match (old.get(alias), new.get(alias)) {
            (None, _) => "A",
            (_, None) => "D",
            _ => "M",
        };
        json!({ "path": format!("@{alias}/"), "status": status, "dependency": true })
    };
    changed.map(entry).collect()
}

pub(super) async fn between(host: &HostOperations, caller: &Caller, request: ChangesRequest) -> Result<Json> {
    let ChangesRequest { branch, from, to, file: one } = request;
    if matches!(from, Revision::Proposed(..)) || to == Revision::Empty {
        return Err(invalid("local changes can only be the new side, and the new side must exist"));
    }
    let (old, new) = (side(host, caller, &branch, from).await?, side(host, caller, &branch, to).await?);
    let root = host.project.root.clone();
    let answer = blocking(move || {
        let repo = repository(&root)?;
        let ((before, pins), (after, now)) =
            (tree(&repo, old.code.as_ref())?, tree(&repo, new.code.as_ref())?);
        let trees = [before, after];
        if let Some(one) = &one {
            return file(&repo, trees, one);
        }
        let (files, truncated) = repo.changed_files(trees, &repo, FILES)?;
        let files = files.into_iter().map(|file| {
            json!({ "path": file.path, "old_path": file.old_path, "status": file.status.to_string(),
                "added": file.added, "removed": file.removed })
        });
        let files: Vec<Value> = files.chain(replaced([&pins, &now])).collect();
        Ok(json!({ "from": old.commit, "to": new.commit, "files": files, "truncated": truncated }))
    });
    serde_json::from_value(answer.await?).map_err(runtime)
}
