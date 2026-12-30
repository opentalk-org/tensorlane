//! What differs between two versions: their files, as Git tells it, and their results.
use serde_json::{Value, json};
use tl_api::{Change, ChangedFile, ChangesRequest, EditorRequest, Json, Revision};
use tl_core::{Map, Result, Set, invalid, repo_path, runtime};
use tl_engine::OutputSize;
use tl_repo::{Content, EMPTY_TREE, GitRepository};
use tl_run::{Caller, CommitId, GitRevision, Preview};

use super::HostOperations;
use super::code::{self, Code, find};
use crate::source::{blocking, repository};

/// Files that one comparison lists. It says whether there are more.
const FILES: usize = 2000;
/// Lines of one page of a file.
const LINES: u64 = 2000;
/// The largest file whose whole text is sent.
const TEXT: u64 = 1 << 20;
/// Operations, results and measurements that one comparison lists of each.
const ENTRIES: usize = 2048;

struct Side {
    /// `None` before the first version.
    code: Option<Code>,
    commit: Option<CommitId>,
}

async fn side(host: &HostOperations, caller: &Caller, branch: &str, at: Revision) -> Result<Side> {
    if at == Revision::Empty {
        return Ok(Side { code: None, commit: None });
    }
    if matches!(at, Revision::Proposed(..) | Revision::Checkout) && host.fixed().await? {
        return Err(invalid("a hosted project has no checkout to compare"));
    }
    let (code, commit) = find(host, caller, branch, at).await?;
    Ok(Side { code: Some(code), commit })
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

/// Dependencies that other code replaces on one side only, or with something else. One more than `FILES` says that
/// there are too many.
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
    changed.take(FILES + 1).map(entry).collect()
}

/// What each file is for, on one side: the compiler says it, and never the extension of the file.
async fn roles(host: &HostOperations, code: Option<Code>) -> Result<Map<String, Value>> {
    let Some(code) = code else { return Ok(Map::new()) };
    let params = serde_json::from_value(json!({})).map_err(runtime)?;
    let ask = EditorRequest { path: String::new(), method: "tensorlane/fileRoles".into(), params };
    let answer = code::answer_from(host, code, vec![ask]).await?.pop();
    let mut answer = serde_json::to_value(answer).map_err(runtime)?;
    if let Some(error) = answer["error"].as_str() {
        return Err(invalid(error));
    }
    // Without a compilation only the names of the files are known, and those say nothing.
    if answer["result"]["compiled"] == false {
        return Err(invalid("this version does not compile"));
    }
    let Value::Array(files) = answer["result"]["files"].take() else { return Err(runtime("no roles")) };
    let named = |file: Value| Some((file["path"].as_str()?.to_owned(), file));
    Ok(files.into_iter().filter_map(named).collect())
}

/// Say of each changed file what it is for on either side, whether it can change results, and of which operations.
fn classify(answer: &mut Value, sides: [Result<Map<String, Value>>; 2]) {
    let errors = sides.each_ref().map(|side| side.as_ref().err().map(ToString::to_string));
    let known = errors.iter().all(Option::is_none);
    let [before, after] = sides.map(Result::unwrap_or_default);
    for file in answer["files"].as_array_mut().into_iter().flatten() {
        let path = file["path"].as_str().unwrap_or_default();
        let old = file["old_path"].as_str().unwrap_or(path);
        let found = [before.get(old), after.get(path)];
        let role = |side: Option<&Value>| side.map(|side| side["role"].clone());
        let counts = |side: &&Value| matches!(side["role"].as_str(), Some("source" | "lock" | "data"));
        let affects = file["dependency"] == true || found.iter().flatten().any(counts);
        let ops = found.iter().flatten().filter_map(|side| side["ops"].as_array()).flatten();
        let ops: Set<&str> = ops.filter_map(Value::as_str).collect();
        let (roles, ops) = (json!(found.map(role)), json!(ops));
        file["roles"] = roles;
        // A side that does not compile may still use a file that the other does not.
        file["affects"] = if affects || known { json!(affects) } else { Value::Null };
        file["ops"] = ops;
    }
    answer["roles_errors"] = json!(errors);
}

/// Entries of one list, up to `ENTRIES`.
#[derive(Default)]
struct Entries {
    kept: Vec<Value>,
    more: bool,
}

impl Entries {
    fn add(&mut self, entry: impl FnOnce() -> Value) {
        if self.kept.len() < ENTRIES { self.kept.push(entry()) } else { self.more = true }
    }
}

/// Operations, results and measurements that differ. Only recorded versions have results.
async fn data(host: &HostOperations, caller: &Caller, sides: [Option<&CommitId>; 2]) -> Result<Value> {
    let [Some(from), Some(to)] = sides else { return Ok(Value::Null) };
    let compared = host.project.engine.compare_commits(caller, from, to).await?;
    let [mut operations, mut outputs, mut metrics] = [(); 3].map(|()| Entries::default());
    for change in compared.changes {
        match change {
            Change::Operation { lineage, before, after } => {
                operations.add(|| json!({ "node": lineage, "before": before, "after": after }));
            }
            Change::Metrics { lineage, rows, bytes, worker_s, usd } => metrics.add(
                || json!({ "node": lineage, "rows": rows, "bytes": bytes, "worker_s": worker_s, "usd": usd }),
            ),
            // The files say the first, and `outputs` more about the second. The others are no part of a comparison.
            _ => {}
        }
    }
    for output in compared.outputs {
        // Without counts, new code, columns or stores made another table, so this counts all of both.
        let all = |size: Option<OutputSize>| size.map_or(0, |size| size.blocks);
        let blocks = json!({
            "added": output.added_blocks.unwrap_or_else(|| all(output.after)),
            "removed": output.removed_blocks.unwrap_or_else(|| all(output.before)),
            "changed": output.redrawn_blocks.unwrap_or(0),
        });
        outputs.add(|| json!({ "node": output.lineage, "port": output.port, "blocks": blocks }));
    }
    let truncated = [&operations, &outputs, &metrics].iter().any(|list| list.more);
    Ok(json!({ "operations": operations.kept, "outputs": outputs.kept, "metrics": metrics.kept,
        "truncated": truncated }))
}

pub(super) async fn between(host: &HostOperations, caller: &Caller, request: ChangesRequest) -> Result<Json> {
    let ChangesRequest { branch, from, to, file: one } = request;
    if matches!(from, Revision::Proposed(..)) || to == Revision::Empty {
        return Err(invalid("local changes can only be the new side, and the new side must exist"));
    }
    let listing = one.is_none();
    let (old, new) = (side(host, caller, &branch, from).await?, side(host, caller, &branch, to).await?);
    let (commits, root) = ([old.commit.clone(), new.commit.clone()], host.project.root.clone());
    let codes = [old.code.clone(), new.code.clone()];
    let files = blocking(move || {
        let repo = repository(&root)?;
        let ((before, pins), (after, now)) =
            (tree(&repo, old.code.as_ref())?, tree(&repo, new.code.as_ref())?);
        let trees = [before, after];
        if let Some(one) = &one {
            return file(&repo, trees, one);
        }
        let mut replaced = replaced([&pins, &now]);
        let many = replaced.len() > FILES;
        replaced.truncate(FILES);
        let (files, truncated) = repo.changed_files(trees, &repo, FILES - replaced.len())?;
        let files = files.into_iter().map(|file| {
            json!({ "path": file.path, "old_path": file.old_path, "status": file.status.to_string(),
                "added": file.added, "removed": file.removed })
        });
        let files: Vec<Value> = files.chain(replaced).collect();
        Ok(json!({ "from": old.commit, "to": new.commit, "files": files,
            "truncated": truncated || many }))
    });
    let mut answer = files.await?;
    if listing {
        let [before, after] = codes;
        let (before, after, data) = tokio::join!(
            roles(host, before),
            roles(host, after),
            data(host, caller, commits.each_ref().map(Option::as_ref))
        );
        classify(&mut answer, [before, after]);
        answer["data"] = data?;
    }
    serde_json::from_value(answer).map_err(runtime)
}
