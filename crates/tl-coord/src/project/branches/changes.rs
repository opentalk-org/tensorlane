//! Workbench Changes: what differs between two revisions, through the same
//! engine paths as `tl diff`. Files come from Git's diff of the archived
//! sources (tl-repo `changes`); operations, outputs and metrics from the
//! store's manifest comparison. Either side may be a published commit; the
//! new side may also be the checkout a Workbench plan froze (Local changes).
use super::super::Project;
use serde_json::{Value, json};
use tl_api::{ChangedFile, ChangesRequest, EditorRequest, Revision};
use tl_core::{Error, Map, Result, invalid, runtime};
use tl_pack::ArtifactReader;
use tl_repo::{Content, EMPTY_TREE, GitRepository};
use tl_run::{Caller, GitRevision, Preview};
use tl_store::{References, Store};

/// Changed files listed per comparison; the rest are counted.
const FILES: usize = 2000;
/// Changed operations and outputs listed per comparison.
const ENTRIES: usize = 2048;
/// Patch body lines per file page ("load more" continues).
const LINES: u64 = 2000;
/// Largest side text sent for folding and highlighting.
const TEXT: u64 = 1 << 20;

/// A resolved side: where its objects live, its tree-ish and dependency pins.
struct Side {
    repo: Option<GitRepository>,
    tree: GitRevision,
    overrides: Map<String, Preview>,
    commit: Option<String>,
}

impl<S> Project<S>
where
    Store<S>: ArtifactReader + References + Clone + Send + 'static,
{
    pub async fn changes(&self, caller: &Caller, request: ChangesRequest) -> Result<Value> {
        self.authorize(caller)?;
        if matches!(request.from, Revision::Proposed(..)) || matches!(request.to, Revision::Empty) {
            return Err(invalid("Local changes can only be the new side, and the new side must exist"));
        }
        tl_core::repo_path(&request.branch)?;
        let sides = [request.from.clone(), request.to.clone()];
        let (branch, listing) = (request.branch.clone(), request.file.is_none());
        let (store, archives, active) = (self.store.clone(), self.archives(), self.reserve().await?);
        let mut answer = tokio::task::spawn_blocking(move || {
            let _active = active;
            let resolve = |revision: &Revision| -> Result<Side> {
                match revision {
                    Revision::Empty => Ok(Side {
                        repo: None,
                        tree: GitRevision::parse(EMPTY_TREE)?,
                        overrides: Map::new(),
                        commit: None,
                    }),
                    Revision::Commit(id) => {
                        let snapshot = store.history().read_version(id)?;
                        let manifest = &snapshot.base().manifest;
                        if snapshot.base().destination.as_deref() != Some(id.as_str()) {
                            return Err(invalid(format!("unknown commit {id}")));
                        }
                        // The same proof `tl diff` requires: archived sources and pins.
                        let git = &manifest.git;
                        if git.git_sha.is_empty() || git.deps_overridden == manifest.overrides.is_empty() {
                            return Err(Error::VersionGone(
                                "archived source or dependency pins unavailable".into(),
                            ));
                        }
                        Ok(Side {
                            repo: Some(archives.open(manifest)?),
                            tree: GitRevision::parse(&git.git_sha)?,
                            overrides: manifest.overrides.clone(),
                            commit: Some(id.clone()),
                        })
                    }
                    Revision::Proposed(preview, overrides) => {
                        let repo = GitRepository::open(&archives.local)?;
                        if repo.bare() {
                            return Err(invalid("a hosted project has no checkout to compare"));
                        }
                        let tree = repo.source_tree(preview)?;
                        Ok(Side { repo: Some(repo), tree, overrides: overrides.clone(), commit: None })
                    }
                    Revision::Head | Revision::Checkout => Err(invalid("expected a commit or frozen source")),
                }
            };
            let (a, b) = (resolve(&request.from)?, resolve(&request.to)?);
            let right = b.repo.as_ref().ok_or(Error::PlanStale)?;
            let left = a.repo.as_ref().unwrap_or(right);
            let trees = [a.tree.clone(), b.tree.clone()];
            if let Some(ChangedFile { path, old_path: old, from }) = request.file {
                tl_core::repo_path(&path)?;
                let mut paths = vec![path.as_str()];
                paths.extend(old.as_deref().map(tl_core::repo_path).transpose()?);
                let patch = left.file_patch(trees, right, &paths, from, LINES)?;
                let hunks: Vec<Value> = patch
                    .hunks
                    .iter()
                    .map(|h| json!({"old":h.old_start,"new":h.new_start,"lines":h.lines,"words":h.words}))
                    .collect();
                let mut answer = json!({"path":path,"binary":patch.binary,"hunks":hunks,"next":patch.next});
                // The texts are needed once, for folds and highlighting.
                if from == 0 {
                    let before = match &a.repo {
                        Some(repo) => {
                            content(repo.content(&a.tree, old.as_deref().unwrap_or(&path), TEXT)?)
                        }
                        None => Value::Null,
                    };
                    answer["before"] = before;
                    answer["after"] = content(right.content(&b.tree, &path, TEXT)?);
                }
                return Ok(answer);
            }
            let (listed, more) = left.changed_files(trees, right, FILES)?;
            let mut files: Vec<Value> = listed
                .into_iter()
                .map(|f| {
                    json!({"path":f.path,"old_path":f.old_path,"status":f.status.to_string(),
                        "added":f.added,"removed":f.removed})
                })
                .collect();
            // Dependency pins changed: `tl diff` lists each alias the same way.
            for alias in
                a.overrides.keys().chain(b.overrides.keys().filter(|k| !a.overrides.contains_key(*k)))
            {
                let pair = [a.overrides.get(alias), b.overrides.get(alias)];
                if pair[0] != pair[1] {
                    let status = match pair {
                        [None, _] => "A",
                        [_, None] => "D",
                        _ => "M",
                    };
                    files.push(json!({"path":format!("@{alias}/"),"status":status,"dependency":true}));
                }
            }
            let mut answer = json!({"from":a.commit,"to":b.commit,"files":files,"truncated":more});
            if let (Some(old), Some(new)) = (&a.commit, &b.commit) {
                answer["data"] = data(&store, [old, new])?;
            }
            Ok(answer)
        })
        .await
        .map_err(runtime)??;
        if listing {
            self.classify(caller, branch, sides, &mut answer).await?;
        }
        Ok(answer)
    }

    /// Mark each changed file with its role on either side and whether it
    /// can change results, from the compiler (`tensorlane/fileRoles`) at each
    /// revision, never from its extension. Source and lock files name the
    /// operations whose hash reaches them.
    async fn classify(
        &self,
        caller: &Caller,
        branch: String,
        sides: [Revision; 2],
        answer: &mut Value,
    ) -> Result<()> {
        let mut roles = [Value::Null, Value::Null];
        for (side, revision) in roles.iter_mut().zip(sides) {
            if revision == Revision::Empty {
                continue;
            }
            let request = EditorRequest {
                path: String::new(),
                method: "tensorlane/fileRoles".into(),
                params: tl_api::Json::Object(Default::default()),
            };
            *side = match self.editor(caller, branch.clone(), revision, vec![request]).await {
                Ok(mut reply) => reply.pop().unwrap_or_default(),
                Err(error) => json!({"error":error.to_string()}),
            };
            // Without a compilation only extensions are known: that is no answer.
            if side["result"]["compiled"] == false {
                *side = json!({"error":"this revision does not compile"});
            }
        }
        // A side whose compilation failed names why; its roles are unknown.
        let errors: Vec<Value> = roles.iter().map(|r| r["error"].clone()).collect();
        let index = |side: &Value| -> Map<String, Value> {
            let files = side["result"]["files"].as_array().into_iter().flatten();
            files.filter_map(|f| Some((f["path"].as_str()?.to_owned(), f.clone()))).collect()
        };
        let [before, after] = roles.each_ref().map(index);
        let known = errors.iter().all(Value::is_null);
        for file in answer["files"].as_array_mut().into_iter().flatten() {
            let path = file["path"].as_str().unwrap_or_default().to_owned();
            let old = file["old_path"].as_str().unwrap_or(&path).to_owned();
            let pair = [before.get(&old), after.get(&path)];
            let role = |f: Option<&Value>| f.map(|f| f["role"].clone()).unwrap_or(Value::Null);
            let affects = file["dependency"] == true
                || pair
                    .iter()
                    .flatten()
                    .any(|f| matches!(f["role"].as_str(), Some("source" | "lock" | "data")));
            let mut ops: Vec<Value> = pair
                .iter()
                .flatten()
                .flat_map(|f| f["ops"].as_array().cloned().unwrap_or_default())
                .collect();
            ops.sort_by(|a, b| a.as_str().cmp(&b.as_str()));
            ops.dedup();
            file["roles"] = json!([role(pair[0]), role(pair[1])]);
            // Unknown when a side did not compile and the other did not say.
            file["affects"] = if affects || known { json!(affects) } else { Value::Null };
            file["ops"] = json!(ops);
        }
        answer["roles_errors"] = json!(errors);
        Ok(())
    }
}

fn content(side: Content) -> Value {
    match side {
        Content::Absent => Value::Null,
        Content::Text(text) => json!({"text":text}),
        Content::Opaque { bytes } => json!({"bytes":bytes}),
    }
}

/// `tl diff`'s data sections, summarized: changed operations (op_hash),
/// changed outputs with changed block counts, and metrics per operation.
/// Bounded by the changed manifest entries, never by rows.
fn data<S>(store: &Store<S>, names: [&String; 2]) -> Result<Value>
where
    Store<S>: ArtifactReader,
{
    let mut metrics = Vec::new();
    let mut operations = Vec::new();
    // (node, port) → blocks [added, removed, changed].
    let mut outputs = Map::<(String, String), [u64; 3]>::new();
    // Both closures below note a cap; neither outlives the comparison.
    let truncated = std::cell::Cell::new(false);
    store.compare(
        names.map(String::as_str),
        |headers| {
            let [old, new] = headers.each_ref().map(|h| &h.metrics);
            for key in old.keys().chain(new.keys().filter(|k| !old.contains_key(*k))) {
                let pair = [old.get(key), new.get(key)];
                let pick = |f: fn(&tl_work::TelemetrySnapshot) -> Value| pair.map(|m| m.map(f));
                if metrics.len() < ENTRIES {
                    metrics.push(json!({"node":key.0,"rows":pick(|s| json!(s.rows)),
                        "bytes":pick(|s| json!(s.bytes)),"worker_s":pick(|s| json!(s.worker_s))}));
                } else {
                    truncated.set(true);
                }
            }
            Ok(())
        },
        |node, port, block, [before, after]| {
            let Some(port) = port else {
                if operations.len() < ENTRIES {
                    operations.push(json!({"node":node,"before":before,"after":after}));
                } else {
                    truncated.set(true);
                }
                return Ok(());
            };
            let key = (node.to_owned(), port.to_owned());
            if !outputs.contains_key(&key) && outputs.len() >= ENTRIES {
                truncated.set(true);
                return Ok(());
            }
            let counts = outputs.entry(key).or_default();
            if block.is_some() {
                counts[match (before, after) {
                    (None, _) => 0,
                    (_, None) => 1,
                    _ => 2,
                }] += 1;
            }
            Ok(())
        },
    )?;
    let outputs: Vec<Value> = outputs
        .into_iter()
        .map(|((node, port), [added, removed, changed])| {
            json!({"node":node,"port":port,"blocks":{"added":added,"removed":removed,"changed":changed}})
        })
        .collect();
    Ok(json!({"operations":operations,"outputs":outputs,"metrics":metrics,"truncated":truncated.get()}))
}
