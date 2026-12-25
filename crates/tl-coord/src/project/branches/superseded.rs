//! Results that `main` still holds but its code no longer has.
//!
//! A run adds its results to those of the commit before it, so that tables
//! it did not target stay available. After a code edit the result of the old
//! code therefore stays in the tip too, and the rule that keeps `main` would
//! keep it for good. A result counts as superseded only on proof: a former
//! commit of `main` had code that names it and the tip's code compiles and
//! does not. Anything unproven stays, such as an iteration of a loop, whose
//! node no code names.
use crate::project::inputs::{Archives, authorize, resolved};
use std::sync::{Arc, Mutex};
use tl_core::{Hash, Map, Result, Set, digest, runtime};
use tl_pack::ArtifactReader;
use tl_run::GcPolicy;
use tl_store::{CommitManifest, Store, Superseded};

/// Distinct versions of the code one walk compiles, and commits it reads.
const COMPILES: usize = 256;
const COMMITS: usize = 1 << 16;
const CACHED: usize = 512;

pub(in crate::project) type Output = (String, String);

/// What one commit's code computes.
#[derive(Default)]
pub(in crate::project) struct Code {
    pub nodes: Set<Hash>,
    /// The table each output belongs to.
    pub names: Map<Output, String>,
    /// Every reference to an older version was resolved. A run resolves only
    /// those it selects, and the others can have another identity here.
    whole: bool,
}

/// Compiled code by its content. A new entry costs one compilation.
#[derive(Clone, Default)]
pub(in crate::project) struct Codes(Arc<Mutex<Compiled>>);

#[derive(Default)]
struct Compiled {
    codes: Map<Hash, Option<Arc<Code>>>,
    /// The key of each commit, which costs a Git read.
    keys: Map<tl_run::CommitId, Hash>,
}

impl Codes {
    /// Commits with an equal key have equal code and equal node identities.
    fn key(repository: &Archives, header: &CommitManifest) -> Result<Hash> {
        let revision = tl_run::GitRevision::parse(&header.git.git_sha)?;
        let tree = repository.open(header)?.source_tree(&tl_run::Preview::Commit(revision))?;
        let bound = (&header.overrides, &header.versions, &header.version_limits, &header.keep_map);
        let bound = serde_json::to_string(&(bound, &header.offline)).map_err(runtime)?;
        Ok(digest("commit-code", [tree.as_str(), &bound]))
    }

    /// `None` when the archived code cannot be compiled here any more, or is
    /// new and `budget` is spent.
    pub fn of<S>(
        &self,
        store: &Store<S>,
        repository: &Archives,
        commit: &str,
        budget: &mut usize,
    ) -> Result<Option<Arc<Code>>>
    where
        Store<S>: ArtifactReader,
    {
        let known = self.0.lock().map_err(runtime)?.keys.get(commit).cloned();
        let key = match known {
            Some(key) => key,
            None => {
                let Ok(key) = Self::key(repository, &store.history().header(commit)?) else {
                    return Ok(None);
                };
                let mut compiled = self.0.lock().map_err(runtime)?;
                if compiled.keys.len() >= COMMITS {
                    compiled.keys.clear();
                }
                compiled.keys.insert(commit.into(), key.clone());
                key
            }
        };
        if let Some(found) = self.0.lock().map_err(runtime)?.codes.get(&key) {
            return Ok(found.clone());
        }
        if *budget == 0 {
            return Ok(None);
        }
        *budget -= 1;
        let snapshot = store.history().read_version(commit)?;
        let compiled = authorize(snapshot.base()).and_then(|header| resolved(repository, header));
        let code = compiled.ok().map(|compiled| Arc::new(Code::new(&compiled)));
        let codes = &mut self.0.lock().map_err(runtime)?.codes;
        if codes.len() >= CACHED {
            codes.clear();
        }
        codes.insert(key, code.clone());
        Ok(code)
    }
}

impl Code {
    fn new(compiled: &tl_graph::Compilation) -> Self {
        // Several tables can expose one output: a table extended by another
        // keeps its rows. It belongs to the one that adds the least to it.
        let mut best = Map::<Output, (usize, &String)>::new();
        let names = &compiled.names;
        for (name, table) in &names.tables {
            if table.ephemeral || names.unresolved.contains(name) {
                continue;
            }
            let fields = std::iter::once(&table.row).chain(table.columns.values());
            let outputs: Vec<Output> =
                fields.map(|f| (f.node.0.clone(), f.port.clone().unwrap_or_default())).collect();
            for output in &outputs {
                let candidate = (outputs.iter().filter(|other| *other != output).count(), name);
                let entry = best.entry(output.clone()).or_insert(candidate);
                *entry = candidate.min(*entry);
            }
        }
        // Tables name nodes that the graph may leave out, such as sources.
        let named = best.keys().map(|(node, _)| node.clone());
        Self {
            nodes: compiled.graph.nodes.keys().map(|id| id.0.clone()).chain(named).collect(),
            whole: names.unresolved.is_empty(),
            names: best.into_iter().map(|(output, (_, name))| (output, name.clone())).collect(),
        }
    }
}

/// Every superseded result of `main`, with the time of the last commit whose
/// code still had it.
pub(in crate::project) fn superseded<S>(
    store: &Store<S>,
    repository: &Archives,
    codes: &Codes,
    policy: &GcPolicy,
    now: u64,
) -> Result<Superseded>
where
    Store<S>: ArtifactReader,
{
    let mut budget = COMPILES;
    let mut found = Superseded { tip: store.head("main")?.expected, seen: Map::new() };
    let Some(tip) = &found.tip else { return Ok(found) };
    let Some(code) = codes.of(store, repository, tip, &mut budget)?.filter(|code| code.whole) else {
        return Ok(found);
    };
    let mut unproven = Set::new();
    store.history().each_node(
        tip,
        &mut Default::default(),
        |_| Ok(()),
        |_, entry| {
            let node = &entry.node;
            let own = !entry.source && node.origin.is_none() && node.version.is_none();
            if own && node.execution.is_some() && !code.nodes.contains(&node.lineage_hash) {
                unproven.insert(node.lineage_hash.clone());
            }
            Ok(())
        },
    )?;
    let tip = store.history().header(tip)?;
    // `keep_branch_tips` keeps a recent tip whole.
    if policy.keep_branch_tips.is_some_and(|recent| tip.created_at > now.saturating_sub(recent)) {
        return Ok(found);
    }
    let mut next = tip.parent;
    for _ in 0..COMMITS {
        let Some(commit) = next.filter(|_| !unproven.is_empty() && budget != 0) else { break };
        let header = store.history().header(&commit)?;
        if let Some(code) = codes.of(store, repository, &commit, &mut budget)? {
            unproven.retain(|lineage| {
                let named = code.nodes.contains(lineage);
                if named {
                    found.seen.insert(lineage.clone(), header.created_at);
                }
                !named
            });
        }
        next = header.parent;
    }
    Ok(found)
}
