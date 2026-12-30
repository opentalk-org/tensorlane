//! A search for names in the code that the versions of projects recorded.
use std::cmp::Reverse;
use std::collections::VecDeque;
use std::sync::{Arc, Mutex, PoisonError};

use futures::{FutureExt, StreamExt, stream};
use serde_json::{Value, json};
use tl_api::Source;
use tl_core::{Error, Map, Result, runtime};
use tl_run::{CommitId, StoreId};

use super::{PARALLEL, branch, told};
use crate::neighbours::{Presence, Seen, Slot};
use crate::server::Server;
use crate::source::Frozen;

const RESULTS: usize = 50;
/// Versions whose code stays in memory between two searches.
const CODES: usize = 64;
/// Versions that are looked at for the latest one with code of its own: first a few, and then all that count.
const VERSIONS: [usize; 2] = [16, 1000];

/// The code of one version.
struct Version {
    frozen: Frozen,
    /// Where each name is defined: its file and the line in it, from zero.
    places: Map<String, (String, u64)>,
}

impl Version {
    fn of(frozen: Frozen) -> Result<Self> {
        let mut files: Map<&str, Vec<(usize, &str)>> = Map::new();
        for (name, (path, at)) in &frozen.compilation.names.definitions {
            files.entry(path).or_default().push((*at, name));
        }
        let mut places = Map::new();
        for (path, mut names) in files {
            let text = (frozen.file)(path)?;
            names.sort_unstable();
            let (mut line, mut from) = (0, 0);
            for (at, name) in names {
                let at = at.min(text.len());
                line += text.as_bytes()[from..at].iter().filter(|byte| **byte == b'\n').count() as u64;
                from = at;
                places.insert(name.to_owned(), (path.to_owned(), line));
            }
        }
        Ok(Self { frozen, places })
    }
}

type Code = ((StoreId, CommitId), Arc<Version>);

/// The code of a version never changes, so it is compiled once for all the letters of a search.
#[derive(Default)]
pub(crate) struct Codes(Mutex<VecDeque<Code>>);

impl Codes {
    fn get(&self, key: &(StoreId, CommitId)) -> Option<Arc<Version>> {
        let mut codes = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        let at = codes.iter().position(|(known, _)| known == key)?;
        let found = codes.remove(at)?;
        let code = found.1.clone();
        codes.push_back(found);
        Some(code)
    }

    fn put(&self, key: (StoreId, CommitId), code: Arc<Version>) {
        let mut codes = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        codes.retain(|(known, _)| *known != key);
        codes.push_back((key, code));
        if codes.len() > CODES {
            codes.pop_front();
        }
    }
}

/// The code of the latest version of a project, or nothing before the first one.
async fn code(server: &Server, seen: &Seen) -> Result<Option<Arc<Version>>> {
    // Without data here there is no version either.
    if let Slot::Listed(listed) = &seen.slot
        && !matches!(listed.host.store()?, Presence::Here(_))
    {
        return Ok(None);
    }
    let entry = server.look(seen).await?;
    let (project, caller) = (&entry.project, entry.caller(entry.access.scope()));
    let Some(branch) = branch(&entry).await? else { return Ok(None) };
    let mut made = None;
    for limit in VERSIONS {
        let log = match project.engine.log(&caller, &branch, limit).await {
            Err(Error::NotFound(_)) => return Ok(None),
            log => log?,
        };
        let whole = log.len() < limit;
        // A change of data alone has no code.
        made = log.into_iter().find(|made| !made.git_sha.is_empty());
        if made.is_some() || whole {
            break;
        }
    }
    let Some(made) = made else { return Ok(None) };
    let key = (project.store.clone(), made.commit);
    if let Some(known) = server.codes.get(&key) {
        return Ok(Some(known));
    }
    let source = Source::Recorded(key.1.clone());
    let frozen = project.sources.freeze(&branch, &source, &Map::new()).await?;
    let version = tokio::task::spawn_blocking(|| Version::of(frozen).map(Arc::new)).await;
    let version = version.map_err(runtime)??;
    server.codes.put(key, version.clone());
    Ok(Some(version))
}

/// How well a name fits, or `None`. `key` and `query` are lowercase.
fn score(key: &str, path: &str, query: &str, kind: &str) -> Option<u32> {
    let last = key.rsplit('.').next().unwrap_or(key);
    let fit = match () {
        () if last == query || key == query => 400,
        () if last.starts_with(query) => 300,
        () if key.contains(query) => 200,
        () if path.to_lowercase().contains(query) => 50,
        () => return None,
    };
    let kind = match kind {
        "table" => 30,
        "op" => 20,
        _ => 0,
    };
    Some(fit + kind)
}

/// The best hits so far, and how many there were.
#[derive(Default)]
struct Best {
    /// By how well they fit, and then in the order in which they came. At most twice as many as are shown.
    kept: Vec<((Reverse<u32>, usize), Value)>,
    matches: usize,
}

impl Best {
    fn note(&mut self, score: u32, length: usize, hit: Value) {
        self.matches += 1;
        self.kept.push(((Reverse(score), length), hit));
        if self.kept.len() == 2 * RESULTS {
            self.cut();
        }
    }

    fn cut(&mut self) {
        self.kept.sort_by_key(|(rank, _)| *rank);
        self.kept.truncate(RESULTS);
    }
}

/// Look for `query` in the code of one project.
fn look(seen: &Seen, version: &Version, query: &str, best: &mut Best) {
    let (names, scope) = (&version.frozen.compilation.names, seen.access.scope());
    let mut note = |kind: &str, key: String, name: &str, table: Option<&str>, of: &str| {
        let (path, line) = match version.places.get(of) {
            Some((path, line)) => (path.as_str(), Some(*line)),
            None => (of.split(':').next().unwrap_or_default(), None),
        };
        if let Some(score) = score(&key, path, query, kind) {
            let hit = json!({"project": seen.slot.name(), "kind": kind, "name": name, "table": table,
                "path": path, "line": line});
            best.note(score, key.len(), hit);
        }
    };
    let short = |name: &str| name.split_once(':').map_or(name, |(_, name)| name).to_lowercase();
    for (name, table) in names.tables.iter().filter(|(name, _)| scope.sees(name)) {
        // Every file that imports a table has a name for it. Only the first one counts.
        let imported =
            names.definitions.get(name).is_some_and(|(file, _)| !name.starts_with(&format!("{file}:")));
        if imported || names.unresolved.contains(name) {
            continue;
        }
        note("table", short(name), name, None, name);
        // Nothing is kept of a temporary column.
        for field in table.schema.iter().filter(|field| !table.temp.contains(&field.name)) {
            note(
                "column",
                format!("{}.{}", short(name), field.name.to_lowercase()),
                &field.name,
                Some(name),
                name,
            );
        }
    }
    // The code of functions names tables that a limited token may not know.
    if scope.reads_all() {
        for name in names.ops.keys() {
            note("op", short(name), name, None, name);
        }
    }
}

pub(super) async fn search(server: &Server, entries: &[Seen], query: &str) -> Value {
    let query = query.trim().to_lowercase();
    let (mut best, mut failed) = (Best::default(), Vec::new());
    if !query.is_empty() {
        let read = |seen| async move { (seen, code(server, seen).await) };
        // Only a few versions are in memory at once. The compiler cannot tell that a closure is `Send` otherwise.
        let mut versions = stream::iter(entries.iter().map(read)).buffered(PARALLEL).boxed();
        while let Some((seen, version)) = versions.next().boxed().await {
            match version {
                Ok(Some(version)) => look(seen, &version, &query, &mut best),
                Ok(None) => {}
                Err(error) => {
                    failed.push(json!({"project": seen.slot.name(), "error": told(server, &error)}));
                }
            }
        }
    }
    best.cut();
    let results: Vec<_> = best.kept.into_iter().map(|(_, hit)| hit).collect();
    json!({"results": results, "matches": best.matches, "pending": 0, "failed": failed,
        "projects": entries.len()})
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exact_names_come_first() {
        let of = |key, kind| score(key, "flow.tlane", "clips", kind);
        assert_eq!(of("clips", "table"), Some(430));
        assert_eq!(of("data.clips", "column"), Some(400));
        assert_eq!(of("clips_old", "op"), Some(320));
        assert_eq!(of("my_clips", "column"), Some(200));
        assert_eq!(of("other", "table"), None);
        assert_eq!(score("other", "clips.tlane", "clips", "table"), Some(80));
    }

    #[test]
    fn only_the_best_hits_stay_and_equal_ones_keep_their_order() {
        let mut best = Best::default();
        for at in 0..10 * RESULTS {
            best.note(u32::from(at % 100 == 99), 1, json!(at));
            assert!(best.kept.len() < 2 * RESULTS);
        }
        best.cut();
        let shown: Vec<_> = best.kept.iter().map(|(_, hit)| hit.as_u64().unwrap()).collect();
        assert_eq!(
            (best.matches, shown.len(), &shown[..7]),
            (500, RESULTS, &[99, 199, 299, 399, 499, 0, 1][..])
        );
    }
}
