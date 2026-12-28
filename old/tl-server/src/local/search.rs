//! Search tables, columns and operations across the scanned projects.
//!
//! Each project's index holds the names its head commit declares, compiled
//! once per head by `tl_coord::archived_declarations` (the Workbench editor's
//! compile path). Indexes are built lazily by searches, one compile at a
//! time and within a time budget per request, so a listing never compiles.
//! Entries are capped per project and in total; the oldest index is evicted.
use serde_json::{Value, json};
use std::{
    path::PathBuf,
    sync::{
        Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};
use tl_coord::{Declaration, DeclarationKind};
use tl_core::Map;
use tl_run::CommitId;

const PROJECT_ENTRIES: usize = 20_000;
const TOTAL_ENTRIES: usize = 200_000;
const RESULTS: usize = 50;
/// Compile time one search request may spend on missing indexes.
const BUILD_BUDGET: Duration = Duration::from_millis(1500);

/// A project the search may cover: its name, Git root, head and revision.
pub(crate) struct Source {
    pub name: String,
    pub root: PathBuf,
    pub head: CommitId,
    pub git_sha: String,
}

struct Entry {
    kind: &'static str,
    /// Lowercase text matched against the query.
    key: String,
    name: String,
    table: Option<String>,
    path: String,
    line: Option<usize>,
}

struct Indexed {
    head: CommitId,
    built: u64,
    entries: Result<Vec<Entry>, String>,
}

#[derive(Default)]
pub(crate) struct Search {
    indexes: Mutex<Map<String, Indexed>>,
    /// Serializes compiles: a second request waits instead of compiling twice.
    building: Mutex<()>,
    /// Indexes compiled, for tests and measurements.
    pub(crate) builds: AtomicU64,
}

fn entries(declared: Vec<Declaration>) -> Vec<Entry> {
    // A table imported by another file is declared again under that file's
    // name (`pipeline.tlane:data.clips`): keep the defining file's
    // own name of each definition, told apart by its last segment (one line may bind several).
    let leaf = |name: &str| name.rsplit(['.', ':']).next().unwrap_or(name).to_owned();
    let mut shortest = Map::<(String, usize, String), String>::new();
    let table = |d: &Declaration| {
        let line = d.line.filter(|_| matches!(d.kind, DeclarationKind::Table))?;
        Some((d.path.clone(), line, leaf(&d.name)))
    };
    for d in &declared {
        let Some(key) = table(d) else { continue };
        let kept = shortest.entry(key).or_insert_with(|| d.name.clone());
        let rank = |name: &str| (!name.starts_with(&format!("{}:", d.path)), name.len(), name.to_owned());
        if rank(&d.name) < rank(kept) {
            *kept = d.name.clone();
        }
    }
    let mut out = Vec::new();
    for d in declared {
        if table(&d).is_some_and(|key| shortest[&key] != d.name) {
            continue;
        }
        let short = d.name.split_once(':').map_or(d.name.as_str(), |(_, n)| n).to_lowercase();
        let kind = match d.kind {
            DeclarationKind::Table => "table",
            DeclarationKind::Op => "op",
        };
        for column in &d.columns {
            out.push(Entry {
                kind: "column",
                key: format!("{short}.{}", column.to_lowercase()),
                name: column.clone(),
                table: Some(d.name.clone()),
                path: d.path.clone(),
                line: d.line,
            });
        }
        out.push(Entry { kind, key: short, name: d.name, table: None, path: d.path, line: d.line });
    }
    out.truncate(PROJECT_ENTRIES);
    out
}

/// Higher is better; None when `query` (lowercase, trimmed) does not match.
fn score(entry: &Entry, query: &str) -> Option<u32> {
    let leaf = entry.key.rsplit('.').next().unwrap_or(&entry.key);
    let base = match () {
        _ if leaf == query || entry.key == query => 400,
        _ if leaf.starts_with(query) => 300,
        _ if entry.key.contains(query) => 200,
        _ if entry.path.to_lowercase().contains(query) => 50,
        _ => return None,
    };
    let kind = match entry.kind {
        "table" => 30,
        "op" => 20,
        _ => 0,
    };
    Some(base + kind)
}

impl Search {
    fn current(&self, source: &Source) -> bool {
        let indexes = self.indexes.lock().unwrap_or_else(|e| e.into_inner());
        indexes.get(&source.name).is_some_and(|i| i.head == source.head)
    }

    fn build(&self, source: &Source) {
        let _one = self.building.lock().unwrap_or_else(|e| e.into_inner());
        if self.current(source) {
            return;
        }
        let built = self.builds.fetch_add(1, Ordering::Relaxed);
        let entries = tl_coord::archived_declarations(&source.root, &source.git_sha)
            .map(entries)
            .map_err(|e| e.to_string());
        self.admit(&source.name, Indexed { head: source.head.clone(), built, entries });
    }

    /// Record an index, then evict the oldest others while over the total cap.
    fn admit(&self, name: &str, index: Indexed) {
        let mut indexes = self.indexes.lock().unwrap_or_else(|e| e.into_inner());
        indexes.insert(name.to_owned(), index);
        let size = |i: &Indexed| i.entries.as_ref().map_or(0, Vec::len);
        while indexes.values().map(size).sum::<usize>() > TOTAL_ENTRIES {
            let oldest = indexes.iter().filter(|(n, _)| *n != name).min_by_key(|(_, i)| i.built);
            let Some(oldest) = oldest.map(|(n, _)| n.clone()) else { break };
            indexes.remove(&oldest);
        }
    }

    /// Build missing indexes within the budget, then match. Blocking: call
    /// from a blocking task. `pending` counts projects left unindexed.
    pub(crate) fn query(&self, sources: &[Source], query: &str) -> Value {
        let started = Instant::now();
        for source in sources {
            if started.elapsed() >= BUILD_BUDGET {
                break;
            }
            if !self.current(source) {
                self.build(source);
            }
        }
        let query = query.trim().to_lowercase();
        let indexes = self.indexes.lock().unwrap_or_else(|e| e.into_inner());
        let (mut hits, mut failed, mut pending) = (Vec::new(), Vec::new(), 0);
        for source in sources {
            let Some(index) = indexes.get(&source.name).filter(|i| i.head == source.head) else {
                pending += 1;
                continue;
            };
            match &index.entries {
                Ok(entries) if !query.is_empty() => {
                    hits.extend(entries.iter().filter_map(|e| Some((score(e, &query)?, &source.name, e))))
                }
                Ok(_) => {}
                Err(error) => failed.push(json!({"project": source.name, "error": error})),
            }
        }
        hits.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| a.2.key.len().cmp(&b.2.key.len())));
        let results: Vec<Value> = hits
            .iter()
            .take(RESULTS)
            .map(|(_, project, e)| {
                json!({"project": project, "kind": e.kind, "name": e.name, "table": e.table,
                    "path": e.path, "line": e.line})
            })
            .collect();
        json!({"results": results, "matches": hits.len(), "pending": pending, "failed": failed,
            "projects": sources.len()})
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn declared(n: usize) -> Vec<Declaration> {
        (0..n)
            .map(|i| Declaration {
                kind: if i % 2 == 0 { DeclarationKind::Table } else { DeclarationKind::Op },
                name: format!("flow.tlane:name_{i}"),
                columns: if i == 0 { vec!["Label".into()] } else { Vec::new() },
                path: "flow.tlane".into(),
                line: Some(i),
            })
            .collect()
    }

    #[test]
    fn an_imported_table_is_listed_once_under_its_defining_file() {
        let table = |name: &str, path: &str, line| Declaration {
            kind: DeclarationKind::Table,
            name: name.into(),
            columns: vec!["audio".into()],
            path: path.into(),
            line: Some(line),
        };
        let listed = entries(vec![
            table("a.tlane:data.clips", "data.tlane", 4),
            table("data.tlane:clips", "data.tlane", 4),
            table("data.tlane:other", "data.tlane", 4),
            table("a.tlane:clips", "a.tlane", 4),
        ]);
        let tables: Vec<_> = listed.iter().filter(|e| e.kind == "table").map(|e| e.name.as_str()).collect();
        assert_eq!(tables, ["data.tlane:clips", "data.tlane:other", "a.tlane:clips"]);
        assert_eq!(listed.iter().filter(|e| e.kind == "column").count(), 3);
    }

    fn insert(search: &Search, name: &str, built: u64, entries: Vec<Entry>) {
        let head = format!("{name}-head");
        search.indexes.lock().unwrap().insert(name.into(), Indexed { head, built, entries: Ok(entries) });
    }

    fn source(name: &str) -> Source {
        Source {
            name: name.into(),
            root: "/nonexistent".into(),
            head: format!("{name}-head"),
            git_sha: String::new(),
        }
    }

    #[test]
    fn matches_rank_exact_names_first_and_columns_name_their_table() {
        let search = Search::default();
        insert(&search, "a", 0, entries(declared(12)));
        let answer = search.query(&[source("a")], "  NAME_1 ");
        let names: Vec<&str> =
            answer["results"].as_array().unwrap().iter().map(|r| r["name"].as_str().unwrap()).collect();
        assert_eq!(names[0], "flow.tlane:name_1", "an exact leaf beats the prefix matches name_10, name_11");
        assert_eq!(answer["matches"], 3);
        assert_eq!(answer["pending"], 0);
        let column = &search.query(&[source("a")], "label")["results"][0];
        assert_eq!(
            (column["kind"].as_str(), column["table"].as_str()),
            (Some("column"), Some("flow.tlane:name_0"))
        );
        assert_eq!(search.builds.load(Ordering::Relaxed), 0, "a current index is never rebuilt");
    }

    #[test]
    fn indexes_are_capped_per_project_and_evicted_oldest_first() {
        assert_eq!(entries(declared(PROJECT_ENTRIES + 5)).len(), PROJECT_ENTRIES);
        let search = Search::default();
        let index = |name: &str, built, n| Indexed {
            head: format!("{name}-head"),
            built,
            entries: Ok(entries(declared(n))),
        };
        // Full indexes up to the total cap, then one more.
        let full = TOTAL_ENTRIES / PROJECT_ENTRIES;
        for i in 0..full {
            search.admit(&format!("p{i:02}"), index(&format!("p{i:02}"), i as u64, PROJECT_ENTRIES));
        }
        assert_eq!(search.indexes.lock().unwrap().len(), full);
        search.admit("mid", index("mid", full as u64, 10));
        let indexes = search.indexes.lock().unwrap();
        assert!(!indexes.contains_key("p00") && indexes.contains_key("p01"), "the oldest index makes room");
        assert!(indexes.contains_key("mid"));
        drop(indexes);

        // A failed compile records the head too, so the same head is not retried.
        search.build(&Source { git_sha: "not-a-sha".into(), ..source("broken") });
        search.build(&Source { git_sha: "not-a-sha".into(), ..source("broken") });
        assert_eq!(search.builds.load(Ordering::Relaxed), 1);
        let answer = search.query(&[source("mid"), source("broken")], "name_1");
        assert_eq!(
            (answer["pending"].as_i64(), answer["failed"].as_array().map(Vec::len)),
            (Some(0), Some(1))
        );
    }
}
