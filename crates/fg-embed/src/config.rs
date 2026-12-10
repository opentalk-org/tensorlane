//! Configuration, local store opening, Python discovery, and SQL self-reference check for `fg-embed`.

use arrow_array::{ArrayRef, RecordBatch};
use fg_coordinator::Catalog;
use fg_model::config::Mode;
use fg_model::{Error, Result};
use fg_node::Launcher;
use fg_store::objstore::Store;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

pub(crate) const LEASE_TTL: Duration = Duration::from_secs(15);

#[derive(Clone)]
pub struct Config {
    pub store: Store,
    pub catalog: Catalog,
    pub launchers: Vec<Launcher>,
    pub commit_interval: Duration,
    pub nodes: usize,
    pub lease_ttl: Duration,
    pub hosting: Option<PathBuf>,
}

fn default_python() -> String {
    if let Ok(p) = std::env::var("FG_PYTHON")
        && !p.trim().is_empty()
    {
        return p;
    }
    if let Ok(v) = std::env::var("VIRTUAL_ENV") {
        let cand = PathBuf::from(v).join("bin/python3");
        if cand.is_file() {
            return cand.display().to_string();
        }
    }
    let seeds = [
        std::env::current_dir().ok(),
        std::env::current_exe().ok().and_then(|p| p.parent().map(PathBuf::from)),
    ];
    for start in seeds.into_iter().flatten() {
        let mut dir = Some(start.as_path());
        while let Some(d) = dir {
            for rel in [".venv/bin/python3", "python/.venv/bin/python3"] {
                let cand = d.join(rel);
                if cand.is_file() {
                    return cand.display().to_string();
                }
            }
            dir = d.parent();
        }
    }
    "python3".into()
}

impl Config {
    pub fn new(store: Store, catalog: Catalog) -> Config {
        let env = fg_model::Config::from_env(Mode::Normal, |k| std::env::var(k).ok());
        let commit_interval = env.map_or(Duration::from_secs(10), |c| c.commit_interval);
        let launchers = vec![Launcher::python(&default_python())];
        Config { store, catalog, launchers, commit_interval, nodes: 1, hosting: None, lease_ttl: LEASE_TTL }
    }

    pub async fn project(name: &str, store: Option<&str>) -> Result<Config> {
        let var = |k: &str| std::env::var(k).ok();
        let home = PathBuf::from(var("HOME").unwrap_or_default());
        let location =
            store.map_or_else(|| home.join(".fieldgraph").join(name).display().to_string(), str::to_owned);
        let cache = cache_root().join("fieldgraph").join(name);
        std::fs::create_dir_all(&cache).map_err(|e| Error::Failed(format!("{}: {e}", cache.display())))?;
        if var("FG_NO_REGISTRY").as_deref() != Some("1") {
            let (path, line) = (home.join(".fieldgraph/projects"), format!("{name}\t{location}"));
            let _ = std::fs::create_dir_all(home.join(".fieldgraph"));
            let lock = std::fs::File::create(home.join(".fieldgraph/projects.lock"));
            let _held = lock.as_ref().map(std::fs::File::lock);
            let known = std::fs::read_to_string(&path).unwrap_or_default();
            if !known.lines().any(|l| l == line) {
                let _ = std::fs::write(&path, format!("{known}{line}\n"));
            }
        }
        Config::at(&location).await
    }

    pub async fn at(location: &str) -> Result<Config> {
        let bad = |e: &dyn std::fmt::Display| Error::Invalid(format!("store {location}: {e}"));
        let (store, catalog): (Store, PathBuf) = match location.split_once("://") {
            Some(("s3", _)) => {
                let dir = s3_catalog_dir(location);
                let budget = fg_model::Config::from_env(Mode::Normal, |k| std::env::var(k).ok())?.disk_cache;
                let ranges = fg_store::objstore::DiskCache::open(&dir.join("ranges"), budget)?;
                (Store::connect(location, &[])?.with_disk_cache(ranges), dir)
            }
            Some(("file", path)) => local(Path::new(path)).map_err(|e| bad(&e))?,
            Some((scheme, _)) => return Err(bad(&format!("unknown scheme {scheme}"))),
            None => local(Path::new(location)).map_err(|e| bad(&e))?,
        };
        std::fs::create_dir_all(&catalog).map_err(|e| bad(&e))?;
        let hosting = catalog.join("host.lock");
        let db_path = catalog.join("catalog.sqlite").display().to_string();
        let catalog = Catalog::open_or_restore(&store, &db_path).await?;
        Ok(Config { hosting: Some(hosting), ..Config::new(store, catalog) })
    }
}

pub(crate) fn s3_catalog_dir(location: &str) -> PathBuf {
    let eps: std::collections::BTreeMap<_, _> =
        std::env::vars().filter(|(k, _)| k.contains("ENDPOINT")).collect();
    cache_root().join("fieldgraph").join(format!("{:016x}", hash(format!("{location} {eps:?}"))))
}

pub(crate) fn cache_root() -> PathBuf {
    let home = || PathBuf::from(std::env::var("HOME").unwrap_or_default()).join(".cache");
    std::env::var("XDG_CACHE_HOME").map_or_else(|_| home(), PathBuf::from)
}

pub(crate) fn hash(id: String) -> u64 {
    let key = fg_model::ids::Key::derive(fg_model::ids::Domain::Link, &[id.as_bytes()]);
    u64::from_le_bytes(key.0[..8].try_into().expect("8 bytes"))
}

fn local(dir: &Path) -> Result<(Store, PathBuf)> {
    let io = |e: std::io::Error| Error::Invalid(e.to_string());
    std::fs::create_dir_all(dir).map_err(io)?;
    let dir = dir.canonicalize().map_err(io)?;
    let fs = object_store::local::LocalFileSystem::new_with_prefix(&dir)
        .map_err(|e| Error::Invalid(e.to_string()))?;
    Ok((Store::new(Arc::new(fs), &format!("file://{}", dir.display()))?, dir.join("_catalog")))
}

pub fn secret(value: &str) -> RecordBatch {
    let value: ArrayRef = Arc::new(arrow_array::StringArray::from(vec![value]));
    RecordBatch::try_from_iter([("value", value)]).expect("one column")
}

/// Returns true if a SQL view named `name` references itself (including via `FOR VERSION AS OF`).
pub fn reads_itself(name: &str, sql: &str, params: &str) -> Result<bool> {
    let p = fg_store::sqltext::Params::from_json(params)?;
    let text = fg_store::sqltext::rewrite(sql, &p)?;
    let dialect = lance::deps::datafusion::sql::sqlparser::dialect::GenericDialect {};
    let stmts = lance::deps::datafusion::sql::sqlparser::parser::Parser::parse_sql(&dialect, &text)
        .map_err(|e| Error::Invalid(e.to_string()))?;
    let mut found = false;
    for stmt in &stmts {
        let _ = lance::deps::datafusion::sql::sqlparser::ast::visit_relations(stmt, |rel| {
            let tbl = rel
                .0
                .iter()
                .map(|i| i.to_string().trim_matches('"').to_owned())
                .collect::<Vec<_>>()
                .join(".");
            if tbl.split('@').next() == Some(name) {
                found = true;
            }
            std::ops::ControlFlow::<()>::Continue(())
        });
    }
    Ok(found)
}
