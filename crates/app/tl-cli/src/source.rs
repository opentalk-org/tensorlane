//! Freeze the checkout and compile it. The engine takes a compiled graph, so this is where files, dependencies
//! and names of the command line become one.
use std::path::{Path, PathBuf};

use tl_api::Target;
use tl_columns::decode_literal;
use tl_core::{Error, Map, Result, Set, invalid, repo_path, runtime};
use tl_engine::{EditOp, EditSource};
use tl_graph::{Compilation, Schema};
use tl_lang::{Frontend, Manifest};
use tl_repo::{Capture, Dependency, GitRepository, GitVfs, Repository, RunHistory};
use tl_run::{GitRevision, GitRun, Preview, RunId};
use tl_source::Vfs;
use tl_types::TargetKey;

/// Pinned dependencies of one project as Git has to mount them.
pub(crate) fn pins(view: &dyn Vfs, locked: bool) -> Result<Map<String, Dependency>> {
    let (_, pins) = tl_lang::project_pins(view, locked)?;
    let pin = |(alias, pin): (String, tl_lang::Pin)| {
        let revision = GitRevision::parse(&pin.sha)?;
        Ok((alias, Dependency { git: pin.git, revision, path: pin.path }))
    };
    pins.deps.into_iter().map(pin).collect()
}

/// What a command line names: a preset, a file or tables of one file, relative to `cwd`.
pub(crate) fn target(root: &Path, cwd: &Path, raw: &str, names: &[String]) -> Result<Target> {
    let mut names = names.to_vec();
    let path = match raw.split_once(':') {
        // Every qualified target must name the same file, as in `tl run flow.tlane:a flow.tlane:b`. Mixing
        // forms stays ambiguous.
        Some((path, name)) if !name.is_empty() => {
            let mut qualified = vec![name.to_owned()];
            for other in names {
                match other.split_once(':') {
                    Some((file, name)) if file == path && !name.is_empty() => qualified.push(name.into()),
                    _ => return Err(invalid("qualify every target with the same file.tlane:name")),
                }
            }
            names = qualified;
            path
        }
        Some(_) => return Err(invalid("use file.tlane:name or file.tlane followed by names")),
        None if raw.ends_with(".tlane") => raw,
        None if names.is_empty() && !raw.contains(['/', '\\']) => return Ok(Target::Preset(raw.into())),
        None => return Err(invalid("expected a .tlane file or a preset")),
    };
    let path = repo_path(path.trim_start_matches("./"))?;
    let relative = cwd.strip_prefix(root).unwrap_or(Path::new("")).join(path);
    let path = relative.to_str().ok_or_else(|| invalid("expected a UTF-8 target"))?;
    Ok(Target::File { path: path.into(), names })
}

/// One version of the source, compiled.
pub(crate) struct Frozen {
    repo: GitRepository,
    pub view: GitVfs,
    overridden: bool,
    pub manifest: Manifest,
    pub compilation: Compilation,
}

/// Tables that a command selects, and what a preset adds to them.
pub(crate) struct Selection {
    pub targets: Vec<TargetKey>,
    pub branch: Option<String>,
    pub cache: Option<String>,
}

impl Frozen {
    /// The checkout as it is now, with its uncommitted changes.
    pub fn checkout(root: &Path, locked: bool) -> Result<Self> {
        let repo = GitRepository::open(root).map_err(|_| invalid("expected a Git working tree"))?;
        let view = repo.working_tree(&Map::new())?;
        let overrides = overrides(&repo, &view, locked)?;
        Self::compile(repo, view, &overrides, locked)
    }

    /// The source of an earlier run or edit.
    pub fn archived(root: &Path, git_sha: &str) -> Result<Self> {
        let repo = GitRepository::open(root).map_err(|_| invalid("expected a Git working tree"))?;
        match repo.run_source("", git_sha) {
            Ok(source) => {
                let view = repo.at_preview(&source)?;
                Self::compile(repo, view, &Map::new(), false)
            }
            // The commit has the files of the project, but not those that overrides put in place of its
            // dependencies. Today's are the closest there is.
            Err(Error::PlanStale) => {
                eprintln!(
                    "warning: {git_sha} ran with [deps.override]: its dependencies are taken from what tl.local.toml names now"
                );
                let tree = repo.source_tree(&Preview::Commit(GitRevision::parse(git_sha)?))?;
                let view = repo.at_preview(&Preview::Tree(tree))?;
                let overrides = overrides(&repo, &view, false)?;
                Self::compile(repo, view, &overrides, false)
            }
            Err(error) => Err(error),
        }
    }

    fn compile(
        repo: GitRepository,
        view: GitVfs,
        overrides: &Map<String, Preview>,
        locked: bool,
    ) -> Result<Self> {
        let direct = pins(&view, locked)?;
        let view = repo.mount_sources(view, &direct, overrides, None, |_, view| pins(view, locked))?;
        let manifest = tl_lang::project_manifest(&view, None)?;
        let compilation = Frontend::new(tl_sql::validate_view).compile(&view)?;
        Ok(Self { repo, view, overridden: !overrides.is_empty(), manifest, compilation })
    }

    /// A table by its full name, or every table of a file that keeps its rows.
    fn resolve(&self, item: &str) -> Result<Vec<TargetKey>> {
        let names = &self.compilation.names;
        let file = format!("{item}:");
        let tables = names.tables.iter().filter(|(name, table)| {
            *name == item || name.starts_with(&file) && !table.ephemeral && !names.unresolved.contains(*name)
        });
        let found: Vec<_> = tables.map(|(_, table)| TargetKey::from(table.row.target())).collect();
        if found.is_empty() {
            return Err(Error::NotFound(format!("the source defines no {item}")));
        }
        Ok(found)
    }

    pub fn select(&self, target: &Target, cache: Option<String>) -> Result<Selection> {
        let (mut items, mut branch, mut cache) = (target.items(), None, cache);
        if let Target::Preset(name) = target {
            let preset = self.manifest.run.get(name);
            let preset = preset.ok_or_else(|| Error::NotFound(format!("tl.toml has no [run.{name}]")))?;
            items.clone_from(&preset.targets);
            branch.clone_from(&preset.branch);
            cache = cache.or_else(|| preset.cache.clone());
        }
        let found = items.iter().map(|item| self.resolve(item)).collect::<Result<Vec<_>>>()?;
        let targets: Set<_> = found.into_iter().flatten().collect();
        Ok(Selection { targets: targets.into_iter().collect(), branch, cache })
    }

    /// Refuse source whose tables have no lasting identity yet.
    fn stored(&self) -> Result<()> {
        match self.compilation.names.unlocked.first() {
            None => Ok(()),
            Some(name) => {
                Err(invalid(format!("{name} has no root ID in tl.lock, use tl check --update-lock")))
            }
        }
    }

    /// Keep the source under a Git ref of its own, for the run to name.
    pub fn capture(self, run: RunId, message: String) -> Result<(Captured, Compilation)> {
        self.stored()?;
        let Self { mut repo, view, overridden, compilation, .. } = self;
        let (git, _) = repo.capture_assigned(view, Capture { run, message, deps_overridden: overridden })?;
        Ok((Captured { repo, git }, compilation))
    }

    /// Secrets that the operations declare.
    pub fn secrets(&self) -> Set<String> {
        let nodes = self.compilation.graph.nodes.values();
        nodes.flat_map(|node| node.secret_names()).map(str::to_owned).collect()
    }

    /// The table `name`, if rows of it can be edited.
    pub fn editable(&self, name: &str) -> Result<EditSource> {
        self.stored()?;
        EditSource::find(&self.compilation.names, name)
    }
}

/// The source of a run that is about to start.
pub(crate) struct Captured {
    repo: GitRepository,
    pub git: GitRun,
}

impl Captured {
    /// Forget it. A run that never started leaves nothing that would.
    pub fn release(mut self) -> Result<()> {
        let revision = GitRevision::parse(&self.git.git_sha)?;
        self.repo.release(&self.git.run_id, &revision)
    }
}

/// Checkouts that `tl.local.toml` puts in place of dependencies of `view`.
fn overrides(repo: &GitRepository, view: &GitVfs, locked: bool) -> Result<Map<String, Preview>> {
    let named = repo.local_overrides()?;
    if named.is_empty() {
        return Ok(Map::new());
    }
    if locked {
        return Err(invalid("dependency override is incompatible with --locked"));
    }
    let declared = tl_lang::project_manifest(view, None)?.deps;
    let settings = crate::settings::file(&repo.root().join("tl.local.toml"))?;
    let frozen = |(alias, dir): (String, PathBuf)| {
        if !declared.contains_key(&alias) {
            return Err(invalid(format!("tl.local.toml overrides {alias}, which tl.toml does not declare")));
        }
        let checkout = GitRepository::open(&dir)?;
        if checkout.root() != dir || dir == repo.root() || checkout.bare() {
            return Err(invalid("dependency override must be a Git checkout root"));
        }
        // Data of the dependency may be in its checkout, and is none of its source.
        let store = settings["deps"]["override"][&alias].get("store").and_then(|store| store.as_str());
        let source = match store {
            Some(store) => checkout.proposed(&repo.root().join(store))?,
            None => checkout.working_tree(&Map::new())?.preview(),
        };
        Ok((alias, source))
    };
    named.into_iter().map(frozen).collect()
}

/// Rows that are decoded together.
const PAGE: usize = 1024;

/// Turn JSON rows into operations of the engine.
pub(crate) fn decode(
    schema: &Schema,
    action: tl_api::EditAction,
    rows: &[serde_json::Value],
) -> Result<Vec<EditOp>> {
    use tl_api::EditAction as Action;
    let key = || {
        let mut keys = schema.iter().filter(|field| field.key);
        match (keys.next(), keys.next()) {
            (Some(key), None) => Ok(key.name.clone()),
            _ => Err(invalid("the table needs exactly one key column for this edit")),
        }
    };
    let batches = || {
        let types = decode_literal(schema, &[])?.schema();
        let page = |page: &[serde_json::Value]| {
            let lines: String = page.iter().map(|row| format!("{row}\n")).collect();
            let (batch, files) = tl_columns::decode_json_batch(types.clone(), lines.as_bytes())?;
            match files.is_empty() {
                true => Ok(batch),
                false => Err(invalid("rows that refer to files need the SDK")),
            }
        };
        rows.chunks(PAGE).map(page).collect::<Result<Vec<_>>>()
    };
    Ok(match action {
        Action::Append => batches()?.into_iter().map(EditOp::Append).collect(),
        Action::Upsert => {
            let key_col = key()?;
            let upsert = |batch| EditOp::Upsert { key_col: key_col.clone(), batch };
            batches()?.into_iter().map(upsert).collect()
        }
        Action::Delete => {
            let key_col = key()?;
            let named = |(at, row): (usize, &serde_json::Value)| {
                let only = row.as_object().filter(|row| row.len() == 1).and_then(|row| row.get(&key_col));
                match only {
                    Some(serde_json::Value::String(text)) => Ok(text.clone()),
                    Some(value) if value.is_number() || value.is_boolean() => Ok(value.to_string()),
                    _ => Err(invalid(format!("row {} needs {key_col} and nothing else", at + 1))),
                }
            };
            let keys = rows.iter().enumerate().map(named).collect::<Result<_>>()?;
            vec![EditOp::DeleteKeys { key_col, keys }]
        }
        Action::UpsertId | Action::DeleteId => return Err(invalid("edit by a key column, not by row ID")),
    })
}

/// Git and the compiler block, so they never run on a thread that drives other work.
pub(crate) async fn blocking<T: Send + 'static>(
    work: impl FnOnce() -> Result<T> + Send + 'static,
) -> Result<T> {
    tokio::task::spawn_blocking(work).await.map_err(runtime)?
}

#[test]
fn qualified_targets_share_one_file() {
    let root = Path::new("/repo");
    let names = |raw: &str, rest: &[&str]| {
        target(root, root, raw, &rest.iter().map(|s| s.to_string()).collect::<Vec<_>>())
    };
    let Target::File { path, names: picked } = names("flow.tlane:a", &["flow.tlane:b"]).unwrap() else {
        panic!()
    };
    assert_eq!((path.as_str(), picked), ("flow.tlane", vec!["a".to_owned(), "b".to_owned()]));
    assert!(names("flow.tlane:a", &["other.tlane:b"]).is_err());
    assert!(names("flow.tlane:a", &["b"]).is_err());
    assert!(
        matches!(names("flow.tlane", &["a", "b"]).unwrap(), Target::File { names, .. } if names.len() == 2)
    );
    let below = target(root, Path::new("/repo/ops"), "flow.tlane", &[]).unwrap();
    assert_eq!(below.items(), ["ops/flow.tlane"]);
}
