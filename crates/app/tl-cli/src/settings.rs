//! Which store and branch a command uses: flags, then the environment, then the settings files.
use std::{
    env, fs, io,
    path::{Path, PathBuf},
};

use tl_core::{Result, invalid, runtime};

use crate::{files, host::LocalProject};

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) enum Location {
    Local(PathBuf),
    /// `alias:project`, a project on the server of a saved login.
    Remote {
        alias: String,
        project: String,
    },
    /// `bucket:<name>`, the store in the bucket of a `[bucket.<name>]` of the settings.
    Bucket(String),
}

/// Fields of a `[bucket]`. A profile below it with such a name would be mistaken for one.
const BUCKET_FIELDS: [&str; 8] =
    ["provider", "bucket", "name", "region", "endpoint", "account_id", "prefix", "credentials"];

/// Check the name of a `[bucket.<name>]`, which has to stay one part of an address.
pub fn bucket_profile(name: &str) -> Result<()> {
    let plain = |byte: u8| byte.is_ascii_alphanumeric() || b"-_.".contains(&byte);
    if name.is_empty() || name == "." || name.contains("..") || !name.bytes().all(plain) {
        return Err(invalid(
            "the name of a bucket profile has to be letters, digits, hyphens, underscores and single dots",
        ));
    }
    if BUCKET_FIELDS.contains(&name) {
        return Err(invalid(format!(
            "{name} is a field of [bucket], so no bucket profile can have that name"
        )));
    }
    Ok(())
}

impl Location {
    pub fn parse(text: String, base: Option<&Path>) -> Result<Self> {
        if let Some(name) = text.strip_prefix("bucket:") {
            bucket_profile(name)?;
            return Ok(Self::Bucket(name.to_owned()));
        }
        match text.split_once(':') {
            Some((alias, project)) if tl_run::remote_name(&text) => {
                Ok(Self::Remote { alias: alias.into(), project: project.into() })
            }
            None if !text.is_empty() => {
                Ok(Self::Local(base.map_or_else(|| text.clone().into(), |b| b.join(&text))))
            }
            _ => Err(invalid("expected a local path, alias:project or bucket:<name>")),
        }
    }
}

/// The branch before a run preset has a say in it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Branch {
    /// From `--branch` or `TL_BRANCH`, which come before a preset.
    pub named: Option<String>,
    /// From a settings file.
    pub configured: Option<String>,
}

impl Branch {
    pub fn or(&self, preset: Option<&str>) -> String {
        self.named.as_deref().or(preset).or(self.configured.as_deref()).unwrap_or("main").to_owned()
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Selected {
    pub root: PathBuf,
    pub location: Location,
    pub branch: Branch,
}

impl Selected {
    pub fn branch(&self) -> String {
        self.branch.or(None)
    }

    /// The project that this machine opens by itself, for commands that only have a meaning here.
    pub fn local(&self, what: &str) -> Result<LocalProject> {
        match &self.location {
            Location::Local(store) => Ok(LocalProject::new(&self.root, store.clone(), self.branch())),
            Location::Bucket(name) => Ok(LocalProject::bucket(&self.root, name.clone(), self.branch())),
            Location::Remote { alias, project } => {
                Err(invalid(format!("{what} works on a local store, and {alias}:{project} is on a server")))
            }
        }
    }
}

/// Most bytes of a settings file.
const MAX_SETTINGS: u64 = 1 << 20;

/// A settings file. One that is missing has no settings.
pub(crate) fn file(path: &Path) -> Result<toml::Value> {
    let place = path.display();
    let text = match files::read_private(path, MAX_SETTINGS) {
        Ok(text) => text,
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            return Ok(toml::Value::Table(Default::default()));
        }
        Err(_) => return Err(invalid(format!("expected a regular settings file of at most 1 MiB: {place}"))),
    };
    let text = std::str::from_utf8(&text).ok();
    text.and_then(|text| toml::from_str(text).ok())
        .ok_or_else(|| invalid(format!("invalid settings in {place}")))
}

/// The tracked settings of a project. A folder without them has none.
pub(crate) fn manifest(root: &Path) -> Result<tl_lang::Manifest> {
    match fs::read_to_string(root.join("tl.toml")) {
        Ok(text) => tl_lang::parse_manifest(&text),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(Default::default()),
        Err(error) => Err(runtime(error)),
    }
}

fn setting(values: &toml::Value, key: &str) -> Result<Option<String>> {
    let text = |value: &toml::Value| {
        value.as_str().map(String::from).ok_or_else(|| invalid(format!("invalid {key} setting")))
    };
    values.get(key).map(text).transpose()
}

pub(crate) fn environment(key: &str) -> Result<Option<String>> {
    env::var_os(key).map(|s| s.into_string().map_err(|_| invalid(format!("invalid {key}")))).transpose()
}

pub(crate) fn selected(store: Option<String>, branch: Option<String>) -> Result<Selected> {
    selected_in(&env::current_dir().map_err(runtime)?, store, branch)
}

/// What a command run in `dir` selects.
pub(crate) fn selected_in(dir: &Path, store: Option<String>, branch: Option<String>) -> Result<Selected> {
    let root = tl_repo::project_root(dir).unwrap_or_else(|_| dir.to_owned());
    let local = file(&root.join("tl.local.toml"))?;
    let user = match files::user_settings() {
        Some(path) => file(&path)?,
        None => toml::Value::Table(Default::default()),
    };
    let location = match store.or(environment("TL_STORE")?) {
        // A flag or a variable is relative to the working directory, a setting to the project.
        Some(explicit) => Location::parse(explicit, None)?,
        None => {
            let configured = setting(&local, "store")?.or(setting(&user, "store")?);
            Location::parse(configured.unwrap_or_else(|| ".tensorlane".into()), Some(&root))?
        }
    };
    let project = match (file(&root.join("tl.toml")), &location) {
        // The project is elsewhere, whatever this folder holds.
        (Err(error), Location::Remote { .. } | Location::Bucket(_)) => {
            eprintln!("warning: ignored: {error}");
            toml::Value::Table(Default::default())
        }
        (read, _) => read?,
    };
    let tracked = project.get("project").map(|p| setting(p, "branch")).transpose()?.flatten();
    let configured = setting(&local, "branch")?.or(tracked).or(setting(&user, "branch")?);
    let branch = Branch { named: branch.or(environment("TL_BRANCH")?), configured };
    tl_core::repo_path(&branch.or(None))?;
    Ok(Selected { root, location, branch })
}

#[test]
fn a_store_is_a_path_or_a_project_of_a_login() {
    let root = Path::new("/repo");
    let parse = |text: &str, base| Location::parse(text.into(), base);
    assert_eq!(parse("state", Some(root)).unwrap(), Location::Local("/repo/state".into()));
    assert_eq!(parse("state", None).unwrap(), Location::Local("state".into()));
    let remote = Location::Remote { alias: "cluster".into(), project: "audio".into() };
    assert_eq!(parse("cluster:audio", Some(root)).unwrap(), remote);
    for name in ["personal", "MyR2", "a-b_c.d"] {
        let bucket = parse(&format!("bucket:{name}"), Some(root)).unwrap();
        assert_eq!(bucket, Location::Bucket(name.into()));
    }
    let wrong = ["", ":", "a:", "a:b:c", "bucket:", "bucket:a/b", "bucket:..", "bucket:.", "bucket:a..b"];
    for wrong in wrong.into_iter().chain(["bucket:a:b", "bucket:a b", "bucket://a", "bucket:credentials"]) {
        assert!(parse(wrong, None).is_err(), "{wrong}");
    }
}

#[test]
fn a_preset_comes_after_what_the_command_names() {
    let branch = |named: Option<&str>| Branch { named: named.map(str::to_owned), configured: None };
    assert_eq!(branch(None).or(Some("exp")), "exp");
    assert_eq!(branch(Some("dev")).or(Some("exp")), "dev");
    assert_eq!(branch(None).or(None), "main");
    let configured = Branch { named: None, configured: Some("mine".into()) };
    assert_eq!((configured.or(None), configured.or(Some("exp"))), ("mine".into(), "exp".into()));
}
