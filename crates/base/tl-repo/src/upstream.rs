//! Read-only facts about a checkout seen as another project's upstream: its
//! head, its remotes and how far a locked pin trails it. Nothing here fetches,
//! moves a ref or touches a working tree.
use crate::{
    GitRepository,
    git::{command, git, output, resolve, utf8},
    preview,
};
use std::path::PathBuf;
use tl_core::{Map, Result, invalid, runtime};
use tl_run::GitRevision;

/// How a locked pin relates to the upstream checkout's `HEAD`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Lag {
    /// The pin is `HEAD`.
    Current,
    /// `HEAD` descends from the pin by `newer` commits.
    Behind { newer: u64 },
    /// `HEAD` has `newer` commits the pin lacks, and the pin has its own.
    Diverged { newer: u64 },
    /// The checkout has no `HEAD` or lacks the pinned commit.
    Unknown,
}

impl GitRepository {
    /// The checked-out commit, or None for an unborn branch.
    pub fn head(&self) -> Result<Option<GitRevision>> {
        resolve(&self.root, "HEAD^{commit}")
    }

    /// Where this project sits below the Git top level. Empty at the top.
    pub fn prefix(&self) -> &str {
        &self.prefix
    }

    /// Compare a pin with `HEAD` using local objects only. A project in a
    /// subdirectory counts only the commits that touch its directory.
    pub fn lag(&self, pinned: &GitRevision) -> Result<Lag> {
        let Some(head) = self.head()? else { return Ok(Lag::Unknown) };
        if &head == pinned {
            return Ok(Lag::Current);
        }
        if resolve(&self.root, &format!("{}^{{commit}}", pinned.as_str()))?.is_none() {
            return Ok(Lag::Unknown);
        }
        let range = format!("{}..{}", pinned.as_str(), head.as_str());
        let mut count = vec!["rev-list", "--count", &range];
        let scope = format!(":(top,literal){}", self.prefix);
        if !self.prefix.is_empty() {
            count.extend(["--", &scope]);
        }
        let newer = utf8(&git(&self.root, &count)?)?
            .trim()
            .parse::<u64>()
            .map_err(|_| invalid("invalid Git commit count"))?;
        if newer == 0 && !self.prefix.is_empty() {
            return Ok(Lag::Current);
        }
        let ancestor = output(command(&self.root).args([
            "merge-base",
            "--is-ancestor",
            pinned.as_str(),
            head.as_str(),
        ]))?;
        match ancestor.status.code() {
            Some(0) => Ok(Lag::Behind { newer }),
            Some(1) => Ok(Lag::Diverged { newer }),
            _ => Err(invalid("cannot compare Git revisions")),
        }
    }

    /// Run commits (`refs/tl/runs/*`) that captured exactly `commit`: a
    /// clean run records the checked-out commit as its parent with the same
    /// tree. These are the Git SHAs the data history names for that commit.
    /// A project in a subdirectory records its base for that commit.
    pub fn runs_of(&self, commit: &GitRevision) -> Result<Vec<GitRevision>> {
        let Some(commit) = &self.project_base(commit)? else { return Ok(Vec::new()) };
        let tree = crate::git::tree_id(&self.root, commit)?;
        let listing =
            git(&self.root, &["for-each-ref", "--format=%(objectname) %(parent) %(tree)", "refs/tl/runs/"])?;
        let mut runs = Vec::new();
        for line in utf8(&listing)?.lines() {
            let mut fields = line.split(' ');
            let (Some(run), Some(parent), Some(root)) = (fields.next(), fields.next(), fields.next()) else {
                continue;
            };
            if parent == commit.as_str() && root == tree.as_str() {
                runs.push(GitRevision::parse(run)?);
            }
        }
        Ok(runs)
    }

    /// Whether a run of this project captured exactly `commit`, either as
    /// the checked-out commit or as the commit the run itself recorded.
    pub fn ran(&self, commit: &GitRevision) -> Result<bool> {
        let recorded = git(
            &self.root,
            &["for-each-ref", "--count=1", "--format=x", "--points-at", commit.as_str(), "refs/tl/runs/"],
        );
        // An unknown object is an error of Git's and no run used it.
        Ok(recorded.is_ok_and(|found| !found.is_empty())
            || !self.runs_of(commit).unwrap_or_default().is_empty())
    }

    /// Every configured remote URL, in configuration order.
    pub fn remote_urls(&self) -> Result<Vec<String>> {
        let out = output(command(&self.root).args(["config", "--get-regexp", r"^remote\..*\.url$"]))?;
        match out.status.code() {
            Some(0) => Ok(utf8(&out.stdout)?
                .lines()
                .filter_map(|line| line.split_once(' ').map(|(_, url)| url.to_owned()))
                .collect()),
            // No remote configured.
            Some(1) => Ok(Vec::new()),
            _ => Err(invalid("cannot read Git remotes")),
        }
    }

    /// Where Git would fetch `url` from this checkout: its `insteadOf`
    /// rewrites applied, without contacting the remote.
    pub fn fetch_location(&self, url: &str) -> Result<String> {
        if url.is_empty() || url.starts_with('-') || url.chars().any(char::is_control) {
            return Err(invalid("invalid Git remote"));
        }
        Ok(utf8(&git(&self.root, &["ls-remote", "--get-url", url])?)?.trim_end().to_owned())
    }

    /// The checkout's `tl.lock` as written, or an empty lock without one.
    pub fn checkout_lock(&self) -> Result<tl_source::Lock> {
        match std::fs::read_to_string(self.root.join("tl.lock")) {
            Ok(text) => toml::from_str(&text).map_err(|_| invalid("invalid tl.lock")),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(tl_source::Lock::default()),
            Err(e) => Err(runtime(e)),
        }
    }

    /// Checkout directories named under `[deps.override]`, resolved against
    /// this checkout. A missing directory is reported as written.
    pub fn local_overrides(&self) -> Result<Map<String, PathBuf>> {
        Ok(preview::overrides(self.local_config()?)?
            .into_iter()
            .map(|(alias, path)| {
                let joined = self.root.join(path);
                (alias, joined.canonicalize().unwrap_or(joined))
            })
            .collect())
    }

    /// Plan as if `tl.local.toml` also overrode each alias with the given
    /// checkout. The text lives only in this value: the file on disk, the
    /// checkout and every commit stay unchanged. Each named alias replaces
    /// its configured entry, including any override store.
    pub fn overriding(mut self, checkouts: &Map<String, PathBuf>) -> Result<Self> {
        let mut config: toml::Table = match self.local_config()? {
            Some(text) => toml::from_str(&text).map_err(|_| invalid("invalid tl.local.toml"))?,
            None => toml::Table::new(),
        };
        let deps = config.entry("deps").or_insert_with(|| toml::Table::new().into());
        let deps = deps.as_table_mut().ok_or_else(|| invalid("invalid local deps table"))?;
        let overrides = deps.entry("override").or_insert_with(|| toml::Table::new().into());
        let overrides = overrides.as_table_mut().ok_or_else(|| invalid("invalid deps.override"))?;
        for (alias, checkout) in checkouts {
            let path = checkout.to_str().ok_or_else(|| invalid("dependency checkout path is not UTF-8"))?;
            let entry = toml::Table::from_iter([("path".to_owned(), toml::Value::from(path))]);
            overrides.insert(alias.clone(), entry.into());
        }
        self.local = Some(toml::to_string(&config).map_err(runtime)?);
        Ok(self)
    }
}
