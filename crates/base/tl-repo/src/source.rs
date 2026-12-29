//! A project receives only the verified closure of a named immutable revision.
mod dependencies;
use crate::{
    GitRepository, GitVfs, Preview,
    git::{command, direct, git, utf8, verify_objects, verify_type},
};
use std::{
    fs::{self, File},
    io::{Seek, Write},
    path::Path,
    process::Stdio,
};
use tl_core::{Result, invalid, runtime};
use tl_run::GitRevision;

fn object(source: &Preview) -> (&GitRevision, &'static str) {
    match source {
        Preview::Commit(sha) => (sha, "commit"),
        Preview::Tree(sha) => (sha, "tree"),
    }
}

fn unpack(dir: &Path, mut file: File) -> Result<()> {
    file.rewind().map_err(runtime)?;
    let status = command(dir)
        .args(["index-pack", "--stdin", "--strict", "--threads=1"])
        .stdin(file)
        .stdout(Stdio::null())
        .status()
        .map_err(runtime)?;
    if !status.success() {
        return Err(invalid("invalid source pack"));
    }
    Ok(())
}

/// The bytes of a pack and of its index, with which readers find its objects without going through all of it.
pub fn read_indexed(mut packed: File) -> Result<(Vec<u8>, Vec<u8>)> {
    // Git names an index after its pack, so both need a place on disk.
    let dir = tempfile::tempdir().map_err(runtime)?;
    let (pack, index) = (dir.path().join("source.pack"), dir.path().join("source.idx"));
    let copy = File::create(&pack).and_then(|mut copy| {
        packed.rewind()?;
        std::io::copy(&mut packed, &mut copy)
    });
    copy.map_err(runtime)?;
    let mut work = command(dir.path());
    work.args(["index-pack", "--strict", "--threads=1", "-o"]).arg(&index).arg(&pack).stdout(Stdio::null());
    if !work.status().map_err(runtime)?.success() {
        return Err(invalid("invalid source pack"));
    }
    let read = |path| fs::read(path).map_err(runtime);
    Ok((read(pack)?, read(index)?))
}

impl GitRepository {
    pub fn init_sources(dir: &Path) -> Result<()> {
        fs::create_dir_all(dir).map_err(runtime)?;
        if fs::read_dir(dir).map_err(runtime)?.next().is_none() {
            git(dir, &["init", "--bare", "--template="])?;
        }
        let repo = Self::open(dir)?;
        if repo.index.is_some() || repo.root != dir.canonicalize().map_err(runtime)? {
            return Err(invalid("expected private project repository"));
        }
        Ok(())
    }

    pub fn pack_source(&self, source: &Preview) -> Result<File> {
        self.pack(source, None)
    }

    fn pack(&self, source: &Preview, previous: Option<GitRevision>) -> Result<File> {
        let (sha, kind) = object(source);
        verify_type(&self.root, sha, kind)?;
        let (_, pins) = self.checked_pins(source)?;
        let mut file = tempfile::tempfile().map_err(runtime)?;
        let mut pack = command(&self.root)
            .args(["pack-objects", "--stdout", "--revs", "--threads=1"])
            .stdin(Stdio::piped())
            .stdout(file.try_clone().map_err(runtime)?)
            .spawn()
            .map_err(runtime)?;
        let exclude = previous.map(|id| format!("^{}\n", id.as_str())).unwrap_or_default();
        let write = (|| {
            let mut input = pack.stdin.take().unwrap();
            writeln!(input, "{exclude}{}", sha.as_str())?;
            for commit in pins.values() {
                writeln!(input, "{}", commit.as_str())?;
            }
            Ok::<_, std::io::Error>(())
        })();
        if !pack.wait().map_err(runtime)?.success() {
            return Err(invalid("cannot pack source revision"));
        }
        write.map_err(runtime)?;
        file.rewind().map_err(runtime)?;
        Ok(file)
    }

    pub fn stage_source(&self, source: &Preview, file: Option<File>) -> Result<Option<File>> {
        if self.index.is_some() {
            return Err(invalid("source transfers require a bare repository"));
        }
        let (sha, kind) = object(source);
        let reference = format!("refs/tl/staged/{}", sha.as_str());
        if let Some(file) = file {
            let tmp = tempfile::tempdir().map_err(runtime)?;
            let dir = tmp.path();
            Self::init_sources(dir)?;
            unpack(dir, file)?;
            verify_type(dir, sha, kind)?;
            verify_objects(dir, sha, true)?;
            let (_, mut pins) = Self::open(dir)?.closure(source)?;
            pins.insert(reference.clone(), sha.clone());
            let mut specs = Vec::new();
            for (name, id) in pins {
                if direct(&self.root, &name)?.is_some_and(|existing| existing != id) {
                    return Err(invalid("conflicting staged source reference"));
                }
                crate::git::update(dir, &name, None, Some(&id))?;
                specs.push(format!("{name}:{name}"));
            }
            // Only transfer the exact closure selected by the quarantined
            // lock files. All refs become visible in the same transaction.
            let mut args = vec![
                "fetch",
                "--atomic",
                "--no-tags",
                "--no-write-fetch-head",
                "--no-auto-maintenance",
                "--no-recurse-submodules",
                "--refmap=",
                "--",
                dir.to_str().ok_or_else(|| invalid("invalid temporary directory"))?,
            ];
            args.extend(specs.iter().map(String::as_str));
            git(&self.root, &args)?;
        } else if direct(&self.root, &reference)?.is_none() {
            return tempfile::tempfile().map(Some).map_err(runtime);
        }
        if direct(&self.root, &reference)?.as_ref() != Some(sha) {
            return Err(invalid("unexpected staged revision"));
        }
        verify_type(&self.root, sha, kind)?;
        verify_objects(&self.root, sha, true)?;
        self.checked_pins(source)?;
        Ok(None)
    }
}

impl GitRepository {
    /// Forget all but the `keep` sources that were staged last, and let Git delete what only they had.
    pub fn prune_staged(&self, keep: usize) -> Result<()> {
        if !self.bare() {
            return Err(invalid("expected a bare repository"));
        }
        let listed =
            git(&self.root, &["for-each-ref", "--format=%(refname) %(objectname)", "refs/tl/staged/"])?;
        // A packed ref has no file, and is older than those that have one.
        let time = |name: &str| fs::metadata(self.root.join(name)).and_then(|file| file.modified()).ok();
        let entries = utf8(&listed)?.lines().filter_map(|line| line.split_once(' '));
        let mut staged: Vec<_> = entries.map(|(name, sha)| (time(name), name, sha)).collect();
        staged.sort_unstable_by(|a, b| b.cmp(a));
        for (_, name, sha) in staged.into_iter().skip(keep) {
            crate::git::update(&self.root, name, Some(&GitRevision::parse(sha)?), None)?;
        }
        git(&self.root, &["gc", "--auto", "--quiet"]).map(drop)
    }
}

impl GitVfs {
    pub fn pack_assignment(&self) -> Result<File> {
        let Preview::Commit(sha) = self.preview() else {
            return Err(invalid("expected captured Git assignment"));
        };
        GitRepository::open(self.view.root())?.pack_source(&Preview::Commit(sha))
    }
}

impl GitRepository {
    pub fn archive_run(&self, run: &str, sha: &str, previous: Option<&str>) -> Result<File> {
        if !self.bare() || self.run(run)?.git_sha != sha {
            return Err(invalid("Git run does not match catalog"));
        }
        self.pack(&Preview::Commit(GitRevision::parse(sha)?), previous.map(GitRevision::parse).transpose()?)
    }

    pub fn recover_edit(&self, source: &tl_run::GitRun, load: &dyn Fn() -> Result<File>) -> Result<()> {
        let sha = GitRevision::parse(&source.git_sha)?;
        if !self.bare() {
            return Err(invalid("expected a bare repository"));
        }
        if verify_objects(&self.root, &sha, true).is_err() || self.recover_pins(&sha).is_err() {
            unpack(&self.root, load()?)?;
            verify_objects(&self.root, &sha, true)?;
            self.recover_pins(&sha)?;
        }
        self.retain_edit(source)
    }

    /// A push arrives through quarantine, including the complete run commit.
    /// Check the self-describing revision before creating its immutable ref.
    pub fn retain_run(&self, source: &tl_run::GitRun) -> Result<()> {
        let run = &source.run_id;
        let sha = GitRevision::parse(&source.git_sha)?;
        let name = crate::history::run_ref(&self.root, run)?;
        if !self.bare()
            || run.len() != 32
            || !run.bytes().all(|c| c.is_ascii_hexdigit())
            || source.deps_overridden
            || crate::history::metadata(&self.root, run, &sha)? != *source
        {
            return Err(invalid("invalid imported Git run"));
        }
        match direct(&self.root, &name)? {
            Some(id) if id == sha => Ok(()),
            Some(_) => Err(invalid("run ref already belongs to another revision")),
            None => crate::git::update(&self.root, &name, None, Some(&sha)),
        }
    }

    /// Only the fenced catalog may supply a trusted incremental archive.
    pub fn recover_run(&self, run: &str, sha: &str, load: &dyn Fn() -> Result<File>) -> Result<()> {
        let sha = GitRevision::parse(sha)?;
        let name = crate::history::run_ref(&self.root, run)?;
        let old = direct(&self.root, &name)?;
        if !self.bare() || old.as_ref().is_some_and(|id| id != &sha) {
            return Err(invalid("Git run does not match catalog"));
        }
        if old.is_none()
            || verify_objects(&self.root, &sha, true).is_err()
            || self.recover_pins(&sha).is_err()
        {
            unpack(&self.root, load()?)?;
            verify_objects(&self.root, &sha, true)?;
            self.recover_pins(&sha)?;
        }
        crate::history::metadata(&self.root, run, &sha)?;
        if old.is_none() {
            crate::git::update(&self.root, &name, None, Some(&sha))?;
        }
        Ok(())
    }

    pub fn unpack_assignment(dir: &Path, sha: &str, file: File) -> Result<GitVfs> {
        let source = Preview::Commit(GitRevision::parse(sha)?);
        Self::init_sources(dir)?;
        let repo = Self::open(dir)?;
        repo.stage_source(&source, Some(file))?;
        repo.pinned_source(&source)
    }

    pub fn bare(&self) -> bool {
        self.index.is_none()
    }
}

impl GitRepository {
    /// Compare the base revisions. Run commits are independent children of
    /// their captured source, even on consecutive runs of the same program.
    ///
    /// A project in a subdirectory has a parentless base per checked-out
    /// commit, so compare the commits those bases name. A repository that
    /// never received them, as a hosted one does not, has nothing to compare.
    pub fn require_fast_forward(&self, prior: &str, next: &str) -> Result<()> {
        let (a, b) = (GitRevision::parse(prior)?, GitRevision::parse(next)?);
        let (a, b) = match (self.checked_out(&a)?, self.checked_out(&b)?) {
            (Some(a), Some(b)) => {
                let present = |id| verify_type(&self.root, id, "commit").is_ok();
                if !present(&a) || !present(&b) {
                    return Ok(());
                }
                (a, b)
            }
            (None, None) => (a, b),
            _ => return Err(invalid("Git update must fast-forward")),
        };
        if a != b
            && !command(&self.root)
                .args(["merge-base", "--is-ancestor", a.as_str(), b.as_str()])
                .status()
                .map_err(runtime)?
                .success()
        {
            return Err(invalid("Git update must fast-forward"));
        }
        Ok(())
    }
}
