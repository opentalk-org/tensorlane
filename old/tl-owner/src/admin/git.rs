//! Every PostgreSQL admission depends on an earlier synchronous Git archive.
//! Packs are ordered so that each can omit objects from an earlier closure.
use super::Admin;
use std::{
    fs::File,
    io::{Read, Write},
};
use tl_core::{Error, Result, invalid, runtime};
use tl_db::{
    Relation::{Authority, Revision},
    Transaction,
};

const HEAD: &str = "git/head";
type Head = (u64, String);

impl<S> Admin<'_, S> {
    pub fn archive_git(
        self,
        run: &str,
        sha: &str,
        pack: impl FnOnce(Option<&str>) -> Result<File>,
    ) -> Result<()> {
        if !self.owner.replicated() {
            return Ok(());
        }
        self.persist_git(run, sha, None, pack)
    }

    pub fn archive_snapshot(
        self,
        source: &tl_run::GitRun,
        pack: impl FnOnce() -> Result<File>,
    ) -> Result<()> {
        if source.run_id.is_empty() {
            return self.archive_edit(source, pack);
        }
        let sha = &source.git_sha;
        let present = self.owner.read(|tx, _| {
            let Some(sequence) = tx.get::<u64>(Authority, &format!("git/index/{sha}"))? else {
                return Ok(false);
            };
            let (run, revision, _): (String, String, u64) =
                tx.get(Authority, &format!("git/ref/{sequence}"))?.ok_or(Error::PlanStale)?;
            if run != source.run_id || revision != *sha {
                return Err(Error::PlanStale);
            }
            Ok(true)
        })?;
        if !present {
            self.persist_git(&source.run_id, sha, None, |_| pack())?;
        }
        Ok(())
    }

    /// Edit commits have no run ref. Archive their exact source and
    /// provenance together so a fresh owner can restore the edit keep-ref.
    pub fn archive_edit(self, source: &tl_run::GitRun, pack: impl FnOnce() -> Result<File>) -> Result<()> {
        if !source.run_id.is_empty() || source.deps_overridden {
            return Err(invalid("expected a pinned edit revision"));
        }
        let sha = tl_run::GitRevision::parse(&source.git_sha)?;
        let key = format!("git/edit/{}", sha.as_str());
        if self.owner.read(|tx, _| tx.get::<tl_run::GitRun>(Authority, &key))?.as_ref() == Some(source) {
            return Ok(());
        }
        self.persist_git("", sha.as_str(), Some(source), |_| pack())
    }

    fn persist_git(
        self,
        run: &str,
        sha: &str,
        edit: Option<&tl_run::GitRun>,
        pack: impl FnOnce(Option<&str>) -> Result<File>,
    ) -> Result<()> {
        let previous: Option<Head> = self.owner.read(|tx, _| tx.get(Authority, HEAD))?;
        let file = pack(previous.as_ref().map(|(_, sha)| sha.as_str()))?;
        let size = file.metadata().map_err(runtime)?.len();
        if size == 0 || size > 64 << 20 {
            return Err(invalid("Git archive exceeds staging budget"));
        }
        self.owner.write(|tx, _| {
            if let Some(source) = edit {
                let key = format!("git/edit/{sha}");
                if tx.get::<tl_run::GitRun>(Authority, &key)?.as_ref() == Some(source) {
                    return Ok(());
                }
                tx.put(Authority, &key, source)?;
            }
            if tx.lookup(Authority, &format!("git/index/{sha}"))?.is_some()
                || tx.lookup(Authority, &format!("git/released/{sha}"))?.is_some()
            {
                return Err(invalid("Git revision already archived"));
            }
            let last: Option<Head> = tx.get(Authority, HEAD)?;
            let sequence = last.map_or(0, |(n, _)| n).checked_add(1).ok_or(Error::PlanStale)?;
            write_chunks(tx, sha, file, size)?;
            tx.put(Authority, &format!("git/ref/{sequence}"), &(run, sha, size))?;
            tx.put(Authority, &format!("git/index/{sha}"), &sequence)?;
            tx.put(Authority, HEAD, &(sequence, sha))
        })
    }

    pub fn sync_git(
        self,
        backup: bool,
        restore: impl Fn(&str, &str, Option<tl_run::GitRun>, &dyn Fn() -> Result<File>) -> Result<()>,
        pack: impl Fn(&str, &str, Option<&str>) -> Result<File>,
    ) -> Result<()> {
        if !backup && !self.owner.replicated() {
            return Ok(());
        }
        let last: Option<Head> = self.owner.read(|tx, _| tx.get(Authority, HEAD))?;
        for sequence in 1..=last.map_or(0, |(n, _)| n) {
            let (run, sha, size): (String, String, u64) = self
                .owner
                .read(|tx, _| tx.get(Authority, &format!("git/ref/{sequence}"))?.ok_or(Error::PlanStale))?;
            let edit = if run.is_empty() {
                let source: tl_run::GitRun = self
                    .owner
                    .read(|tx, _| tx.get(Authority, &format!("git/edit/{sha}"))?.ok_or(Error::PlanStale))?;
                if source.git_sha != sha {
                    return Err(Error::PlanStale);
                }
                Some(source)
            } else {
                None
            };
            restore(&run, &sha, edit, &|| self.read_chunks(&sha, size))?;
        }
        // Import SQLite history before the first PostgreSQL owner accepts work.
        let mut after = String::new();
        loop {
            let page = self.owner.read(|tx, _| tx.page(Revision, "", &after))?;
            if page.is_empty() {
                return Ok(());
            }
            for sha in page {
                let pending: Option<String> = self.owner.read(|tx, _| {
                    if tx.lookup(Authority, &format!("git/index/{sha}"))?.is_some()
                        || tx.lookup(Authority, &format!("git/released/{sha}"))?.is_some()
                    {
                        return Ok(None);
                    }
                    tx.get(Revision, &sha)
                })?;
                if let Some(run) = pending {
                    self.persist_git(&run, &sha, None, |base| pack(&run, &sha, base))?;
                }
                after = sha;
            }
        }
    }

    /// Mirrors use isolated, self-contained packs. A remote's object graph
    /// must never become an incremental base for this project's history.
    pub fn archive_origin(self, origin: &tl_run::Origin, pack: impl FnOnce() -> Result<File>) -> Result<()> {
        let id = origin_pack(&origin.store, &origin.git);
        let key = format!("git/mirror/{id}");
        if self.owner.read(|tx, _| Ok(tx.lookup(Authority, &key)?.is_some()))? {
            return Ok(());
        }
        let file = pack()?;
        let size = file.metadata().map_err(runtime)?.len();
        self.owner.write(|tx, _| {
            if tx.lookup(Authority, &key)?.is_none() {
                write_chunks(tx, &id, file, size)?;
                tx.put(Authority, &key, &(&origin.store, &origin.git, size))?;
            }
            Ok(())
        })
    }

    pub fn restore_origins(
        self,
        restore: impl Fn(&tl_run::StoreId, tl_run::GitRevision, &dyn Fn() -> Result<File>) -> Result<()>,
    ) -> Result<()> {
        let mut after = String::new();
        loop {
            let keys = self.owner.read(|tx, _| tx.page(Authority, "git/mirror/", &after))?;
            if keys.is_empty() {
                return Ok(());
            }
            for key in keys {
                let (store, git, size): (tl_run::StoreId, tl_run::GitRevision, u64) =
                    self.owner.read(|tx, _| tx.get(Authority, &key)?.ok_or(Error::PlanStale))?;
                let id = origin_pack(&store, &git);
                if key != format!("git/mirror/{id}") {
                    return Err(Error::PlanStale);
                }
                restore(&store, git, &|| self.read_chunks(&id, size))?;
                after = key;
            }
        }
    }

    fn read_chunks(self, sha: &str, size: u64) -> Result<File> {
        if size == 0 || size > 64 << 20 {
            return Err(Error::PlanStale);
        }
        self.owner.read(|tx, _| {
            let mut file = tempfile::tempfile().map_err(runtime)?;
            let mut remaining = size;
            while remaining > 0 {
                let bytes =
                    tx.lookup(Authority, &format!("git/data/{sha}/{remaining}"))?.ok_or(Error::PlanStale)?;
                if bytes.len() as u64 != remaining.min(1 << 20) {
                    return Err(Error::PlanStale);
                }
                file.write_all(&bytes).map_err(runtime)?;
                remaining -= bytes.len() as u64;
            }
            Ok(file)
        })
    }
}

fn origin_pack(store: &tl_run::StoreId, git: &tl_run::GitRevision) -> String {
    format!("mirror/{}", tl_core::digest("git-origin", [store.0.as_str(), git.as_str()]))
}

fn write_chunks(tx: &dyn Transaction, sha: &str, mut file: File, size: u64) -> Result<()> {
    if size == 0 || size > 64 << 20 {
        return Err(invalid("Git archive exceeds staging budget"));
    }
    let mut chunk = vec![0; 1 << 20];
    let mut remaining = size;
    while remaining > 0 {
        chunk.truncate(remaining as usize);
        file.read_exact(&mut chunk).map_err(runtime)?;
        tx.save(Authority, &format!("git/data/{sha}/{remaining}"), &chunk)?;
        remaining -= chunk.len() as u64;
    }
    Ok(())
}
