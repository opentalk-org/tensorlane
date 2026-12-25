//! A cheap change signal for the source `GitRepository::proposal` would
//! freeze. It reads metadata only: no project source file is opened or
//! hashed (only the small private `tl.local.toml` is read) and nothing is
//! written to the repository, so an owner can poll it.
use crate::{
    GitRepository,
    git::resolve,
    preview::configured,
    tree::{index_stamp, visible},
};
use std::path::Path;
use tl_core::{Hash, Result, digest};

impl GitRepository {
    /// Fingerprint of everything `proposal(store, ..)` reads: the HEAD
    /// commit, the index stamp, the private local configuration and the path
    /// and stamp of every visible file, also in each local dependency
    /// override. `None` for a bare repository: it has no checkout to change.
    ///
    /// Equal fingerprints mean an equal proposal. The converse does not hold:
    /// stamps include the inode change time, so rewriting a file with the same
    /// bytes (even `touch`) changes the fingerprint, and the next proposal
    /// freezes the same tree again.
    pub fn fingerprint(&self, store: &Path) -> Result<Option<Hash>> {
        if self.index.is_none() {
            return Ok(None);
        }
        let mut state = Vec::new();
        let local = self.local_config()?;
        if let Some(text) = &local {
            state.extend(b"local\0");
            state.extend(text.as_bytes());
        }
        self.listing(self.store_exclusion(store)?.as_deref(), &mut state)?;
        // A snapshot carries each same-repository mount, so an edit there
        // changes the proposal too.
        for (alias, _, dir) in crate::mounts::on_disk(&self.root, &self.prefix)? {
            state.extend(b"\0mount\0");
            state.extend(alias.as_bytes());
            for (path, entry) in visible(&dir, None)? {
                let crate::tree::Entry::Local { stamp, untracked } = entry else { unreachable!() };
                state.extend(b"\0file\0");
                state.extend(path.as_bytes());
                state.push(0);
                stamp.encode(&mut state);
                state.push(u8::from(untracked));
            }
        }
        for (alias, entry) in configured(local)? {
            let checkout = self.checkout(&entry.path)?;
            let exclude = match entry.store {
                Some(dir) => checkout.store_exclusion(&self.root.join(dir))?,
                None => None,
            };
            state.extend(b"\0override\0");
            state.extend(alias.as_bytes());
            checkout.listing(exclude.as_deref(), &mut state)?;
        }
        Ok(Some(digest("checkout-fingerprint", [state])))
    }

    /// One checkout's part of the fingerprint. A second index stamp detects
    /// index writes during the listing, like `freeze` does.
    fn listing(&self, exclude: Option<&Path>, state: &mut Vec<u8>) -> Result<()> {
        let index = self.index.as_ref().ok_or_else(|| tl_core::invalid("expected a checkout"))?;
        let before = index_stamp(index)?;
        let head = resolve(&self.root, "HEAD")?;
        let files = visible(&self.root, exclude)?;
        if index_stamp(index)? != before {
            return Err(tl_core::invalid("checkout changed during fingerprint"));
        }
        state.extend(b"\0head\0");
        state.extend(head.as_ref().map_or("", |h| h.as_str()).as_bytes());
        state.extend(b"\0index\0");
        if let Some(stamp) = before {
            stamp.encode(state);
        }
        for (path, entry) in files {
            let crate::tree::Entry::Local { stamp, untracked } = entry else { unreachable!() };
            state.extend(b"\0file\0");
            state.extend(path.as_bytes());
            state.push(0);
            stamp.encode(state);
            state.push(u8::from(untracked));
        }
        Ok(())
    }
}
