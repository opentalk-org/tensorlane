//! Read-only snapshot access for compilers and repository adapters.
//! Vfs lists paths and reads bytes inside one supplied repository snapshot.
#![forbid(unsafe_code)]
use serde::{Deserialize, Serialize};
use std::borrow::Cow;
use tl_core::{Error, Hash, Map, Result, invalid, repo_path};

/// Prefix of the repository declaring a mounted source file. Each
/// leading @name/ descends into one pinned dependency.
pub fn mount(file: &str) -> &str {
    let mut rest = file;
    while let Some((_, tail)) = rest.strip_prefix('@').and_then(|path| path.split_once('/')) {
        rest = tail;
    }
    &file[..file.len() - rest.len()]
}

/// One immutable repository view. Paths must be unique and repository-relative.
/// The listing is authoritative. Adapters only serve bytes from that view.
pub trait Vfs {
    fn paths(&self) -> Vec<String>;
    fn read(&self, path: &str) -> Result<Vec<u8>>;
    /// An editor can withdraw a snapshot while it is being checked. Ordinary
    /// immutable snapshots remain valid for the duration of a compilation.
    fn ensure_current(&self) -> Result<()> {
        Ok(())
    }
    /// A file's size in bytes. Snapshots that know it override this read.
    fn size(&self, path: &str) -> Result<u64> {
        Ok(self.read(path)?.len() as u64)
    }
    fn text(&self, path: &str) -> Result<String> {
        String::from_utf8(self.read(repo_path(path)?)?)
            .map_err(|_| invalid(format!("invalid UTF-8 in {path}")))
    }
}
#[derive(Default, Clone)]
pub struct InMemoryVfs(pub Map<String, Vec<u8>>);
impl InMemoryVfs {
    pub fn add(&mut self, path: &str, data: impl Into<Vec<u8>>) {
        self.0.insert(path.into(), data.into());
    }
}
impl Vfs for InMemoryVfs {
    fn paths(&self) -> Vec<String> {
        self.0.keys().cloned().collect()
    }
    fn read(&self, path: &str) -> Result<Vec<u8>> {
        self.0.get(repo_path(path)?).cloned().ok_or_else(|| Error::NotFound(format!("missing {path}")))
    }
}

/// Tracked source pins shared by repository transfer and compiler validation.
#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct Lock {
    #[serde(skip_serializing_if = "Map::is_empty")]
    pub packages: Map<String, Hash>,
    pub deps: Map<String, Pin>,
    /// Row identity of each `external` root, keyed by its current
    /// declaration. Only the ID enters lineage, so a rename that keeps the
    /// ID keeps every row and result.
    #[serde(skip_serializing_if = "Map::is_empty")]
    pub roots: Map<String, Root>,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Root {
    pub id: Hash,
    /// Declared fields, compared to keep the ID across a one-for-one swap.
    pub schema: Hash,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Pin {
    pub git: String,
    pub rev: String,
    pub sha: String,
    /// The directory of that repository holding the project, when it is
    /// not the top level.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub path: Option<String>,
}

/// The authoritative listing and read-once contents of one repository view.
/// File indices are local to this snapshot and never identify files across edits.
pub struct Snapshot<'a> {
    vfs: &'a dyn Vfs,
    files: Map<String, File>,
}

struct File {
    index: usize,
    bytes: std::cell::OnceCell<Result<Vec<u8>>>,
}

impl<'a> Snapshot<'a> {
    pub fn new(vfs: &'a dyn Vfs) -> Result<Self> {
        vfs.ensure_current()?;
        let mut files = Map::new();
        for (index, path) in vfs.paths().into_iter().enumerate() {
            repo_path(&path)?;
            if files.insert(path, File { index, bytes: Default::default() }).is_some() {
                return Err(invalid("duplicate repository path"));
            }
        }
        Ok(Self { vfs, files })
    }
    pub fn ensure_current(&self) -> Result<()> {
        self.vfs.ensure_current()
    }
    pub fn paths(&self) -> impl ExactSizeIterator<Item = &String> {
        self.files.keys()
    }
    pub fn contains(&self, path: &str) -> bool {
        self.files.contains_key(path)
    }
    pub fn contains_dir(&self, prefix: &str) -> bool {
        self.files.range(prefix.to_owned()..).next().is_some_and(|(path, _)| path.starts_with(prefix))
    }
    fn file(&self, path: &str) -> Result<&File> {
        self.files.get(path).ok_or_else(|| Error::NotFound(format!("missing {path}")))
    }
    pub fn index(&self, path: &str) -> Result<usize> {
        Ok(self.file(path)?.index)
    }
    pub fn bytes(&self, path: &str) -> Result<&[u8]> {
        self.file(path)?
            .bytes
            .get_or_init(|| {
                self.ensure_current()?;
                self.vfs.read(path)
            })
            .as_deref()
            .map_err(Clone::clone)
    }
    pub fn text(&self, path: &str) -> Result<&str> {
        std::str::from_utf8(self.bytes(path)?).map_err(|_| invalid(format!("invalid UTF-8 in {path}")))
    }

    /// The text of a file that is needed once, so it is not kept.
    pub fn peek(&self, path: &str) -> Result<Cow<'_, str>> {
        if self.file(path)?.bytes.get().is_some() {
            return self.text(path).map(Cow::Borrowed);
        }
        self.ensure_current()?;
        self.vfs.text(path).map(Cow::Owned)
    }

    /// Whether every listed file that was asked for could be read. An adapter that fails to read one says nothing about
    /// the code, whatever its error is.
    pub fn ensure_read(&self) -> Result<()> {
        let failed = self.files.values().find_map(|file| file.bytes.get()?.as_ref().err());
        failed.map_or(Ok(()), |error| Err(error.clone()))
    }

    /// Transfer the buffers of successfully read files without reading any more.
    pub fn into_loaded(self) -> impl Iterator<Item = (String, usize, Vec<u8>)> {
        self.files
            .into_iter()
            .filter_map(|(path, file)| Some((path, file.index, file.bytes.into_inner()?.ok()?)))
    }
}

/// Whoever reads through a snapshot shares its buffers.
impl Vfs for Snapshot<'_> {
    fn paths(&self) -> Vec<String> {
        self.files.keys().cloned().collect()
    }
    fn read(&self, path: &str) -> Result<Vec<u8>> {
        self.bytes(repo_path(path)?).map(<[u8]>::to_vec)
    }
    fn ensure_current(&self) -> Result<()> {
        self.vfs.ensure_current()
    }
    fn size(&self, path: &str) -> Result<u64> {
        self.vfs.size(path)
    }
}
