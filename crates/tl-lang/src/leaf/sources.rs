//! A single compilation owns the listing, source bytes and parsed modules.
//! Import reachability and symbol hashes still belong to each inspection.
use super::{Error, Map, Result, Vfs, invalid, python, repo_path};
use std::cell::OnceCell;

type Parsed<T> = OnceCell<Box<Result<T>>>;

#[derive(Default)]
struct File {
    bytes: OnceCell<Result<Vec<u8>>>,
    python: Parsed<python::Module>,
    rust: Parsed<syn::File>,
    toml: Parsed<toml::Value>,
}

pub(crate) struct Sources<'a> {
    vfs: &'a dyn Vfs,
    files: Map<String, File>,
}

fn parsed<T>(cell: &Parsed<T>, load: impl FnOnce() -> Result<T>) -> Result<&T> {
    cell.get_or_init(|| Box::new(load())).as_ref().as_ref().map_err(Clone::clone)
}

impl<'a> Sources<'a> {
    pub fn new(vfs: &'a dyn Vfs) -> Result<Self> {
        let mut files = Map::new();
        for path in vfs.paths() {
            repo_path(&path)?;
            if files.insert(path, File::default()).is_some() {
                return Err(invalid("duplicate repository path"));
            }
        }
        Ok(Self { vfs, files })
    }
    pub fn paths(&self) -> impl Iterator<Item = &String> {
        self.files.keys()
    }
    pub fn contains(&self, path: &str) -> bool {
        self.files.contains_key(path)
    }
    fn file(&self, path: &str) -> Result<&File> {
        self.files.get(path).ok_or_else(|| Error::NotFound(format!("missing {path}")))
    }
    pub fn bytes(&self, path: &str) -> Result<&[u8]> {
        self.file(path)?.bytes.get_or_init(|| self.vfs.read(path)).as_deref().map_err(Clone::clone)
    }
    pub fn text(&self, path: &str) -> Result<&str> {
        std::str::from_utf8(self.bytes(path)?).map_err(|_| invalid(format!("invalid UTF-8 in {path}")))
    }
    pub(super) fn python(&self, path: &str) -> Result<&python::Module> {
        parsed(&self.file(path)?.python, || python::parse(self.text(path)?, path))
    }
    pub fn rust(&self, path: &str) -> Result<&syn::File> {
        parsed(&self.file(path)?.rust, || {
            syn::parse_file(self.text(path)?).map_err(|e| invalid(format!("{path}: {e}")))
        })
    }
    pub fn toml(&self, path: &str) -> Result<&toml::Value> {
        parsed(&self.file(path)?.toml, || crate::config::decode(self.text(path)?, path))
    }
}

/// Caller-owned syntax from one previous repository view. Parsed Python and
/// Rust are path-local. Nothing resolved against other files is retained.
#[derive(Default)]
pub struct SourceCache {
    previous: Map<String, File>,
}

impl SourceCache {
    pub(crate) fn with_sources<T>(
        &mut self,
        vfs: &dyn Vfs,
        build: impl FnOnce(&Sources<'_>) -> Result<T>,
    ) -> Result<T> {
        let mut sources = Sources::new(vfs)?;
        for (path, old) in std::mem::take(&mut self.previous) {
            let Some(current) = sources.files.get_mut(&path) else { continue };
            let bytes = current.bytes.get_or_init(|| vfs.read(&path));
            if bytes.is_ok() && old.bytes.get() == Some(bytes) {
                *current = old;
            }
        }
        let result = build(&sources);
        sources.files.retain(|_, f| f.python.get().is_some() || f.rust.get().is_some());
        self.previous = sources.files;
        result
    }
}
