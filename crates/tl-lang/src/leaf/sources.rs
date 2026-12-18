//! A single compilation owns the listing, source bytes and parsed modules.
//! Import reachability and symbol hashes still belong to each inspection.
use super::{Error, Map, Result, Vfs, invalid, python, repo_path};
use std::{
    cell::OnceCell,
    sync::{Arc, Mutex},
};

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
        vfs.ensure_current()?;
        let mut files = Map::new();
        for path in vfs.paths() {
            repo_path(&path)?;
            if files.insert(path, File::default()).is_some() {
                return Err(invalid("duplicate repository path"));
            }
        }
        Ok(Self { vfs, files })
    }
    pub fn ensure_current(&self) -> Result<()> {
        self.vfs.ensure_current()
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
    pub shared: Option<PythonSyntax>,
}

/// Share only portable syntax across compiler tasks. Rust syntax contains
/// thread-local spans and remains in its originating frontend.
#[derive(Clone, Default)]
pub struct PythonSyntax(Arc<Mutex<Map<String, PythonFile>>>);

struct PythonFile {
    bytes: OnceCell<Result<Vec<u8>>>,
    python: Parsed<python::Module>,
}

impl PythonSyntax {
    fn take(&self, files: &mut Map<String, File>) {
        let mut guard = self.0.lock().unwrap_or_else(|e| e.into_inner());
        let previous = std::mem::take(&mut *guard);
        drop(guard);
        for (path, old) in previous {
            files.insert(path, File { bytes: old.bytes, python: old.python, ..Default::default() });
        }
    }

    fn retain(&self, files: &mut Map<String, File>) {
        // Cap retained source bytes per project. A concurrent compile can
        // proceed with a cold cache without waiting for a parser or a read.
        let mut budget = 1 << 20;
        let mut next = Map::new();
        files.retain(|path, file| {
            if file.python.get().is_none() {
                return true;
            }
            if let Some(Ok(bytes)) = file.bytes.get() {
                let cost = bytes.len() + path.len() + size_of::<PythonFile>();
                if cost <= budget {
                    budget -= cost;
                    next.insert(
                        path.clone(),
                        PythonFile {
                            bytes: std::mem::take(&mut file.bytes),
                            python: std::mem::take(&mut file.python),
                        },
                    );
                }
            }
            false
        });
        let mut guard = self.0.lock().unwrap_or_else(|e| e.into_inner());
        std::mem::swap(&mut *guard, &mut next);
    }
}

impl SourceCache {
    pub(crate) fn with_sources<T>(
        &mut self,
        vfs: &dyn Vfs,
        build: impl FnOnce(&Sources<'_>) -> Result<T>,
    ) -> Result<T> {
        let mut sources = Sources::new(vfs)?;
        if let Some(shared) = &self.shared {
            shared.take(&mut self.previous);
        }
        for (path, old) in std::mem::take(&mut self.previous) {
            vfs.ensure_current()?;
            let Some(current) = sources.files.get_mut(&path) else { continue };
            let bytes = current.bytes.get_or_init(|| vfs.read(&path));
            if bytes.is_ok() && old.bytes.get() == Some(bytes) {
                *current = old;
            }
        }
        let result = build(&sources);
        sources.files.retain(|_, f| f.python.get().is_some() || f.rust.get().is_some());
        if let Some(shared) = &self.shared {
            shared.retain(&mut sources.files);
        }
        self.previous = sources.files;
        vfs.ensure_current()?;
        result
    }
}
