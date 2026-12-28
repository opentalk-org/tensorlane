//! A single compilation owns the listing, source bytes and parsed modules.
//! Import reachability and symbol hashes still belong to each inspection.
use super::{Error, Result, Set, Vfs, invalid, python};
use std::{
    cell::OnceCell,
    sync::{Arc, Mutex},
};

type Parsed<T, E = Error> = OnceCell<Box<std::result::Result<T, E>>>;
type PythonModule = Parsed<python::Module, (usize, Error)>;

#[derive(Default)]
struct File {
    python: PythonModule,
    rust: Parsed<syn::File>,
    toml: Parsed<toml::Value>,
}

pub struct Sources<'a> {
    snapshot: tl_source::Snapshot<'a>,
    files: Vec<File>,
    // This proof depends on current .tlane declarations. It cannot be
    // carried over with the path-local File syntax cache.
    generated: OnceCell<Set<String>>,
    #[cfg(any(test, feature = "parse-counts"))]
    parses: std::cell::RefCell<tl_core::Map<String, usize>>,
}

fn parsed<T, E: Clone>(
    cell: &Parsed<T, E>,
    load: impl FnOnce() -> std::result::Result<T, E>,
) -> std::result::Result<&T, E> {
    cell.get_or_init(|| Box::new(load())).as_ref().as_ref().map_err(Clone::clone)
}

impl<'a> std::ops::Deref for Sources<'a> {
    type Target = tl_source::Snapshot<'a>;
    fn deref(&self) -> &Self::Target {
        &self.snapshot
    }
}

impl<'a> Sources<'a> {
    fn file(&self, path: &str) -> Result<&File> {
        Ok(&self.files[self.index(path)?])
    }
    pub fn new(vfs: &'a dyn Vfs) -> Result<Self> {
        let snapshot = tl_source::Snapshot::new(vfs)?;
        let files = std::iter::repeat_with(File::default).take(snapshot.paths().len()).collect();
        Ok(Self {
            snapshot,
            files,
            generated: OnceCell::new(),
            #[cfg(any(test, feature = "parse-counts"))]
            parses: Default::default(),
        })
    }
    pub fn verified_outputs(&self, files: Set<String>) -> Result<()> {
        self.generated.set(files).map_err(|_| invalid("generated files already verified"))
    }
    pub(crate) fn is_generated(&self, path: &str) -> bool {
        self.generated.get().is_some_and(|files| files.contains(path))
    }
    #[cfg(any(test, feature = "parse-counts"))]
    pub fn parsing(&self, path: &str) {
        *self.parses.borrow_mut().entry(path.to_owned()).or_default() += 1;
    }
    pub(super) fn python(&self, path: &str) -> Result<&python::Module> {
        self.python_at(path).map_err(|(_, e)| e)
    }
    // A cached syntax error belongs to the same bytes as a cached AST.
    pub(super) fn python_at(&self, path: &str) -> std::result::Result<&python::Module, (usize, Error)> {
        let file = self.file(path).map_err(|e| (0, e))?;
        parsed(&file.python, || {
            let text = self.text(path).map_err(|e| (0, e))?;
            #[cfg(any(test, feature = "parse-counts"))]
            self.parsing(path);
            python::parse(text, path)
        })
    }
    pub(super) fn rust(&self, path: &str) -> Result<&syn::File> {
        parsed(&self.file(path)?.rust, || {
            let text = self.text(path)?;
            #[cfg(any(test, feature = "parse-counts"))]
            self.parsing(path);
            syn::parse_file(text).map_err(|e| invalid(format!("{path}: {e}")))
        })
    }
    pub(super) fn toml(&self, path: &str) -> Result<&toml::Value> {
        parsed(&self.file(path)?.toml, || crate::packages::decode_toml(self.text(path)?, path))
    }
}

/// Caller-owned syntax from one previous repository view. Parsed Python and
/// Rust are path-local. Nothing resolved against other files is retained.
#[derive(Default)]
pub struct SourceCache {
    previous: Vec<(String, Vec<u8>, File)>,
    pub shared: Option<PythonSyntax>,
    #[cfg(any(test, feature = "parse-counts"))]
    pub parses: tl_core::Map<String, usize>,
}

/// Share only portable syntax across compiler tasks. Rust syntax contains
/// thread-local spans and remains in its originating frontend.
#[derive(Clone, Default)]
pub struct PythonSyntax(Arc<Mutex<Vec<PythonFile>>>);

struct PythonFile {
    path: String,
    bytes: Vec<u8>,
    python: PythonModule,
}

impl SourceCache {
    pub fn open<'a>(&mut self, vfs: &'a dyn Vfs) -> Result<Sources<'a>> {
        let mut sources = Sources::new(vfs)?;
        if let Some(shared) = &self.shared {
            // Do not hold a project lock during a read or a parse.
            let previous = std::mem::take(&mut *shared.0.lock().unwrap_or_else(|e| e.into_inner()));
            self.previous.extend(
                previous
                    .into_iter()
                    .map(|old| (old.path, old.bytes, File { python: old.python, ..Default::default() })),
            );
        }
        for (path, bytes, old) in self.previous.drain(..) {
            vfs.ensure_current()?;
            if sources.bytes(&path).is_ok_and(|current| current == bytes) {
                let index = sources.index(&path)?;
                sources.files[index] = old;
            }
        }
        Ok(sources)
    }

    /// Return other source buffers to the caller for its own syntax cache.
    pub fn retain(&mut self, mut sources: Sources<'_>, mut other: impl FnMut(&str, Vec<u8>)) {
        #[cfg(any(test, feature = "parse-counts"))]
        {
            self.parses = sources.parses.into_inner();
        }
        let mut budget = 1 << 20;
        let mut next = Vec::new();
        for (path, index, bytes) in sources.snapshot.into_loaded() {
            let file = std::mem::take(&mut sources.files[index]);
            if self.shared.is_some() && file.python.get().is_some() {
                let cost = path.len() + bytes.len() + size_of::<PythonFile>();
                if cost <= budget {
                    budget -= cost;
                    next.push(PythonFile { path, bytes, python: file.python });
                }
            } else if file.python.get().is_some() || file.rust.get().is_some() {
                self.previous.push((path, bytes, file));
            } else {
                other(&path, bytes);
            }
        }
        if let Some(shared) = &self.shared {
            std::mem::swap(&mut *shared.0.lock().unwrap_or_else(|e| e.into_inner()), &mut next);
        }
    }
}
