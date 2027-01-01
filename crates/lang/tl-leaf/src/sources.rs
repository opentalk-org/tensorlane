//! A single compilation owns the listing, source bytes and parsed modules.
//! Import reachability and symbol hashes still belong to each inspection.
use super::{
    Error, Hash, Map, Result, Set, Vfs, invalid,
    pixilock::PixiLock,
    pylock::{self, PyLock},
    python, validate_manifest,
};
use std::{
    cell::{OnceCell, RefCell},
    iter,
    panic::resume_unwind,
    rc::Rc,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    thread,
};

type Parsed<T, E = Error> = OnceCell<Box<std::result::Result<T, E>>>;
type PythonModule = Parsed<python::Module, (usize, Error)>;

/// The stack of a thread that parses: the main thread's usual one.
const STACK: usize = 8 << 20;
/// Threads that parse at once. Each keeps the syntax of its files, and more of them wait for memory.
const PARSERS: usize = 8;

#[derive(Default)]
struct File {
    python: PythonModule,
    rust: Parsed<syn::File>,
    toml: Parsed<toml::Value>,
    /// What every operation asks of a manifest or a lock again.
    manifest: Parsed<()>,
    pyproject: OnceCell<Hash>,
    pylock: Parsed<PyLock>,
    pixilock: Parsed<PixiLock>,
}

pub struct Sources<'a> {
    snapshot: tl_source::Snapshot<'a>,
    files: Vec<File>,
    // This proof depends on current .tlane declarations. It cannot be
    // carried over with the path-local File syntax cache.
    generated: OnceCell<Set<String>>,
    /// What each statement of a module touches on import, by file and place. It
    /// depends on the modules it imports, so it cannot be carried over either.
    touched: RefCell<Map<String, Map<usize, Rc<python::Touched>>>>,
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
        let files = iter::repeat_with(File::default).take(snapshot.paths().len()).collect();
        Ok(Self {
            snapshot,
            files,
            generated: OnceCell::new(),
            touched: Default::default(),
            #[cfg(any(test, feature = "parse-counts"))]
            parses: Default::default(),
        })
    }
    /// A check that is repeated over the same files finds the same ones.
    pub fn verified_outputs(&self, files: Set<String>) -> Result<()> {
        match self.generated.get() {
            Some(known) if *known == files => Ok(()),
            _ => self.generated.set(files).map_err(|_| invalid("generated files already verified")),
        }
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
    /// Parse all Python at once: a file parses alone, and most of a check is that.
    /// One that cannot be read is left to whoever asks for it. A withdrawn snapshot stops
    /// every thread before its next file, and nothing is kept.
    pub(super) fn parse_python(&self) -> Result<()> {
        let unread = |path: &&String| {
            (path.ends_with(".py") || path.ends_with(".pyi"))
                && self.file(path).is_ok_and(|file| file.python.get().is_none())
        };
        let mut texts = Vec::new();
        for path in self.paths().filter(unread) {
            self.ensure_current()?;
            texts.extend(self.text(path).ok().map(|text| (path.as_str(), text)));
        }
        let (next, withdrawn) = (AtomicUsize::new(0), AtomicBool::new(false));
        let take = || {
            let index = (!withdrawn.load(Ordering::Relaxed)).then(|| next.fetch_add(1, Ordering::Relaxed))?;
            texts.get(index).copied()
        };
        let parse = |(path, text)| (path, python::parse(text, path));
        let threads = thread::available_parallelism().map_or(1, usize::from).min(PARSERS).min(texts.len());
        let modules = thread::scope(|scope| {
            // Nested code recurses as deep here as on the main thread. A thread that the system
            // refuses is no loss, since the others and this one take its files.
            let work = || iter::from_fn(take).map(parse).collect::<Vec<_>>();
            let start = |_| thread::Builder::new().stack_size(STACK).spawn_scoped(scope, work).ok();
            let others = (1..threads).filter_map(start).collect::<Vec<_>>();
            // Only this thread may ask the snapshot, so it asks for all of them.
            let current = || {
                let current = self.ensure_current();
                withdrawn.fetch_or(current.is_err(), Ordering::Relaxed);
                current
            };
            let own = iter::from_fn(|| current().map(|()| take()).transpose());
            let mut found = own.map(|file| file.map(parse)).collect::<Result<Vec<_>>>();
            for other in others {
                let parsed = other.join().unwrap_or_else(|panic| resume_unwind(panic));
                if let Ok(found) = &mut found {
                    found.extend(parsed);
                }
            }
            found
        })?;
        for (path, module) in modules {
            #[cfg(any(test, feature = "parse-counts"))]
            self.parsing(path);
            if let Ok(file) = self.file(path) {
                let _ = file.python.set(Box::new(module));
            }
        }
        Ok(())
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
    /// Many operations reach the same statement, and it touches the same for each.
    pub(super) fn touched(
        &self,
        file: &str,
        place: usize,
        find: impl FnOnce() -> python::Touched,
    ) -> Rc<python::Touched> {
        if let Some(known) = self.touched.borrow().get(file).and_then(|parts| parts.get(&place)) {
            return known.clone();
        }
        let found = Rc::new(find());
        self.touched.borrow_mut().entry(file.to_owned()).or_default().insert(place, found.clone());
        found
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
    /// A TOML file whose references stay in its own repository.
    pub(super) fn manifest(&self, path: &str) -> Result<&toml::Value> {
        let value = self.toml(path)?;
        parsed(&self.file(path)?.manifest, || validate_manifest(path, value))?;
        Ok(value)
    }
    pub(super) fn pyproject_hash(&self, path: &str) -> Result<&Hash> {
        let value = self.manifest(path)?;
        Ok(self.file(path)?.pyproject.get_or_init(|| pylock::pyproject_hash(value)))
    }
    pub(super) fn pylock(&self, path: &str) -> Result<&PyLock> {
        let value = self.manifest(path)?;
        parsed(&self.file(path)?.pylock, || PyLock::new(path, value))
    }
    pub(super) fn pixilock(&self, path: &str) -> Result<&PixiLock> {
        parsed(&self.file(path)?.pixilock, || PixiLock::new(path, self.text(path)?))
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
