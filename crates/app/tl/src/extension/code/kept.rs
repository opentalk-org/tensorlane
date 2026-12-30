//! The last versions of the code that somebody asked about, compiled.
use std::collections::VecDeque;
use std::sync::{Arc, Condvar, Mutex, MutexGuard, OnceLock, PoisonError, Weak};

use tl_core::{Map, Result};
use tl_lang::Frontend;
use tl_leaf::Sources;
use tl_lsp::EditorSnapshot;
use tl_run::Preview;

use super::Validate;

/// Versions that are kept. A comparison looks at two.
pub(super) const VERSIONS: usize = 4;

/// Projects that this process compiles at once.
pub(super) static COMPILING: Slots = Slots { free: Mutex::new(4), freed: Condvar::new() };

/// Frozen code and what replaces its dependencies, by the hashes of their files: an edit makes another one.
type Frozen = (Preview, Map<String, Preview>);

/// What requests share.
#[derive(Clone, Default)]
pub struct Kept(Arc<Mutex<Versions>>);

#[derive(Default)]
struct Versions {
    /// The one used last is at the back.
    recent: VecDeque<(Frozen, Arc<Version>)>,
    /// Versions that made room for others while a batch still has them, perhaps to compile them.
    busy: Vec<(Frozen, Weak<Version>)>,
}

impl Kept {
    /// What is known of a version. This only looks it up, so it never waits for a compilation.
    pub(super) fn version(&self, code: Frozen) -> Arc<Version> {
        let mut versions = locked(&self.0);
        let Versions { recent, busy } = &mut *versions;
        busy.retain(|(_, version)| version.strong_count() > 0);
        let known = recent.iter().position(|(known, _)| *known == code).and_then(|at| recent.remove(at));
        let (code, version) = known.unwrap_or_else(|| {
            let at = busy.iter().position(|(known, _)| *known == code);
            let version = at.and_then(|at| busy.swap_remove(at).1.upgrade());
            (code, version.unwrap_or_default())
        });
        if recent.len() == VERSIONS
            && let Some((code, version)) = recent.pop_front()
            && Arc::strong_count(&version) > 1
        {
            busy.push((code, Arc::downgrade(&version)));
        }
        recent.push_back((code, version.clone()));
        version
    }
}

/// How many may do something at once. Others wait.
pub(super) struct Slots {
    free: Mutex<usize>,
    freed: Condvar,
}

/// One of them, until it is dropped.
pub(super) struct Slot<'a>(&'a Slots);

impl Slots {
    pub fn enter(&self) -> Slot<'_> {
        let free = self.freed.wait_while(locked(&self.free), |free| *free == 0);
        *free.unwrap_or_else(PoisonError::into_inner) -= 1;
        Slot(self)
    }
}

impl Drop for Slot<'_> {
    fn drop(&mut self) {
        *locked(&self.0.free) += 1;
        self.0.freed.notify_one();
    }
}

/// What is known of one version. Errors are not kept, since reading Git may fail once and work the next time.
#[derive(Default)]
pub(super) struct Version {
    /// Why it is too large to compile, if it is.
    excess: OnceLock<Option<String>>,
    compiled: Mutex<Option<EditorSnapshot>>,
}

impl Version {
    /// Why it is too large to compile, if it is, which `measure` finds out.
    pub fn excess(&self, measure: impl FnOnce() -> Result<Option<String>>) -> Result<Option<String>> {
        if let Some(known) = self.excess.get() {
            return Ok(known.clone());
        }
        measure().map(|excess| self.excess.get_or_init(|| excess).clone())
    }

    /// Its compilation, if there is one by now.
    pub fn known(&self) -> Option<EditorSnapshot> {
        self.compiled.try_lock().ok()?.clone()
    }

    /// Its one compilation. Whoever asks for the same version meanwhile waits for it instead of repeating it.
    pub fn compiled(&self, frontend: &Frontend<Validate>, files: &Sources<'_>) -> Result<EditorSnapshot> {
        let mut compiled = locked(&self.compiled);
        if let Some(known) = &*compiled {
            return Ok(known.clone());
        }
        let _slot = COMPILING.enter();
        Ok(compiled.insert(EditorSnapshot::compile(frontend, files)?).clone())
    }
}

/// A panic leaves nothing half done behind these locks.
fn locked<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

#[cfg(test)]
mod tests {
    use std::panic::{AssertUnwindSafe, catch_unwind};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::mpsc;

    use tl_run::GitRevision;
    use tl_source::InMemoryVfs;

    use super::*;

    fn code(n: usize) -> Frozen {
        (Preview::Tree(GitRevision::parse(&format!("{n:040x}")).unwrap()), Map::new())
    }

    fn frontend() -> Frontend<Validate> {
        Frontend::new(tl_sql::validate_view as Validate)
    }

    #[test]
    fn only_the_last_versions_are_kept() {
        let kept = Kept::default();
        let first = kept.version(code(1));
        for n in 2..=VERSIONS {
            kept.version(code(n));
        }
        // It was used last now, so the second is the one that goes.
        assert!(Arc::ptr_eq(&first, &kept.version(code(1))));
        let second = Arc::downgrade(&kept.version(code(2)));
        for n in 10..10 + VERSIONS {
            kept.version(code(n));
        }
        assert!(second.upgrade().is_none());
        // Somebody still has the first, so it is the same one for everybody.
        assert!(Arc::ptr_eq(&first, &kept.version(code(1))));
        for n in 20..20 + VERSIONS {
            kept.version(code(n));
        }
        let first = Arc::downgrade(&{ first });
        assert!(first.upgrade().is_none());
        kept.version(code(1));
        assert!(locked(&kept.0).busy.is_empty());
        assert_eq!(locked(&kept.0).recent.len(), VERSIONS);
    }

    #[test]
    fn a_dependency_with_other_code_makes_another_version() {
        let kept = Kept::default();
        let (source, _) = code(1);
        let replaced = |n| (source.clone(), Map::from([("dep".to_owned(), code(n).0)]));
        let one = kept.version(replaced(2));
        assert!(Arc::ptr_eq(&one, &kept.version(replaced(2))));
        assert!(!Arc::ptr_eq(&one, &kept.version(replaced(3))));
        assert!(!Arc::ptr_eq(&one, &kept.version(code(1))));
    }

    #[test]
    fn a_version_compiles_once_and_is_measured_until_that_works() {
        let mut files = InMemoryVfs::default();
        files.add("a.tlane", "let numbers = [1]\n");
        let version = Version::default();
        assert!(version.known().is_none());
        assert!(version.excess(|| Err(tl_core::invalid("Git failed"))).is_err());
        version.excess(|| Ok(None)).unwrap();
        version.excess(|| panic!("measured again")).unwrap();
        let one = version.compiled(&frontend(), &Sources::new(&files).unwrap()).unwrap();
        let none = InMemoryVfs::default();
        let other = version.compiled(&frontend(), &Sources::new(&none).unwrap()).unwrap();
        assert!(std::ptr::eq(one.compilation().unwrap(), other.compilation().unwrap()));
        assert!(version.known().is_some());
    }

    #[test]
    fn a_compilation_holds_up_nobody_who_asks_for_another_version() {
        let kept = Kept::default();
        let busy = kept.version(code(1));
        let compiling = locked(&busy.compiled);
        assert!(Arc::ptr_eq(&busy, &kept.version(code(1))));
        assert!(busy.known().is_none());
        assert!(
            kept.version(code(2))
                .compiled(&frontend(), &Sources::new(&InMemoryVfs::default()).unwrap())
                .is_ok()
        );
        drop(compiling);
    }

    /// Does something whenever its pipeline is read.
    struct Watched<F>(F);

    impl<F: Fn() -> Result<()>> tl_source::Vfs for Watched<F> {
        fn paths(&self) -> Vec<String> {
            vec!["a.tlane".into()]
        }
        fn read(&self, _: &str) -> Result<Vec<u8>> {
            (self.0)().map(|()| b"let numbers = [1]\n".to_vec())
        }
    }

    fn compile(version: &Version, read: impl Fn() -> Result<()>) -> Result<EditorSnapshot> {
        version.compiled(&frontend(), &Sources::new(&Watched(read)).unwrap())
    }

    #[test]
    fn requests_at_once_share_one_compilation_that_others_do_not_evict() {
        let (kept, reads) = (Kept::default(), AtomicUsize::new(0));
        let (started, starts) = mpsc::channel();
        let (go, wait) = mpsc::channel::<()>();
        std::thread::scope(|scope| {
            scope.spawn(|| {
                let (started, wait) = (started, wait);
                compile(&kept.version(code(1)), || {
                    reads.fetch_add(1, Ordering::Relaxed);
                    started.send(()).unwrap();
                    wait.recv().unwrap();
                    Ok(())
                })
                .unwrap();
            });
            starts.recv().unwrap();
            for n in 10..20 {
                kept.version(code(n));
            }
            let again = || compile(&kept.version(code(1)), || panic!("compiled again")).unwrap();
            let others: Vec<_> = (0..4).map(|_| scope.spawn(again)).collect();
            go.send(()).unwrap();
            others.into_iter().for_each(|other| assert!(other.join().unwrap().compilation().is_some()));
        });
        assert_eq!(reads.into_inner(), 1);
    }

    #[test]
    fn a_failed_or_panicked_compilation_is_not_kept() {
        let version = Version::default();
        let panicked = catch_unwind(AssertUnwindSafe(|| compile(&version, || panic!("lost"))));
        assert!(panicked.is_err());
        // Git reports its failures like this, and they say nothing about the code.
        assert!(compile(&version, || Err(tl_core::invalid("git cat-file failed"))).is_err());
        assert!(version.known().is_none());
        assert!(compile(&version, || Ok(())).unwrap().compilation().is_some());
    }

    #[test]
    fn only_so_many_compile_at_once() {
        let slots = Slots { free: Mutex::new(2), freed: Condvar::new() };
        let (now, most) = (AtomicUsize::new(0), AtomicUsize::new(0));
        std::thread::scope(|scope| {
            for _ in 0..8 {
                scope.spawn(|| {
                    let _slot = slots.enter();
                    most.fetch_max(now.fetch_add(1, Ordering::SeqCst) + 1, Ordering::SeqCst);
                    std::thread::sleep(std::time::Duration::from_millis(5));
                    now.fetch_sub(1, Ordering::SeqCst);
                });
            }
        });
        assert_eq!(most.into_inner(), 2);
        assert!(
            catch_unwind(AssertUnwindSafe(|| {
                let _slot = slots.enter();
                panic!("lost")
            }))
            .is_err()
        );
        assert_eq!(*locked(&slots.free), 2);
    }
}
