//! Code that requests for one project compile once. Errors are not kept, since reading Git may fail once and work the
//! next time.
use std::collections::VecDeque;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use tl_core::{Hash, Result};
use tl_server::Frozen;

/// Commits that are kept. A comparison looks at two.
const COMMITS: usize = 4;

/// What was compiled. Equal keys mean equal code.
#[derive(Clone, PartialEq, Eq)]
pub(super) enum Key {
    /// A checkout by its fingerprint.
    Checkout(Hash),
    /// A commit with the dependencies that it pins.
    Commit(String),
}

#[derive(Default)]
pub struct Compiled(Mutex<Known<Frozen>>);

struct Known<T> {
    /// The checkout that was compiled last, which most requests ask for again.
    checkout: Option<(Key, T)>,
    /// The one used last is at the back.
    commits: VecDeque<(Key, T)>,
    /// What is compiled now, and how many requests wait for each. None of it is forgotten while somebody does.
    compiling: Vec<Compiling<T>>,
}

struct Compiling<T> {
    key: Key,
    slot: Slot<T>,
    waiting: usize,
}

/// The answer of one compilation, once that worked. Whoever compiles holds the lock.
type Slot<T> = Arc<Mutex<Option<T>>>;

impl<T> Default for Known<T> {
    fn default() -> Self {
        Self { checkout: None, commits: VecDeque::new(), compiling: Vec::new() }
    }
}

impl Compiled {
    /// Whoever asks for the same meanwhile waits for the compilation instead of repeating it. Nobody else does.
    pub(super) fn get(&self, key: Key, compile: impl FnOnce() -> Result<Frozen>) -> Result<Frozen> {
        once(&self.0, key, compile)
    }
}

fn once<T: Clone>(known: &Mutex<Known<T>>, key: Key, compile: impl FnOnce() -> Result<T>) -> Result<T> {
    let slot = {
        let mut known = locked(known);
        if let Some(found) = known.find(&key) {
            return Ok(found);
        }
        known.wait(&key)
    };
    let _waiting = Waiting { known, key: &key };
    let mut answer = locked(&slot);
    if let Some(found) = &*answer {
        return Ok(found.clone());
    }
    let found = answer.insert(compile()?).clone();
    locked(known).keep(key.clone(), found.clone());
    Ok(found)
}

impl<T: Clone> Known<T> {
    fn find(&mut self, key: &Key) -> Option<T> {
        if let Some((_, found)) = self.checkout.as_ref().filter(|(known, _)| known == key) {
            return Some(found.clone());
        }
        let used = self.commits.iter().position(|(known, _)| known == key)?;
        let used = self.commits.remove(used)?;
        let found = used.1.clone();
        self.commits.push_back(used);
        Some(found)
    }

    fn wait(&mut self, key: &Key) -> Slot<T> {
        if let Some(under_way) = self.compiling.iter_mut().find(|other| other.key == *key) {
            under_way.waiting += 1;
            return under_way.slot.clone();
        }
        let slot = Slot::default();
        self.compiling.push(Compiling { key: key.clone(), slot: slot.clone(), waiting: 1 });
        slot
    }

    fn keep(&mut self, key: Key, found: T) {
        if matches!(key, Key::Checkout(_)) {
            self.checkout = Some((key, found));
            return;
        }
        if self.commits.len() == COMMITS {
            self.commits.pop_front();
        }
        self.commits.push_back((key, found));
    }
}

/// A request that waits for a compilation or does it, until it returns, fails or panics.
struct Waiting<'a, T> {
    known: &'a Mutex<Known<T>>,
    key: &'a Key,
}

impl<T> Drop for Waiting<'_, T> {
    fn drop(&mut self) {
        locked(self.known).compiling.retain_mut(|under_way| {
            under_way.waiting -= usize::from(under_way.key == *self.key);
            under_way.waiting > 0
        });
    }
}

/// A panic leaves nothing half done behind these locks.
fn locked<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

#[cfg(test)]
mod tests {
    use std::sync::Barrier;
    use std::sync::mpsc::{Receiver, channel};
    use std::thread::Scope;

    use super::*;

    fn commit(n: usize) -> Key {
        Key::Commit(format!("{n:040x}"))
    }

    fn kept(known: &Mutex<Known<usize>>, key: Key) -> usize {
        once(known, key, || panic!("compiled again")).unwrap()
    }

    /// Compile `key` on a thread of its own, which is under way with the return and ends with the sender.
    fn busy<'scope>(
        scope: &'scope Scope<'scope, '_>,
        known: &'scope Mutex<Known<usize>>,
        key: Key,
        end: Receiver<Result<usize>>,
    ) -> std::thread::ScopedJoinHandle<'scope, Result<usize>> {
        let started = Arc::new(Barrier::new(2));
        let begins = started.clone();
        let thread = scope.spawn(move || {
            once(known, key, || {
                begins.wait();
                end.recv().unwrap()
            })
        });
        started.wait();
        thread
    }

    fn waiting(known: &Mutex<Known<usize>>, key: &Key, count: usize) {
        while !locked(known).compiling.iter().any(|other| other.key == *key && other.waiting == count) {
            std::thread::yield_now();
        }
    }

    #[test]
    fn only_the_last_commits_are_kept() {
        let known = Mutex::default();
        for n in 1..=COMMITS {
            assert_eq!(once(&known, commit(n), || Ok(n)).unwrap(), n);
        }
        // It was used last now, so the second is the one that goes.
        assert_eq!(kept(&known, commit(1)), 1);
        once(&known, commit(9), || Ok(9)).unwrap();
        assert_eq!(kept(&known, commit(1)), 1);
        assert_eq!(once(&known, commit(2), || Ok(20)).unwrap(), 20);
        once(&known, Key::Checkout("a".into()), || Ok(30)).unwrap();
        assert_eq!(kept(&known, Key::Checkout("a".into())), 30);
        let known = locked(&known);
        assert_eq!((known.commits.len(), known.compiling.len()), (COMMITS, 0));
    }

    #[test]
    fn a_compilation_is_not_repeated_while_others_push_it_out() {
        let known = Mutex::default();
        let (end, ends) = channel();
        std::thread::scope(|scope| {
            let first = busy(scope, &known, commit(1), ends);
            for n in 2..=COMMITS + 3 {
                assert_eq!(once(&known, commit(n), || Ok(n)).unwrap(), n);
            }
            let again = scope.spawn(|| kept(&known, commit(1)));
            waiting(&known, &commit(1), 2);
            end.send(Ok(1)).unwrap();
            assert_eq!((first.join().unwrap().unwrap(), again.join().unwrap()), (1, 1));
        });
        assert_eq!(kept(&known, commit(1)), 1);
        assert!(locked(&known).compiling.is_empty());
    }

    #[test]
    fn different_checkouts_do_not_wait_for_each_other() {
        let known = Mutex::default();
        let (end, ends) = channel();
        std::thread::scope(|scope| {
            let old = busy(scope, &known, Key::Checkout("old".into()), ends);
            assert_eq!(once(&known, Key::Checkout("new".into()), || Ok(2)).unwrap(), 2);
            assert_eq!(kept(&known, Key::Checkout("new".into())), 2);
            end.send(Ok(1)).unwrap();
            assert_eq!(old.join().unwrap().unwrap(), 1);
        });
    }

    #[test]
    fn a_failure_or_a_panic_is_not_kept() {
        let known = Mutex::default();
        let (end, ends) = channel();
        std::thread::scope(|scope| {
            let failed = busy(scope, &known, commit(1), ends);
            // Whoever waited tries itself.
            let next = scope.spawn(|| once(&known, commit(1), || panic!("asked")));
            waiting(&known, &commit(1), 2);
            end.send(Err(tl_core::invalid("asked"))).unwrap();
            assert!(failed.join().unwrap().is_err() && next.join().is_err());
        });
        assert!(locked(&known).compiling.is_empty());
        assert_eq!(once(&known, commit(1), || Ok(1)).unwrap(), 1);
    }
}
