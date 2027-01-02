//! Refs that fail on demand.
use std::pin::Pin;
use std::sync::{Arc, Mutex, PoisonError};

use async_trait::async_trait;
use bytes::Bytes;
use tl_core::{Result, runtime};
use tl_refs::{ObjectRefs, RefListEntry, RefState, Refs};
use tl_types::CasToken;

use super::rig::objects;

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Fault {
    None,
    /// The request never arrives.
    Refuse,
    /// The request arrives, but its answer does not.
    Lose,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Verb {
    Get,
    Swap,
    Batch,
}

/// Work that the first read of a key with this prefix waits for.
type Before = (String, Pin<Box<dyn Future<Output = ()> + Send>>);

type Rule = Box<dyn FnMut(Verb, &str) -> Fault + Send>;

pub struct FaultyRefs {
    inner: ObjectRefs,
    rule: Mutex<Rule>,
    seen: Mutex<Vec<(Verb, String)>>,
    before: Mutex<Option<Before>>,
}

fn unreachable() -> tl_core::Error {
    runtime("the refs cannot be reached")
}

impl FaultyRefs {
    pub fn new(dir: &std::path::Path) -> Arc<Self> {
        let rule = Mutex::new(Box::new(|_: Verb, _: &str| Fault::None) as Rule);
        Arc::new(Self {
            inner: ObjectRefs::new(objects(dir)),
            rule,
            seen: Mutex::default(),
            before: Mutex::default(),
        })
    }

    /// Decide about every request from now on.
    pub fn rule(&self, rule: impl FnMut(Verb, &str) -> Fault + Send + 'static) {
        *self.rule.lock().unwrap_or_else(PoisonError::into_inner) = Box::new(rule);
    }

    /// Do `work` once, right before the next read of a key with this prefix.
    pub fn before(&self, prefix: &str, work: impl Future<Output = ()> + Send + 'static) {
        *self.before.lock().unwrap() = Some((prefix.to_owned(), Box::pin(work)));
    }

    /// Whether that work is still to be done.
    pub fn waits(&self) -> bool {
        self.before.lock().unwrap().is_some()
    }

    /// Requests for keys with this prefix since the last question.
    pub fn take(&self, prefix: &str) -> Vec<Verb> {
        let seen = std::mem::take(&mut *self.seen.lock().unwrap());
        seen.into_iter().filter(|(_, key)| key.starts_with(prefix)).map(|(verb, _)| verb).collect()
    }

    fn ask(&self, verb: Verb, key: &str) -> Result<Fault> {
        self.seen.lock().unwrap().push((verb, key.to_owned()));
        // A rule may panic to take down whoever asked, and the others go on.
        match (self.rule.lock().unwrap_or_else(PoisonError::into_inner))(verb, key) {
            Fault::Refuse => Err(unreachable()),
            fault => Ok(fault),
        }
    }
}

#[async_trait]
impl Refs for FaultyRefs {
    async fn get(&self, key: &str) -> Result<RefState> {
        self.ask(Verb::Get, key)?;
        let work = self.before.lock().unwrap().take_if(|(prefix, _)| key.starts_with(prefix.as_str()));
        if let Some((_, work)) = work {
            work.await;
        }
        self.inner.get(key).await
    }

    async fn swap(
        &self,
        key: &str,
        expected: Option<&CasToken>,
        value: Option<Bytes>,
    ) -> Result<Option<CasToken>> {
        let fault = self.ask(Verb::Swap, key)?;
        let done = self.inner.swap(key, expected, value).await;
        if fault == Fault::Lose { Err(unreachable()) } else { done }
    }

    async fn list(&self, prefix: &str, after: Option<&str>, limit: usize) -> Result<Vec<RefListEntry>> {
        self.inner.list(prefix, after, limit).await
    }

    async fn batch_get(&self, keys: &[&str]) -> Result<Vec<Option<Bytes>>> {
        self.ask(Verb::Batch, "refs/cache/")?;
        self.inner.batch_get(keys).await
    }

    async fn batch_put(&self, entries: &[(&str, Bytes)]) -> Result<()> {
        self.ask(Verb::Batch, "refs/cache/")?;
        self.inner.batch_put(entries).await
    }
}
