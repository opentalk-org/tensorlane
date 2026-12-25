//! Storage accounting for the Workbench: what the store holds, what its
//! cleanup rule would free now, every table with its versions, and past
//! collections.
//!
//! An answer walks the history once and is reused while the catalog revision
//! is unchanged, for at most a minute because a rule depends on time.
use super::{
    Project,
    branches::{now_s, superseded::Codes},
};
use serde_json::{Value, json};
use std::sync::{Arc, Mutex};
use tl_core::{Map, Result, runtime};
use tl_pack::ArtifactReader;
use tl_run::Caller;
use tl_store::{Retirement, Store, Usage};
mod tables;

const OUTPUTS_PER_COMMIT: usize = 4096;
/// Commits whose evicted outputs stay cached at one catalog revision.
const EVICTED_CACHE: usize = 32;
const ANSWER_S: u64 = 60;

#[derive(Default)]
struct Cache {
    answer: Option<(u64, String, u64, Value)>,
    evicted: Map<(String, u64), Value>,
}

/// Owned by the project; shared by every Workbench window on it.
#[derive(Clone, Default)]
pub(crate) struct Accounting {
    cache: Arc<Mutex<Cache>>,
    pub(super) codes: Codes,
}

impl<S> Project<S>
where
    Store<S>: ArtifactReader + Usage + Clone + Send + 'static,
{
    /// The stored outputs of `commit` that collection withdrew, with the
    /// time, reason and principal of the collection when it was noted.
    /// Cached per catalog revision: the Workbench asks on every state load.
    pub async fn evicted(&self, caller: &Caller, commit: String) -> Result<Value> {
        self.authorize(caller)?;
        let store = self.store.clone();
        let cache = self.accounting.cache.clone();
        tokio::task::spawn_blocking(move || {
            let key = (commit, store.collector().accounting_stamp()?.0);
            if let Some(found) = cache.lock().map_err(runtime)?.evicted.get(&key) {
                return Ok(found.clone());
            }
            let (evicted, truncated) = store.history().evicted(&key.0, OUTPUTS_PER_COMMIT)?;
            let answer = json!({"evicted": evicted, "truncated": truncated});
            let mut cached = cache.lock().map_err(runtime)?;
            cached.evicted.retain(|(_, at), _| *at == key.1);
            if cached.evicted.len() >= EVICTED_CACHE {
                cached.evicted.clear();
            }
            cached.evicted.insert(key, answer.clone());
            Ok(answer)
        })
        .await
        .map_err(runtime)?
    }

    /// The Storage page answer: `stored` bytes, the `policy` and when it runs
    /// by itself (`auto`), what it would `free` now, `tables` with their
    /// versions, and past `collections`.
    pub async fn storage_usage(&self, caller: &Caller, branch: String) -> Result<Value>
    where
        Store<S>: Retirement,
    {
        self.authorize(caller)?;
        let store = self.store.clone();
        let accounting = self.accounting.clone();
        let repository = self.archives();
        let can_delete = self.cleanup.is_some();
        tokio::task::spawn_blocking(move || {
            let (revision, now) = (store.collector().accounting_stamp()?.0, now_s()?);
            if let Some((at, of, made, answer)) = &accounting.cache.lock().map_err(runtime)?.answer
                && (*at, of) == (revision, &branch)
                && now.saturating_sub(*made) < ANSWER_S
            {
                return Ok(answer.clone());
            }
            let mut answer = tables::account(&store, &repository, &accounting.codes, &branch, now)?;
            answer["can_delete"] = json!(can_delete);
            if !answer["free"].is_null() {
                answer["free"]["stamp"] = json!(revision);
            }
            accounting.cache.lock().map_err(runtime)?.answer = Some((revision, branch, now, answer.clone()));
            Ok(answer)
        })
        .await
        .map_err(runtime)?
    }
}
