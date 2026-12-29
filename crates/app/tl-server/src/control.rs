//! Sealed documents that all replicas of the server share: tokens and secrets. A replica keeps no copy that
//! others must know about, only what it read less than a second ago.
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use serde::{Serialize, de::DeserializeOwned};
use tl_core::{Result, invalid, runtime};
use tl_engine::ProjectStore;
use tokio::time::Instant;

use crate::sealing::{Kek, Wiped};

/// How long a replica may miss a change that another one made, such as a revocation.
const FRESH: Duration = Duration::from_secs(1);
const ATTEMPTS: usize = 16;
const MAX_BYTES: usize = 8 << 20;

/// What a store holds under one name, and the version that `swap` compares with.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Stored {
    pub body: Option<Bytes>,
    pub version: Option<String>,
}

/// Where the control documents are, such as the refs of a store. It only sees sealed bytes.
#[async_trait]
pub trait ControlStore: Send + Sync {
    /// Read a document, or return `None` if it still has the version `known`, such as with `If-None-Match`.
    async fn read(&self, name: &str, known: Option<&str>) -> Result<Option<Stored>>;
    /// Replace the document if it still has this version. Returns whether it had.
    async fn swap(&self, name: &str, version: Option<&str>, body: Bytes) -> Result<bool>;
}

/// Documents beside the refs of a project.
#[async_trait]
impl ControlStore for ProjectStore {
    async fn read(&self, name: &str, known: Option<&str>) -> Result<Option<Stored>> {
        let found = self.document(name).await?;
        let same = known.is_some() && known == found.version.as_deref();
        Ok((!same).then_some(Stored { body: found.body, version: found.version }))
    }

    async fn swap(&self, name: &str, version: Option<&str>, body: Bytes) -> Result<bool> {
        self.swap_document(name, version, body).await
    }
}

/// What a replica remembers of a document.
struct Known<T> {
    /// Orders what was read. An answer is as old as its question.
    asked: Instant,
    /// The value was the current one then.
    fresh: Instant,
    /// `None` if it is not known, or if there is no document.
    version: Option<String>,
    value: Arc<T>,
}

/// One document, decoded.
pub(crate) struct Document<T> {
    store: Arc<dyn ControlStore>,
    kek: Kek,
    name: &'static str,
    /// Whose document it is. A copy in another project does not open.
    owner: String,
    known: Mutex<Option<Known<T>>>,
    /// Changes of this replica come one after another, so that the last one is what it remembers.
    changing: tokio::sync::Mutex<()>,
}

impl<T: Serialize + DeserializeOwned + Default> Document<T> {
    pub fn new(store: Arc<dyn ControlStore>, kek: Kek, name: &'static str, owner: String) -> Self {
        Self { store, kek, name, owner, known: Mutex::default(), changing: Default::default() }
    }

    pub async fn read(&self) -> Result<Arc<T>> {
        let before = {
            let known = self.known.lock().unwrap_or_else(PoisonError::into_inner);
            match &*known {
                Some(known) if known.fresh.elapsed() < FRESH => return Ok(known.value.clone()),
                known => known.as_ref().map(|known| (known.version.clone(), known.value.clone())),
            }
        };
        let before = before.and_then(|(version, value)| Some((version?, value)));
        let asked = Instant::now();
        let found = self.store.read(self.name, before.as_ref().map(|(version, _)| version.as_str())).await?;
        let (version, value) = match (found, before) {
            // It has not changed, so nothing is opened again.
            (None, Some((version, value))) => (Some(version), value),
            (found, _) => {
                let found = found.unwrap_or_default();
                (found.version.clone(), Arc::new(self.decode(&found)?))
            }
        };
        let mut known = self.known.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(newer) = known.as_ref().filter(|known| known.asked > asked) {
            return Ok(newer.value.clone());
        }
        *known = Some(Known { asked, fresh: asked, version, value: value.clone() });
        Ok(value)
    }

    /// Change the document. `change` runs again when another replica was faster.
    pub async fn update<R>(&self, change: impl Fn(&mut T) -> Result<R>) -> Result<R> {
        let _turn = self.changing.lock().await;
        for _ in 0..ATTEMPTS {
            let stored = self.store.read(self.name, None).await?.unwrap_or_default();
            let mut value = self.decode(&stored)?;
            let result = change(&mut value)?;
            let plain = Wiped::from(serde_json::to_vec(&value).map_err(runtime)?);
            if plain.len() > MAX_BYTES {
                return Err(invalid(format!("the {} of this server take too much space", self.name)));
            }
            let sealed = self.kek.seal(self.name, &self.owner, &plain)?;
            let fresh = Instant::now();
            if self.store.swap(self.name, stored.version.as_deref(), sealed.into()).await? {
                // Whoever asks from now on sees the change. An answer that is still under way does not undo it.
                let known = Known { asked: Instant::now(), fresh, version: None, value: Arc::new(value) };
                *self.known.lock().unwrap_or_else(PoisonError::into_inner) = Some(known);
                return Ok(result);
            }
        }
        Err(runtime(format!("the {} of this server keep changing", self.name)))
    }

    fn decode(&self, stored: &Stored) -> Result<T> {
        let Some(body) = &stored.body else { return Ok(T::default()) };
        let plain = self.kek.open(self.name, &self.owner, body)?;
        // The error of the decoder could quote what it read.
        serde_json::from_slice(&plain).map_err(|_| runtime(format!("the stored {} are damaged", self.name)))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicU32, Ordering::SeqCst};

    use tl_core::Map;
    use tokio::sync::Semaphore;

    use super::*;

    /// Answers with what it has when a reader asks, but only once it may.
    struct Slow {
        body: Mutex<(u32, Bytes)>,
        gate: Semaphore,
        sent: AtomicU32,
    }

    #[async_trait]
    impl ControlStore for Slow {
        async fn read(&self, _: &str, known: Option<&str>) -> Result<Option<Stored>> {
            let (version, body) = self.body.lock().unwrap().clone();
            self.gate.acquire().await.unwrap().forget();
            if known == Some(&version.to_string()) {
                return Ok(None);
            }
            self.sent.fetch_add(1, SeqCst);
            Ok(Some(Stored { body: Some(body), version: Some(version.to_string()) }))
        }

        async fn swap(&self, _: &str, version: Option<&str>, body: Bytes) -> Result<bool> {
            let mut known = self.body.lock().unwrap();
            assert_eq!(version, Some(&*known.0.to_string()));
            *known = (known.0 + 1, body);
            Ok(true)
        }
    }

    type Names = Map<String, u32>;

    fn slow() -> (Arc<Slow>, Document<Names>) {
        let kek = Kek::new(&[7; 32]);
        let body = kek.seal("tokens", "o", b"{\"old\":1}").unwrap();
        let store = Slow { body: Mutex::new((1, body.into())), gate: Semaphore::new(0), sent: 0.into() };
        let store = Arc::new(store);
        (store.clone(), Document::new(store, kek, "tokens", "o".into()))
    }

    #[tokio::test]
    async fn a_late_answer_does_not_bring_back_what_was_removed() {
        let (store, document) = slow();
        let late = async {
            let read = document.read();
            tokio::pin!(read);
            assert!(futures::poll!(&mut read).is_pending(), "it has the old document, which is under way");
            // One for each reader. The first one gets its answer only after the change.
            store.gate.add_permits(2);
            document
                .update(|names| {
                    names.clear();
                    Ok(())
                })
                .await
                .unwrap();
            read.await.unwrap()
        };
        assert!(late.await.is_empty());
        assert!(document.read().await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn a_document_that_stays_the_same_is_opened_once() {
        let (store, document) = slow();
        store.gate.add_permits(10);
        let first = document.read().await.unwrap();
        document.known.lock().unwrap().as_mut().unwrap().fresh -= FRESH;
        let again = document.read().await.unwrap();
        assert!(Arc::ptr_eq(&first, &again));
        assert_eq!((store.sent.load(SeqCst), store.gate.available_permits()), (1, 8));
    }
}
