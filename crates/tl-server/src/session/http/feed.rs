//! Input for a call that is already answering. A browser cannot send and
//! receive in one request, so each part of the input is a request of its own.
use super::parked::Holder;
use crate::session::actor::Fed;
use serde::Deserialize;
use serde_json::value::RawValue;
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex, PoisonError},
};
use tl_core::{Error, Result};
use tokio::sync::mpsc;

/// The route of these requests.
pub(super) const FEED: &str = "Feed";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Part {
    feed: String,
    #[serde(default)]
    values: Vec<Box<RawValue>>,
    #[serde(default)]
    end: bool,
}

type Open = BTreeMap<String, (Holder, mpsc::Sender<Fed>)>;

#[derive(Clone, Default)]
pub(crate) struct Feeds(Arc<Mutex<Open>>);

/// Closes the feed once its call ends.
pub(crate) struct Feed {
    feeds: Feeds,
    id: String,
}

impl Feed {
    pub(crate) fn id(&self) -> &str {
        &self.id
    }
}

impl Drop for Feed {
    fn drop(&mut self) {
        self.feeds.0.lock().unwrap_or_else(PoisonError::into_inner).remove(&self.id);
    }
}

impl Feeds {
    pub(super) fn open(&self, holder: Holder) -> Result<(Feed, mpsc::Receiver<Fed>)> {
        let id = crate::identity::token()?;
        // One part waits while the last one is used, which slows the caller.
        let (values, received) = mpsc::channel(1);
        self.0.lock().unwrap_or_else(PoisonError::into_inner).insert(id.clone(), (holder, values));
        Ok((Feed { feeds: self.clone(), id }, received))
    }

    /// False when the call wants no more, which is no failure.
    pub(super) async fn give(&self, part: Part, holder: &Holder) -> Result<bool> {
        let values = {
            let open = self.0.lock().unwrap_or_else(PoisonError::into_inner);
            match open.get(&part.feed) {
                Some((own, values)) if own == holder => values.clone(),
                Some(_) => return Err(Error::NotFound("no such input".into())),
                None => return Ok(false),
            }
        };
        if !part.values.is_empty() && values.send(Fed::Values(part.values)).await.is_err() {
            return Ok(false);
        }
        Ok(!part.end || values.send(Fed::End).await.is_ok())
    }
}
