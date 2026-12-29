//! Input for a call of an actor that is already answering. A browser cannot send and receive in one request, so
//! each part of the input is a request of its own. It has to reach the process that runs the call.
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use bytes::Bytes;
use futures::{FutureExt, StreamExt, stream};
use serde::Deserialize;
use serde_json::json;
use serde_json::value::RawValue;
use tl_api::Permission;
use tl_core::{Error, Map, Result, invalid, runtime};
use tl_engine::{ActorInvoke, Feed};
use tl_run::{Caller, StoreId};
use tokio::sync::mpsc;
use tokio::time::timeout;

use super::Task;
use super::actor::{Session, exception, returned};
use crate::http::{Answer, record};
use crate::sealing::{hex, random};

/// The longest wait for the next value of a call.
const SILENCE: Duration = Duration::from_secs(300);
/// Results of a call that wait for a slow client.
const YIELDS: usize = 16;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Part {
    feed: String,
    #[serde(default)]
    values: Vec<Box<RawValue>>,
    #[serde(default)]
    end: bool,
}

/// Who opened a feed. Nobody else gives it anything.
#[derive(PartialEq, Eq)]
struct Holder(String, StoreId);

/// Whoever gives a part holds this until all of it is in, and the last part takes the sender away.
type Input = Arc<tokio::sync::Mutex<Option<mpsc::Sender<Vec<u8>>>>>;

type Open = Map<String, (Holder, Input)>;

/// The calls of this process that take input.
pub(crate) struct Feeds {
    /// Begins the name of each, so that another process can tell that it is not one of its own.
    process: String,
    open: Arc<Mutex<Open>>,
}

/// Closes a feed once its call is over.
struct Guard {
    open: Arc<Mutex<Open>>,
    id: String,
}

impl Drop for Guard {
    fn drop(&mut self) {
        self.open.lock().unwrap_or_else(PoisonError::into_inner).remove(&self.id);
    }
}

impl Feeds {
    pub fn new() -> Result<Self> {
        Ok(Self { process: hex(&random::<8>()?), open: Arc::default() })
    }

    fn open(&self, holder: Holder) -> Result<(Guard, mpsc::Receiver<Vec<u8>>)> {
        let id = format!("{}.{}", self.process, hex(&random::<16>()?));
        // One value waits while the last one is used, which slows the sender.
        let (values, received) = mpsc::channel(1);
        let input = Arc::new(tokio::sync::Mutex::new(Some(values)));
        self.open.lock().unwrap_or_else(PoisonError::into_inner).insert(id.clone(), (holder, input));
        Ok((Guard { open: self.open.clone(), id }, received))
    }

    /// Hand on a part. False when the call wants no more, which is no failure. Parts have an order that only their
    /// sender knows, so a part that comes before the last one is in is refused, and does not wait in memory.
    async fn give(&self, part: Part, holder: &Holder) -> Result<bool> {
        let missing = || Error::NotFound("no such input".into());
        if part.feed.split_once('.').is_none_or(|(process, _)| process != self.process) {
            return Err(missing());
        }
        let input = {
            let open = self.open.lock().unwrap_or_else(PoisonError::into_inner);
            match open.get(&part.feed) {
                Some((own, input)) if own == holder => input.clone(),
                Some(_) => return Err(missing()),
                None => return Ok(false),
            }
        };
        let busy =
            || invalid("the part of this input before this one is still on its way, wait for its answer");
        let mut input = input.try_lock().map_err(|_| busy())?;
        // The last part came while this one was on its way.
        let Some(values) = &*input else { return Ok(false) };
        for value in part.values {
            if values.send(value.get().into()).await.is_err() {
                return Ok(false);
            }
        }
        let wanted = !values.is_closed();
        if part.end {
            // The input is over once nobody can send to it.
            *input = None;
            self.open.lock().unwrap_or_else(PoisonError::into_inner).remove(&part.feed);
        }
        Ok(wanted)
    }
}

impl Task {
    fn holder(&self) -> Holder {
        Holder(self.entry.principal.clone(), self.entry.project.store.clone())
    }

    /// The next values for a call.
    pub async fn feed(&self, body: &Bytes) -> Result<Answer> {
        if !self.entry.access.allow.contains_key(&Permission::Call) {
            return Err(Error::PermissionDenied("this token does not allow call".into()));
        }
        let part = serde_json::from_slice(body).map_err(|error| invalid(format!("Feed: {error}")))?;
        let fed = self.server.feeds.give(part, &self.holder()).await?;
        Ok(Answer::complete(record("Fed", &fed)?))
    }

    /// A call whose argument `field` comes in parts. It names its feed first, and then answers while it runs. It
    /// ends with its client, and the actor then keeps the state that it had.
    pub(super) fn stream(
        &self,
        session: Session,
        caller: Caller,
        invoke: ActorInvoke,
        field: String,
    ) -> Result<Answer> {
        let (guard, values) = self.server.feeds.open(self.holder())?;
        let first = record("Feed", &json!(guard.id))?;
        let values = stream::unfold(Some(values), |values| async {
            let mut values = values?;
            match timeout(SILENCE, values.recv()).await {
                Ok(value) => Some((Ok(value?), Some(values))),
                Err(_) => Some((Err(runtime("the input of the call stopped coming")), None)),
            }
        });
        let (say, said) = mpsc::channel::<Result<Bytes>>(YIELDS);
        let speak = say.clone();
        let yields = move |value: Vec<u8>| {
            let say = speak.clone();
            let told = async move {
                let value: Box<RawValue> = serde_json::from_slice(&value).map_err(runtime)?;
                let line = record("Yield", &value)?.into();
                say.send(Ok(line)).await.map_err(|_| runtime("the caller of the actor left"))
            };
            told.boxed()
        };
        let feed = Feed { field, values: values.boxed(), yields: Box::new(yields) };
        let (task, engine) = (self.again(), self.entry.project.engine.clone());
        let work = async move {
            let end = async {
                let _open = guard;
                let mut said = match engine.feed_actor(&caller, invoke, feed).await {
                    // What it yielded is out already.
                    Ok(reply) => returned(&reply.payload, false)?,
                    Err(error) => exception(error)?,
                };
                said.extend(task.seal(&session)?);
                Ok(Bytes::from(said))
            };
            // Nobody listens to a client that left.
            let _left = say.send(end.await).await;
        };
        let said = stream::unfold(said, |mut said| async { Some((said.recv().await?, said)) });
        // The call runs as long as somebody reads the answer.
        let answer = stream::select(said.map(Some), stream::once(work).map(|()| None));
        let answer = answer.filter_map(std::future::ready);
        Ok(Answer::Open(stream::iter([Ok(first.into())]).chain(answer).boxed()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn part(feed: &str, values: &str, end: bool) -> Part {
        serde_json::from_str(&format!("{{\"feed\":\"{feed}\",\"values\":{values},\"end\":{end}}}")).unwrap()
    }

    fn holder(name: &str) -> Holder {
        Holder(name.into(), StoreId("s".into()))
    }

    #[tokio::test]
    async fn a_feed_takes_values_in_order_from_its_holder_only() {
        let feeds = Feeds::new().unwrap();
        let (guard, mut values) = feeds.open(holder("a")).unwrap();
        let own = holder("a");
        let give = feeds.give(part(&guard.id, "[1,{\"b\": 2}]", true), &own);
        let take = async { (values.recv().await, values.recv().await, values.recv().await) };
        let (given, taken) = tokio::join!(give, take);
        assert_eq!((given.unwrap(), taken), (true, (Some(b"1".into()), Some(b"{\"b\": 2}".into()), None)));
        assert!(!feeds.give(part(&guard.id, "[3]", false), &own).await.unwrap(), "it is over");

        let (guard, values) = feeds.open(holder("a")).unwrap();
        let other = feeds.give(part(&guard.id, "[1]", false), &holder("b")).await;
        assert!(matches!(other, Err(Error::NotFound(_))));
        let elsewhere = Feeds::new().unwrap().give(part(&guard.id, "[1]", false), &own).await;
        assert!(matches!(elsewhere, Err(Error::NotFound(_))), "values must not get lost in silence");
        drop(values);
        assert!(!feeds.give(part(&guard.id, "[1]", false), &own).await.unwrap(), "the call wants no more");
        drop(guard);
        assert!(feeds.open.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn parts_of_one_input_never_mix() {
        let feeds = Feeds::new().unwrap();
        let (guard, mut values) = feeds.open(holder("a")).unwrap();
        let own = holder("a");
        // It waits for room, since nobody takes the first value.
        let mut first = Box::pin(feeds.give(part(&guard.id, "[1,2,3]", true), &own));
        assert!((&mut first).now_or_never().is_none());
        for late in ["[4]", "[]"] {
            let refused = feeds.give(part(&guard.id, late, true), &own).await;
            assert!(matches!(refused, Err(Error::Definition(_))), "{refused:?}");
        }
        let input = feeds.open.lock().unwrap()[&guard.id].1.clone();
        let take = async {
            let mut taken = Vec::new();
            while let Some(value) = values.recv().await {
                taken.push(value);
            }
            taken
        };
        let (given, taken) = tokio::join!(first, take);
        assert_eq!((given.unwrap(), taken), (true, vec![b"1".to_vec(), b"2".to_vec(), b"3".to_vec()]));
        // One that found the input before its end has nothing to send to.
        assert!(input.try_lock().unwrap().is_none());

        // A sender that leaves in the middle of a part does not block the next one.
        let (guard, mut values) = feeds.open(holder("a")).unwrap();
        assert!(feeds.give(part(&guard.id, "[1,2]", false), &own).now_or_never().is_none());
        assert_eq!(values.recv().await, Some(b"1".to_vec()));
        assert!(feeds.give(part(&guard.id, "[3]", false), &own).await.unwrap());
        assert_eq!(values.recv().await, Some(b"3".to_vec()));
    }
}
