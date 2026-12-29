//! A warm actor. Its session is one handler at the owner that waits between
//! calls, and each request continues the one before it.
use crate::{
    Project,
    error::{Error, Kind, Result},
    runs::source,
    value::Exact,
    wire::{Answer, How, Record, lines, missing, new_key, split},
};
use futures::{Stream, StreamExt, future::BoxFuture};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::{Map, Value, value::RawValue};
use std::{collections::BTreeMap, sync::Arc};
use tl_api::{OpenActor, Operation};
use tokio::sync::{Mutex, OwnedMutexGuard};

/// Values sent in one request.
const PART: usize = 256;

/// Calls on one handle, and on its clones, keep their order.
#[derive(Clone)]
pub struct Actor {
    db: Project,
    name: String,
    at: Option<String>,
    commit: Option<String>,
    session: Arc<Mutex<Session>>,
}

/// Every use of a handle, also after `close`, has the same state.
struct Session {
    lifetime: String,
    /// Whether the lifetime has a state, None once a call was cut off.
    used: Option<bool>,
    next: Option<Box<RawValue>>,
    methods: BTreeMap<String, Method>,
}
impl Session {
    fn new() -> Arc<Mutex<Self>> {
        let methods = BTreeMap::new();
        Arc::new(Mutex::new(Session { lifetime: new_key(), used: Some(false), next: None, methods }))
    }
}
#[derive(Deserialize)]
struct Method {
    params: Vec<(String, Value, Value)>,
}

type Input = futures::stream::BoxStream<'static, Result<Box<RawValue>>>;

/// One call before it is made.
pub struct Call {
    actor: Actor,
    method: String,
    args: Result<Vec<Value>>,
    named: Result<Map<String, Value>>,
    input: Option<Input>,
}

fn exact<T: Serialize + ?Sized>(value: &T) -> Result<Value> {
    Ok(serde_json::to_value(Exact { value, refuse: true })?)
}

impl Actor {
    pub(crate) fn new(db: Project, name: &str) -> Self {
        let commit = db.commit.clone();
        Actor { db, name: name.into(), at: None, commit, session: Session::new() }
    }
    /// The branch it works on, instead of the project's. This is a new handle, with a state of its own.
    pub fn at(self, branch: impl Into<String>) -> Self {
        Actor { at: Some(branch.into()), session: Session::new(), ..self }
    }
    /// The version or Git commit whose code it runs. This is a new handle, with a state of its own.
    pub fn commit(self, commit: impl Into<String>) -> Self {
        Actor { commit: Some(commit.into()), session: Session::new(), ..self }
    }
    /// `args` is a tuple or a list, `()` for none.
    pub fn method(&self, method: &str, args: impl Serialize) -> Call {
        let args = exact(&args).and_then(|args| match args {
            Value::Null => Ok(Vec::new()),
            Value::Array(args) => Ok(args),
            _ => Err(Error::new(Kind::Definition, "arguments are a tuple or a list")),
        });
        Call { actor: self.clone(), method: method.into(), args, named: Ok(Map::new()), input: None }
    }
    pub async fn call<R: DeserializeOwned>(&self, method: &str, args: impl Serialize) -> Result<R> {
        self.method(method, args).result().await
    }
    /// The values a method yields.
    pub async fn stream<R: DeserializeOwned>(
        &self,
        method: &str,
        args: impl Serialize,
    ) -> Result<Yielded<R>> {
        self.method(method, args).stream().await
    }

    async fn open(&self, session: &mut Session) -> Result<()> {
        if session.next.is_some() {
            return Ok(());
        }
        let branch = match &self.at {
            Some(branch) => branch.clone(),
            None => self.db.at().await?,
        };
        let (name, body) = split(&Operation::OpenActor(Box::new(OpenActor {
            lifetime: session.lifetime.clone(),
            resume: session.used,
            name: self.name.clone(),
            source: source(self.commit.as_deref())?,
            branch: Some(branch),
            user_branch: None,
            locked: false,
        })))?;
        #[derive(Deserialize)]
        struct Opened {
            methods: BTreeMap<String, Method>,
        }
        let mut answer = self.db.wire.send(&name, body, How::default()).await?;
        while let Some((name, body)) = answer.next().await? {
            match name.as_str() {
                "Actor" => session.methods = serde_json::from_str::<Opened>(body.get())?.methods,
                "Continue" => session.next = Some(body),
                _ => {}
            }
        }
        session.next.is_some().then_some(()).ok_or_else(|| missing("Continue"))
    }

    pub async fn close(&self) -> Result<()> {
        let mut session = self.session.lock().await;
        let Some(next) = session.next.take() else { return Ok(()) };
        let body = lines(&[&next, &"Close"])?;
        let closed = async {
            self.db.wire.send("Continue", body, How::default()).await?.collect::<Value>("").await.map(drop)
        };
        match closed.await {
            // An idle session that made room is closed already.
            Err(error) if error.kind == Kind::NotFound => Ok(()),
            closed => closed,
        }
    }
}

impl Call {
    /// An argument after those of the call, by its name.
    pub fn named(mut self, name: &str, value: impl Serialize) -> Self {
        self.named = self.named.and_then(|mut named| {
            named.insert(name.into(), exact(&value)?);
            Ok(named)
        });
        self
    }
    /// The next argument, whose values are sent as they come.
    pub fn input<T: Serialize + 'static>(mut self, values: impl Stream<Item = T> + Send + 'static) -> Self {
        let encode = |value: T| Ok(serde_json::value::to_raw_value(&Exact { value: &value, refuse: true })?);
        self.input = Some(values.map(encode).boxed());
        self
    }
    pub async fn result<R: DeserializeOwned>(self) -> Result<R> {
        let mut values = self.stream::<serde::de::IgnoredAny>().await?;
        while let Some(value) = values.next().await {
            value?;
        }
        let returned = values.returned.take().ok_or_else(|| missing("Returned"))?;
        Ok(serde_json::from_str(returned.get())?)
    }
    /// The values the method yields.
    pub async fn stream<R: DeserializeOwned>(self) -> Result<Yielded<R>> {
        let (args, kwargs) = (self.args?, self.named?);
        let mut session = self.actor.session.clone().lock_owned().await;
        let waited = session.next.is_some();
        self.actor.open(&mut session).await?;
        let mut call = serde_json::json!({ "method": self.method, "kwargs": kwargs });
        if self.input.is_some() {
            let known = session.methods.get(&self.method).ok_or_else(|| {
                Error::new(Kind::NotFound, format!("the actor has no method {:?}", self.method))
            })?;
            let input = known.params.get(args.len()).map(|(name, ..)| name.clone());
            call["input"] =
                input.ok_or_else(|| Error::new(Kind::Definition, "the method takes no such input"))?.into();
        }
        call["args"] = args.into();
        let call = serde_json::value::to_raw_value(&serde_json::json!({ "Call": call }))?;
        let mut yielded = Yielded {
            answer: self.actor.send(&mut session, &call).await,
            actor: self.actor,
            session,
            input: self.input,
            feeding: None,
            first: None,
            returned: None,
            ended: false,
            of: std::marker::PhantomData,
        };
        let mut first = yielded.record().await;
        // A session that ended while it waited started nothing, so another one takes over.
        if waited && matches!(&first, Err(error) if error.kind == Kind::NotFound) {
            yielded.actor.open(&mut yielded.session).await?;
            yielded.answer = yielded.actor.send(&mut yielded.session, &call).await;
            first = yielded.record().await;
        }
        yielded.first = Some(first);
        Ok(yielded)
    }
}

impl Actor {
    async fn send(&self, session: &mut Session, call: &RawValue) -> Result<Answer> {
        let next = session.next.take().ok_or_else(|| missing("Continue"))?;
        session.used = session.used.filter(|used| *used);
        let body = lines(&[&next, &call])?;
        self.db.wire.send("Continue", body, How::default()).await
    }
}

/// What a method yields as it comes. Dropping it ends the call.
pub struct Yielded<R> {
    actor: Actor,
    session: OwnedMutexGuard<Session>,
    answer: Result<Answer>,
    input: Option<Input>,
    feeding: Option<BoxFuture<'static, Result<()>>>,
    first: Option<Result<Option<Record>>>,
    returned: Option<Box<RawValue>>,
    ended: bool,
    of: std::marker::PhantomData<fn() -> R>,
}

impl<R: DeserializeOwned> Yielded<R> {
    pub async fn next(&mut self) -> Option<Result<R>> {
        if self.ended {
            return None;
        }
        let next = self.advance().await.transpose();
        self.ended = !matches!(next, Some(Ok(_)));
        next
    }

    async fn advance(&mut self) -> Result<Option<R>> {
        #[derive(Deserialize)]
        struct Raised {
            r#type: String,
            message: String,
        }
        let mut raised = None;
        loop {
            let record = match self.first.take() {
                Some(first) => first,
                None => self.record().await,
            };
            let Some((name, body)) = record? else { break };
            if ["Returned", "Raised"].contains(&name.as_str()) {
                self.session.used = Some(true);
            }
            match name.as_str() {
                "Feed" => {
                    let input = self.input.take().ok_or_else(|| missing("input"))?;
                    self.feeding = Some(Box::pin(feed(self.actor.db.clone(), body, input)));
                }
                "Yield" => return Ok(Some(serde_json::from_str(body.get())?)),
                "Returned" => self.returned = Some(body),
                // The session goes on after it, so read how.
                "Raised" => raised = Some(serde_json::from_str::<Raised>(body.get())?),
                "Continue" => {
                    self.session.next = Some(body);
                    break;
                }
                _ => {}
            }
        }
        match raised {
            Some(error) => {
                Err(Error { raised: Some(error.r#type), ..Error::new(Kind::Actor, error.message) })
            }
            None => Ok(None),
        }
    }

    /// The next record, while the input is sent.
    async fn record(&mut self) -> Result<Option<Record>> {
        let answer = match &mut self.answer {
            Ok(answer) => answer,
            Err(error) => return Err(error.clone()),
        };
        let found = loop {
            let Some(feeding) = &mut self.feeding else { break answer.next().await };
            tokio::select! {
                biased;
                found = answer.next() => break found,
                fed = feeding => {
                    self.feeding = None;
                    // Input that fails ends the call, which would otherwise wait for more.
                    fed?;
                }
            }
        };
        // It ended in the middle of the call.
        found.map_err(|error| Error { may_have_happened: error.kind != Kind::NotFound, ..error })
    }
}

/// Send the values as they come, together where they come faster than they are sent.
async fn feed(db: Project, feed: Box<RawValue>, input: Input) -> Result<()> {
    #[derive(Serialize)]
    struct Part<'a> {
        feed: &'a RawValue,
        values: Vec<Box<RawValue>>,
        end: bool,
    }
    let mut parts = input.ready_chunks(PART);
    loop {
        let part = parts.next().await;
        let end = part.is_none();
        let values = part.unwrap_or_default().into_iter().collect::<Result<_>>()?;
        let body = serde_json::to_vec(&Part { feed: &feed, values, end })?;
        let wanted = db.wire.send("Feed", body, How::default()).await?.collect("Fed").await?.pop();
        if end || wanted != Some(true) {
            return Ok(());
        }
    }
}
