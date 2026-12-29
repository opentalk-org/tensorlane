//! One request and its answer as JSON lines. A stream that ends without its
//! final record is an error, never a short result.
use crate::error::{Error, Kind, Result};
use bytes::{Bytes, BytesMut};
use reqwest::{Client, RequestBuilder, Response, header};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::value::RawValue;
use std::{
    collections::BTreeMap,
    future::Future,
    sync::{Arc, Mutex},
    time::Duration,
};
use tl_api::{Fault, Operation};

const LINES: &str = "application/x-ndjson";
const ARROW: &str = "application/vnd.apache.arrow.stream";
/// For a request that is safe to send again.
const TRIES: u32 = 3;

/// Where a project answers.
pub(crate) struct Place {
    pub http: Client,
    /// Without the path of an API route. None for a socket, which no page can open.
    pub url: Option<String>,
    pub project: String,
    pub token: Option<String>,
    pub branch: Option<String>,
}

fn loopback(url: &reqwest::Url) -> bool {
    matches!(url.host_str(), Some("localhost" | "127.0.0.1" | "[::1]"))
}

impl Place {
    /// Refused where the token would cross a network in plain text. An empty token is none.
    pub fn new(
        http: Client,
        url: Option<String>,
        project: String,
        token: Option<String>,
        branch: Option<String>,
    ) -> Result<Self> {
        let token = token.filter(|token| !token.is_empty());
        if let (Some(url), Some(_)) = (&url, &token) {
            let refused = |why: String| Error::new(Kind::Definition, why);
            let to = reqwest::Url::parse(url).map_err(|error| refused(format!("{url}: {error}")))?;
            if to.scheme() != "https" && !loopback(&to) {
                let host = to.host_str().unwrap_or_default();
                return Err(refused(format!("a token is not sent over plain http to {host}; use https")));
            }
        }
        Ok(Place { http, url, project, token, branch })
    }
    pub fn route(&self, rest: &str) -> String {
        let mut project = String::new();
        for byte in self.project.bytes() {
            match byte {
                b'a'..=b'z' | b'A'..=b'Z' | b'0'..=b'9' | b'-' | b'_' | b'.' => project.push(byte as char),
                _ => project.push_str(&format!("%{byte:02X}")),
            }
        }
        format!("{}/v1/{project}{rest}", self.url.as_deref().unwrap_or("http://localhost"))
    }
    pub fn authorize(&self, request: RequestBuilder) -> RequestBuilder {
        match &self.token {
            Some(token) => request.bearer_auth(token),
            None => request,
        }
    }
}

/// How a request may be repeated and answered.
#[derive(Clone, Default)]
pub(crate) struct How {
    /// It changes nothing.
    pub read: bool,
    /// The owner does a change with this key once.
    pub key: Option<String>,
    pub arrow: bool,
}

pub(crate) const READ: How = How { read: true, key: None, arrow: false };

pub(crate) fn once() -> How {
    How { key: Some(new_key()), ..How::default() }
}
pub(crate) fn new_key() -> String {
    uuid::Uuid::new_v4().simple().to_string()
}

type Finding = std::pin::Pin<Box<dyn Future<Output = Result<Place>> + Send>>;

/// A project as requests reach it. `find` is asked again once its owner left.
pub(crate) struct Wire {
    find: Box<dyn Fn() -> Finding + Send + Sync>,
    place: tokio::sync::Mutex<Option<Arc<Place>>>,
    /// Whether rows of an edit go straight to storage. Every answer says so.
    direct: Mutex<Option<bool>>,
}

impl Wire {
    pub fn new(find: impl Fn() -> Finding + Send + Sync + 'static) -> Self {
        Wire { find: Box::new(find), place: tokio::sync::Mutex::default(), direct: Mutex::default() }
    }
    pub async fn place(&self) -> Result<Arc<Place>> {
        let mut place = self.place.lock().await;
        if place.is_none() {
            *place = Some(Arc::new((self.find)().await?));
        }
        Ok(place.clone().expect("found above"))
    }
    /// Whether anything answered yet, and how it takes rows.
    pub fn direct(&self) -> Option<bool> {
        *self.direct.lock().expect("no panic while held")
    }

    pub async fn send(&self, operation: &str, body: impl Into<Bytes>, how: How) -> Result<Answer> {
        let body = body.into();
        let route = if operation.is_empty() { String::new() } else { format!("/{operation}") };
        for tried in 1.. {
            let place = self.place().await?;
            let mut request = place
                .authorize(place.http.post(place.route(&route)))
                .header(header::ACCEPT, if how.arrow { ARROW } else { LINES })
                .body(body.clone());
            if let Some(key) = &how.key {
                request = request.header("Idempotency-Key", key);
            }
            let pause = || tokio::time::sleep(Duration::from_millis(100 * u64::from(tried)));
            let response = match request.send().await {
                Ok(response) => response,
                Err(error) => {
                    self.place.lock().await.take();
                    let sent = !error.is_connect();
                    if tried < TRIES && (how.read || how.key.is_some() || !sent) {
                        pause().await;
                        continue;
                    }
                    return Err(Error::lost(format!("no answer: {}", root(&error)), sent && !how.read));
                }
            };
            if let Some(upload) = response.headers().get("tl-upload") {
                *self.direct.lock().expect("no panic while held") = Some(upload == "direct");
            }
            let status = response.status();
            if status.is_success() {
                return Ok(Answer {
                    response,
                    rest: BytesMut::new(),
                    seen: 0,
                    ended: false,
                    change: !how.read,
                });
            }
            let said = response.bytes().await.unwrap_or_default();
            // An owner that is leaving started nothing, so this is always safe.
            if status.as_u16() == 503 && tried < TRIES {
                self.place.lock().await.take();
                pause().await;
                continue;
            }
            #[derive(Deserialize)]
            struct Refused {
                #[serde(rename = "Failed")]
                fault: Fault,
            }
            return Err(match serde_json::from_slice::<Refused>(&said) {
                Ok(refused) => refused.fault.into(),
                // A proxy answered.
                Err(_) => {
                    let text = String::from_utf8_lossy(&said[..said.len().min(200)]).into_owned();
                    Error::new(Kind::Execution, format!("HTTP {status}: {text}"))
                }
            });
        }
        unreachable!("the last try returns")
    }

    /// The records called `record` in the answer to one operation.
    pub async fn many<T: DeserializeOwned>(
        &self,
        operation: &Operation,
        record: &str,
        how: How,
    ) -> Result<Vec<T>> {
        let (name, body) = split(operation)?;
        self.send(&name, body, how).await?.collect(record).await
    }
    pub async fn maybe<T: DeserializeOwned>(
        &self,
        operation: &Operation,
        record: &str,
        how: How,
    ) -> Result<Option<T>> {
        Ok(self.many(operation, record, how).await?.into_iter().next())
    }
    pub async fn one<T: DeserializeOwned>(&self, operation: &Operation, record: &str, how: How) -> Result<T> {
        self.maybe(operation, record, how).await?.ok_or_else(|| missing(record))
    }
    pub async fn read<T: DeserializeOwned>(&self, operation: &Operation, record: &str) -> Result<T> {
        self.one(operation, record, READ).await
    }
    /// A change whose answer says no more than that it is done.
    pub async fn change(&self, operation: &Operation) -> Result<()> {
        self.many::<serde::de::IgnoredAny>(operation, "", once()).await.map(drop)
    }
}

pub(crate) fn missing(record: &str) -> Error {
    Error::new(Kind::Execution, format!("the answer has no {record}"))
}

fn root(error: &dyn std::error::Error) -> String {
    let mut error = error;
    while let Some(source) = error.source() {
        error = source;
    }
    error.to_string()
}

/// The name of an operation, which is its route, and its body.
pub(crate) fn split(operation: &Operation) -> Result<(String, Vec<u8>)> {
    let text = serde_json::to_string(operation)?;
    if text.starts_with('"') {
        return Ok((serde_json::from_str(&text)?, Vec::new()));
    }
    let named: BTreeMap<String, Box<RawValue>> = serde_json::from_str(&text)?;
    let (name, body) = named.into_iter().next().expect("an operation has a name");
    Ok((name, body.get().as_bytes().to_vec()))
}

/// One record: its name and what it holds.
pub(crate) type Record = (String, Box<RawValue>);

/// None for the record that ends a successful answer.
pub(crate) fn record(line: &str) -> Result<Option<Record>> {
    if line.trim() == r#""Done""# {
        return Ok(None);
    }
    let line: BTreeMap<String, Box<RawValue>> = serde_json::from_str(line)?;
    let (name, body) = line.into_iter().next().ok_or_else(|| missing("record"))?;
    if name == "Failed" {
        Err(serde_json::from_str::<Fault>(body.get())?.into())
    } else {
        Ok(Some((name, body)))
    }
}

/// An open answer. Dropping it ends the request.
pub(crate) struct Answer {
    pub response: Response,
    rest: BytesMut,
    /// How much of `rest` has no line end.
    seen: usize,
    ended: bool,
    change: bool,
}

impl Answer {
    /// The next record, then None after a complete answer. Safe to drop while it waits.
    pub async fn next(&mut self) -> Result<Option<Record>> {
        if self.ended {
            return Ok(None);
        }
        let next = record(&self.line().await?)?;
        // `Continue` ends an answer that a further request goes on from.
        self.ended = next.as_ref().is_none_or(|(name, _)| name == "Continue");
        Ok(next)
    }
    /// The one object of an answer that is no record but has fields of its own.
    pub async fn whole<T: DeserializeOwned>(mut self) -> Result<T> {
        let line = self.line().await?;
        record(&line)?.ok_or_else(|| missing("object"))?;
        while self.next().await?.is_some() {}
        Ok(serde_json::from_str(&line)?)
    }
    async fn line(&mut self) -> Result<String> {
        loop {
            if let Some(at) = self.rest[self.seen..].iter().position(|byte| *byte == b'\n') {
                let line = self.rest.split_to(self.seen + at + 1);
                self.seen = 0;
                let line = std::str::from_utf8(&line).map_err(|_| self.cut("not text"))?;
                return Ok(line.trim_end().to_owned());
            }
            self.seen = self.rest.len();
            match self.response.chunk().await {
                Ok(Some(chunk)) => self.rest.extend_from_slice(&chunk),
                Ok(None) => return Err(self.cut("it has no end")),
                Err(error) => return Err(self.cut(&root(&error))),
            }
        }
    }
    fn cut(&self, why: &str) -> Error {
        Error::lost(format!("the answer was cut short: {why}"), self.change)
    }
    pub async fn collect<T: DeserializeOwned>(mut self, wanted: &str) -> Result<Vec<T>> {
        let mut found = Vec::new();
        while let Some((name, body)) = self.next().await? {
            if name == wanted {
                found.push(serde_json::from_str(body.get())?);
            }
        }
        Ok(found)
    }
}

/// Several JSON values, each on a line of its own.
pub(crate) fn lines(values: &[&dyn Encode]) -> Result<Vec<u8>> {
    let mut body = Vec::new();
    for value in values {
        value.encode(&mut body)?;
        body.push(b'\n');
    }
    Ok(body)
}
pub(crate) trait Encode {
    fn encode(&self, body: &mut Vec<u8>) -> serde_json::Result<()>;
}
impl<T: Serialize> Encode for T {
    fn encode(&self, body: &mut Vec<u8>) -> serde_json::Result<()> {
        serde_json::to_writer(body, self)
    }
}

/// The answers of one operation until it ends. It continues after the last
/// one when its owner is replaced.
pub struct Events<T> {
    wire: Arc<Wire>,
    operation: Box<dyn Fn(Option<String>) -> Operation + Send + Sync>,
    record: &'static str,
    position: Option<String>,
    answer: Option<Answer>,
    ended: bool,
    kind: std::marker::PhantomData<fn() -> T>,
}

impl<T: DeserializeOwned> Events<T> {
    pub(crate) fn new(
        wire: Arc<Wire>,
        record: &'static str,
        position: Option<String>,
        operation: impl Fn(Option<String>) -> Operation + Send + Sync + 'static,
    ) -> Self {
        let kind = std::marker::PhantomData;
        Events { wire, operation: Box::new(operation), record, position, answer: None, ended: false, kind }
    }

    pub async fn next(&mut self) -> Option<Result<T>> {
        if self.ended {
            return None;
        }
        let next = self.advance().await.transpose();
        self.ended = !matches!(next, Some(Ok(_)));
        next
    }

    async fn event(&mut self) -> Result<Option<Record>> {
        if self.answer.is_none() {
            let (name, body) = split(&Operation::Watch(vec![(self.operation)(self.position.clone())]))?;
            self.answer = Some(self.wire.send(&name, body, READ).await?);
        }
        self.answer.as_mut().expect("opened above").next().await
    }

    async fn advance(&mut self) -> Result<Option<T>> {
        #[derive(Deserialize)]
        struct Event {
            position: Option<String>,
            reply: Box<RawValue>,
        }
        loop {
            let event = match self.event().await {
                Ok(Some((_, event))) => serde_json::from_str::<Event>(event.get())?,
                Ok(None) => return Ok(None),
                // An owner that left has a successor, which `find` reaches or
                // starts. An address that never answered is wrong, not restarting.
                Err(error) if error.kind == Kind::ConnectionLost && self.wire.direct().is_some() => {
                    self.answer = None;
                    tokio::time::sleep(Duration::from_millis(250)).await;
                    continue;
                }
                Err(error) => return Err(error),
            };
            let Some((name, reply)) = record(event.reply.get())? else { return Ok(None) };
            let repeated = event.position.is_some() && event.position == self.position;
            self.position = event.position;
            if name == self.record && !repeated {
                return Ok(Some(serde_json::from_str(reply.get())?));
            }
        }
    }
}
