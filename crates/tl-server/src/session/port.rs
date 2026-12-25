//! Where one operation answers and reads its upload. Handlers are written
//! once against this, and each transport encodes for itself, so no result
//! is encoded for one transport and then again for the other.
use super::{Budget, Lane, http::Exchange, sql, stream, transfer};
use bytes::Bytes;
use tl_api::{Event, FRAME_BYTES, PlanSummary, Reply};
use tl_coord::QueryResult;
use tl_core::{Result, invalid, runtime};
use tl_net::{Payload, PeerStream};

/// The caller's time for one upload.
const PATIENCE: std::time::Duration = std::time::Duration::from_secs(300);

#[derive(Clone, Copy)]
pub(crate) enum Port<'a> {
    /// A `tl` session: bounded frames, or shared memory on this machine.
    Frames(&'a Lane),
    /// One HTTP request and its answer.
    Http(&'a Exchange),
    /// One of several operations that share an HTTP answer.
    Event(&'a Exchange, u32),
}

impl<'a> Port<'a> {
    pub(crate) async fn send(self, reply: Reply) -> Result<()> {
        match self {
            Port::Frames(lane) => send(lane, reply).await,
            Port::Http(exchange) => exchange.send(&reply).await,
            Port::Event(exchange, of) => exchange.send(&Reply::Event(Box::new(Event::new(of, reply)))).await,
        }
    }

    pub(super) async fn plan(self, summary: PlanSummary) -> Result<()> {
        match self {
            Port::Frames(lane) => stream::plan(lane, summary).await,
            Port::Http(exchange) | Port::Event(exchange, _) => exchange.plan(&summary).await,
        }
    }

    pub(super) async fn rows(self, result: QueryResult, budget: Budget) -> Result<()> {
        match self {
            Port::Frames(lane) => sql::stream(lane, result, budget).await,
            Port::Http(exchange) | Port::Event(exchange, _) => exchange.rows(result, budget).await,
        }
    }

    /// Pass on rows that a node already encoded.
    pub(crate) async fn relay(self, frame: Payload) -> Result<()> {
        match self {
            Port::Frames(lane) => lane.send(frame).await,
            Port::Http(exchange) | Port::Event(exchange, _) => exchange.relay(frame).await,
        }
    }

    /// The next bytes of a file, None once an HTTP body ends.
    pub(super) async fn upload(self) -> Result<Option<Bytes>> {
        let lane = match self {
            Port::Frames(lane) => lane,
            Port::Http(exchange) | Port::Event(exchange, _) => return exchange.upload().await,
        };
        let packet = lane.receive().await?.ok_or_else(|| runtime("interrupted upload"))?;
        match &*packet {
            Payload::Bytes(chunk) if !chunk.is_empty() => Ok(Some(chunk.clone())),
            _ => Err(invalid("expected a chunk of bytes")),
        }
    }

    /// Refuse bytes after the declared length. In a session the next frame
    /// is already the next request.
    pub(super) async fn uploaded(self) -> Result<()> {
        match self {
            Port::Http(exchange) | Port::Event(exchange, _) if exchange.upload().await?.is_some() => {
                Err(invalid("the upload is longer than it declared"))
            }
            _ => Ok(()),
        }
    }

    /// One JSON value the caller sends while the operation runs.
    pub(super) async fn step<T: serde::de::DeserializeOwned>(self) -> Result<T> {
        let step = async {
            match self {
                Port::Frames(lane) => serde_json::from_slice(&transfer::fragment(lane).await?)
                    .map_err(|_| invalid("invalid edit step")),
                Port::Http(exchange) | Port::Event(exchange, _) => exchange.step().await,
            }
        };
        tokio::time::timeout(PATIENCE, step).await.map_err(|_| runtime("the upload took too long"))?
    }

    /// The caller's next step, or None if `leave` resolves before it comes.
    pub(super) async fn step_until<T: serde::de::DeserializeOwned>(
        self,
        leave: impl Future<Output = ()>,
    ) -> Result<Option<T>> {
        let Port::Http(exchange) = self else { return self.step().await.map(Some) };
        let step = exchange.step_until(leave);
        tokio::time::timeout(PATIENCE, step).await.unwrap_or(Ok(None))
    }

    /// Short-lived permission to write these parts straight to storage.
    pub(super) async fn grants(self, parts: &impl serde::Serialize) -> Result<()> {
        match self {
            Port::Frames(lane) => transfer::forward(lane, parts).await,
            Port::Http(exchange) | Port::Event(exchange, _) => exchange.grants(parts).await,
        }
    }

    /// For steps between two `tl` processes, which HTTP never exposes.
    pub(super) fn lane(self) -> Result<&'a Lane> {
        match self {
            Port::Frames(lane) => Ok(lane),
            Port::Http(_) | Port::Event(..) => Err(invalid("this operation needs a tl session")),
        }
    }
}

pub(super) async fn send(lane: &Lane, reply: Reply) -> Result<()> {
    let mut bytes = serde_json::to_vec(&reply).map_err(runtime)?;
    if bytes.len() > FRAME_BYTES {
        let error = invalid("project diagnostic exceeds the session frame budget");
        bytes = serde_json::to_vec(&Reply::Failed(error)).map_err(runtime)?;
    }
    lane.send(Payload::Bytes(bytes.into())).await
}
