//! One authenticated connection with independent reusable response streams.
use arrow_array::RecordBatch;
use arrow_buffer::Buffer;
use arrow_ipc::reader::StreamDecoder;
use std::{path::Path, sync::Arc, time::Duration};
use tl_api::{Health, Observe, Operation, PROTOCOL_VERSION, Plan, PlanSummary, Query, Reply, Request};
use tl_core::{Result, invalid, runtime};
use tl_net::{Channel, Payload, PeerStream, Received};
use tl_run::StoreId;
use tokio::{
    sync::{Mutex, OwnedMutexGuard},
    time::timeout,
};

mod actor;
mod app;
mod boundary;
mod doctor;
mod edit;
mod history;
mod launch;
mod observe;
mod pull;
mod release;
mod run;
mod ui;
pub use app::attach_app;
pub use boundary::{BlobUpload, Changefeed};
pub use ui::attach_workbench;
type Lane = Channel<Payload>;

pub struct Session {
    hosted: bool,
    store: StoreId,
    lanes: Vec<Arc<Mutex<Lane>>>,
}

impl Session {
    /// Connect to a private socket. Only the launcher supplies its own binary
    /// to start a missing host. Libraries can connect without launching.
    pub async fn connect(root: &Path, binary: Option<&Path>) -> Result<Self> {
        Self::connect_in(root, binary, None).await
    }

    /// `checkout` is the canonical project root a local owner must serve.
    /// None when the owner, of another build than `expected`, stepped down.
    pub(super) async fn attach(
        lanes: Vec<Lane>,
        hosted: bool,
        checkout: Option<&Path>,
        expected: Option<(&tl_api::Build, Option<i32>)>,
    ) -> Result<Option<Self>> {
        let version = serde_json::to_vec(&PROTOCOL_VERSION).map_err(runtime)?;
        lanes[0].send(Payload::Bytes(version.into())).await?;
        let hello = timeout(Duration::from_secs(5), receive(&lanes[0]))
            .await
            .map_err(|_| runtime("host handshake timed out"))??;
        let Reply::Ready { version: PROTOCOL_VERSION, store, payload_profile, repository, build } =
            control(&hello)?
        else {
            return Err(invalid("unexpected host protocol"));
        };
        // One owner process can serve several checkouts (`tl ui --scan`), so
        // the owner names the checkout it opened instead of its working directory.
        if let Some(expected) = checkout
            && repository.as_deref() != Some(expected.canonicalize().map_err(runtime)?.as_path())
        {
            return Err(invalid("the active store belongs to a different project checkout"));
        }
        if !hosted && payload_profile != crate::payload_profile()? {
            return Err(invalid(
                "payload location differs from active host, check R2 settings or use a new --store",
            ));
        }
        if store.0.is_empty() {
            return Err(invalid("missing host identity"));
        }
        let lanes = lanes.into_iter().map(|lane| Arc::new(Mutex::new(lane))).collect();
        let session = Self { store, lanes, hosted };
        match expected {
            Some((mine, pid)) if !hosted && build.as_ref() != Some(mine) => {
                session.step_down(build, mine, pid).await.map(|()| None)
            }
            _ => Ok(Some(session)),
        }
    }

    async fn request(&self, operation: Operation) -> Result<Responses> {
        let short = matches!(
            operation,
            Operation::Health { watch: false }
                | Operation::Resources
                | Operation::CancelRun(_)
                | Operation::Observe { mode: Observe::Once, .. }
        );
        let lanes = if short { &self.lanes[..1] } else { &self.lanes[1..] };
        let lane = lanes
            .iter()
            .find_map(|s| s.clone().try_lock_owned().ok())
            .ok_or_else(|| runtime("no free session stream"))?;
        send(&lane, &self.store, operation).await?;
        Ok(Responses { lane: Some(lane), store: self.store.clone() })
    }

    pub async fn plan(&self, request: Plan) -> Result<PlanSummary> {
        self.stage_source(&request).await?;
        let mut responses = self.request(Operation::Plan(Box::new(request.with(Into::into)))).await?;
        let mut bytes = Vec::new();
        while let Some(item) = responses.next().await? {
            let Item::Plan(frame) = item else { return Err(invalid("unexpected plan response")) };
            let slice = tagged_payload(&frame, tl_api::PLAN_FRAGMENT, "invalid plan frame")?;
            if bytes.len() + slice.len() > tl_api::PLAN_BYTES {
                return Err(invalid("plan summary exceeds response budget"));
            }
            bytes.extend_from_slice(&slice);
        }
        if bytes.is_empty() {
            return Err(invalid("missing plan summary"));
        }
        serde_json::from_slice(&bytes).map_err(|_| invalid("invalid plan summary"))
    }

    pub(crate) async fn inspect(
        &self,
        branch: String,
        query: Query,
        read: tl_api::Inspection,
    ) -> Result<(Box<tl_api::Snapshot>, SqlRows)> {
        let mut responses = self.request(Operation::Inspect { branch, query, read }).await?;
        let Some(Item::Control(Reply::Snapshot(snapshot))) = responses.next().await? else {
            return Err(invalid("missing SQL snapshot"));
        };
        Ok((snapshot, SqlRows::new(responses, vec![])))
    }

    pub async fn sql(&self, branch: String, query: Query) -> Result<SqlRows> {
        let (responses, upstream) = self.sql_request(branch, query).await?;
        Ok(SqlRows::new(responses, upstream))
    }

    pub async fn resources(&self) -> Result<tl_api::Resources> {
        self.read_capacity(Operation::Resources).await
    }

    async fn read_capacity(&self, request: Operation) -> Result<tl_api::Resources> {
        let mut responses = self.request(request).await?;
        let Some(Item::Control(Reply::Resources(state))) = responses.next().await? else {
            return Err(invalid("missing worker capacity"));
        };
        if state.health.store != self.store
            || state.available_slots > state.execution_slots
            || state.available_queries > state.query_slots
            || responses.next().await?.is_some()
        {
            return Err(invalid("invalid worker capacity"));
        }
        Ok(*state)
    }

    pub async fn health(&self) -> Result<Health> {
        let mut responses = self.request(Operation::Health { watch: false }).await?;
        let initial = responses.health().await?.ok_or_else(|| invalid("missing project health"))?;
        responses.end("unexpected health response").await?;
        Ok(initial)
    }

    pub async fn watch(&self) -> Result<Subscription> {
        Ok(Subscription(self.request(Operation::Health { watch: true }).await?))
    }
}

async fn send(lane: &Lane, store: &StoreId, operation: Operation) -> Result<()> {
    let bytes = serde_json::to_vec(&Request { store: store.clone(), operation }).map_err(runtime)?;
    lane.send(Payload::Bytes(bytes.into())).await
}

async fn receive(lane: &Lane) -> Result<Received<Payload>> {
    lane.receive().await?.ok_or_else(|| runtime("host disconnected before completing the operation"))
}

fn control(frame: &Payload) -> Result<Reply> {
    let Payload::Bytes(data) = frame else { return Err(invalid("unexpected descriptor")) };
    serde_json::from_slice(data).map_err(|_| invalid("invalid host response"))
}

fn data_tag(frame: &Payload) -> Result<Option<u8>> {
    match frame {
        Payload::Bytes(data) => Ok(match data.first().copied() {
            Some(tag @ (0 | tl_api::PLAN_FRAGMENT | tl_api::EDIT_FRAGMENT)) => Some(tag),
            _ => None,
        }),
        #[cfg(target_os = "linux")]
        Payload::Shared(sealed) => {
            if sealed.size() <= tl_api::SHARED_HEADER as u64 {
                return Err(invalid("invalid shared frame size"));
            }
            let header = sealed.read_header::<{ tl_api::SHARED_HEADER }>()?;
            let tag = tl_api::shared_tag(&header)?;
            match tag {
                0 | tl_api::PLAN_FRAGMENT | tl_api::EDIT_FRAGMENT => Ok(Some(tag)),
                _ => Err(invalid("unexpected shared frame tag")),
            }
        }
    }
}

fn tagged_payload(frame: &Payload, expected: u8, err: &str) -> Result<Buffer> {
    match frame {
        Payload::Bytes(data) => {
            if data.first() != Some(&expected) || data.len() < 2 {
                return Err(invalid(err));
            }
            Ok(Buffer::from(data.slice(1..)))
        }
        #[cfg(target_os = "linux")]
        Payload::Shared(sealed) => {
            if sealed.size() <= tl_api::SHARED_HEADER as u64
                || sealed.size() > tl_api::LOCAL_FRAME_BYTES as u64
            {
                return Err(invalid(err));
            }
            let mapped = sealed.map()?;
            let header: [u8; tl_api::SHARED_HEADER] = mapped[..tl_api::SHARED_HEADER].try_into().unwrap();
            if tl_api::shared_tag(&header)? != expected {
                return Err(invalid(err));
            }
            Ok(Buffer::from(mapped.slice(tl_api::SHARED_HEADER..)))
        }
    }
}

struct Responses {
    lane: Option<OwnedMutexGuard<Lane>>,
    store: StoreId,
}

enum Item {
    Control(Reply),
    Source(Received<Payload>),
    Plan(Received<Payload>),
    Sql(Received<Payload>),
}

impl Responses {
    async fn next(&mut self) -> Result<Option<Item>> {
        let Some(lane) = &self.lane else { return Ok(None) };
        let frame = receive(lane).await?;
        match data_tag(&frame)? {
            Some(0) => return Ok(Some(Item::Sql(frame))),
            Some(tl_api::PLAN_FRAGMENT) => return Ok(Some(Item::Plan(frame))),
            Some(tl_api::EDIT_FRAGMENT) => return Ok(Some(Item::Source(frame))),
            Some(_) => unreachable!(),
            None => {}
        }
        match control(&frame)? {
            Reply::Done => {
                self.lane.take();
                Ok(None)
            }
            Reply::Failed(error) => {
                self.lane.take();
                Err(error)
            }
            Reply::Ready { .. } => Err(invalid("unexpected session handshake")),
            reply => Ok(Some(Item::Control(reply))),
        }
    }

    async fn end(mut self, unexpected: &str) -> Result<()> {
        if self.next().await?.is_some() {
            return Err(invalid(unexpected));
        }
        Ok(())
    }

    async fn health(&mut self) -> Result<Option<Health>> {
        match self.next().await? {
            None => Ok(None),
            Some(Item::Control(Reply::Health(state))) if state.store == self.store => Ok(Some(state)),
            _ => Err(invalid("unexpected subscription event")),
        }
    }
}

impl Drop for Responses {
    fn drop(&mut self) {
        let Some(lane) = self.lane.take() else { return };
        let store = self.store.clone();
        let Ok(handle) = tokio::runtime::Handle::try_current() else {
            lane.cancel();
            return;
        };
        // Do not hand the stream to another request until the previous
        // response has ended, including a terminal reply racing the cancel.
        handle.spawn(async move {
            let drain = async {
                send(&lane, &store, Operation::Cancel).await?;
                loop {
                    let frame = receive(&lane).await?;
                    if data_tag(&frame)?.is_some() {
                        continue;
                    }
                    if matches!(control(&frame)?, Reply::Done | Reply::Failed(_)) {
                        return Ok::<(), tl_core::Error>(());
                    }
                }
            };
            if !matches!(timeout(Duration::from_secs(2), drain).await, Ok(Ok(()))) {
                lane.cancel();
            }
        });
    }
}

/// Dropping a subscription cancels only this stream.
pub struct Subscription(Responses);

impl Subscription {
    pub async fn next(&mut self) -> Result<Option<Health>> {
        self.0.health().await
    }
}

pub struct SqlRows {
    upstream: Vec<Responses>,
    responses: Responses,
    decoder: StreamDecoder,
    /// Unread data. A batch without buffers only completes when more follows.
    rest: Buffer,
    emitted: bool,
}

impl SqlRows {
    fn new(responses: Responses, upstream: Vec<Responses>) -> Self {
        Self { responses, upstream, decoder: StreamDecoder::new(), rest: Buffer::default(), emitted: false }
    }

    /// Arrow schema is delivered even for zero rows.
    pub async fn next(&mut self) -> Result<Option<RecordBatch>> {
        loop {
            if let Some(batch) = self.decoder.decode(&mut self.rest).map_err(runtime)? {
                self.emitted = true;
                return Ok(Some(batch));
            }
            let Some(item) = self.responses.next().await? else { break };
            let frame = match item {
                Item::Sql(frame) => frame,
                Item::Source(request) if !self.upstream.is_empty() => {
                    self.responses.relay_page(&request, &mut self.upstream).await?;
                    continue;
                }
                _ => return Err(invalid("unexpected SQL response")),
            };
            self.rest = tagged_payload(&frame, 0, "invalid SQL fragment")?;
        }
        self.decoder.finish().map_err(runtime)?;
        for reader in self.upstream.drain(..) {
            reader.finish_read().await?;
        }
        let schema = self.decoder.schema().ok_or_else(|| invalid("missing SQL schema"))?;
        if !self.emitted {
            self.emitted = true;
            return Ok(Some(RecordBatch::new_empty(schema)));
        }
        Ok(None)
    }
}
