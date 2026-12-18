//! One authenticated connection with independent reusable response streams.
use arrow_array::RecordBatch;
use arrow_buffer::Buffer;
use arrow_ipc::reader::StreamDecoder;
use std::{path::Path, sync::Arc, time::Duration};
use tl_api::{
    FRAME_BYTES, Health, Operation, PROTOCOL_VERSION, Plan, PlanSummary, Query, Reply, Request,
    SESSION_STREAMS, WINDOW_FRAMES,
};
use tl_core::{Result, invalid, runtime};
use tl_net::{Channel, Credit, Payload, PeerStream, Received};
use tl_run::StoreId;
use tokio::{
    net::UnixStream,
    sync::{Mutex, OwnedMutexGuard},
    time::timeout,
};

mod launch;
type Lane = Channel<Payload>;

pub struct Session {
    store: StoreId,
    lanes: Vec<Arc<Mutex<Lane>>>,
}

impl Session {
    /// Connect to a private socket. Only the launcher supplies its own binary
    /// to start a missing host. Libraries can connect without launching.
    pub async fn connect(root: &Path, binary: Option<&Path>) -> Result<Self> {
        Self::connect_in(root, binary, None).await
    }

    pub(super) async fn connect_in(
        root: &Path,
        binary: Option<&Path>,
        project: Option<&Path>,
    ) -> Result<Self> {
        // The previous owner can die between connect and Ready. Retry that
        // handshake once. Never replay a submitted operation or retry a
        // rejected credential or decoded protocol mismatch.
        let mut retry = binary.is_some();
        loop {
            let socket = launch::connect(root, binary, project).await?;
            #[cfg(target_os = "linux")]
            if let Some(expected) = project {
                let peer = socket.peer_cred().map_err(runtime)?;
                if peer.uid() != rustix::process::geteuid().as_raw() {
                    return Err(invalid("wrong local host owner"));
                }
                let pid = peer.pid().ok_or_else(|| invalid("missing host identity"))?;
                let cwd = std::fs::read_link(format!("/proc/{pid}/cwd")).map_err(runtime)?;
                if cwd != expected {
                    return Err(invalid("the active store belongs to a different project checkout"));
                }
            }
            let attached = timeout(Duration::from_secs(5), Self::attach(socket))
                .await
                .map_err(|_| runtime("host handshake timed out"))?;
            match attached {
                Err(tl_core::Error::Runtime(_)) if retry => retry = false,
                other => return other,
            }
        }
    }

    async fn attach(socket: UnixStream) -> Result<Self> {
        let windows = [Credit { frames: WINDOW_FRAMES, bytes: FRAME_BYTES as u64 }; SESSION_STREAMS];
        let uid = rustix::process::geteuid().as_raw();
        let lanes = tl_net::unix(socket, uid, &windows)?;
        let version = serde_json::to_vec(&PROTOCOL_VERSION).map_err(runtime)?;
        lanes[0].send(Payload::Bytes(version.into())).await?;
        let hello = receive(&lanes[0]).await?;
        let Reply::Ready { version: PROTOCOL_VERSION, store } = control(&hello)? else {
            return Err(invalid("unexpected host protocol"));
        };
        if store.0.is_empty() {
            return Err(invalid("missing host identity"));
        }
        let lanes = lanes.into_iter().map(|lane| Arc::new(Mutex::new(lane))).collect();
        Ok(Self { store, lanes })
    }

    async fn request(&self, operation: Operation) -> Result<Responses> {
        let short = matches!(operation, Operation::Health { watch: false });
        let lanes = if short { &self.lanes[..1] } else { &self.lanes[1..] };
        let lane = lanes
            .iter()
            .find_map(|s| s.clone().try_lock_owned().ok())
            .ok_or_else(|| runtime("no free session stream"))?;
        send(&lane, &self.store, operation).await?;
        Ok(Responses { lane: Some(lane), store: self.store.clone() })
    }

    pub async fn plan(&self, request: Plan) -> Result<PlanSummary> {
        let mut responses = self.request(Operation::Plan(Box::new(request))).await?;
        let mut bytes = Vec::new();
        while let Some(item) = responses.next().await? {
            let Item::Plan(frame) = item else { return Err(invalid("unexpected plan response")) };
            let Payload::Bytes(data) = &*frame else { return Err(invalid("invalid plan frame")) };
            if bytes.len() + data.len() - 1 > tl_api::PLAN_BYTES {
                return Err(invalid("plan summary exceeds response budget"));
            }
            bytes.extend_from_slice(&data[1..]);
        }
        if bytes.is_empty() {
            return Err(invalid("missing plan summary"));
        }
        serde_json::from_slice(&bytes).map_err(|_| invalid("invalid plan summary"))
    }

    pub async fn sql(&self, branch: String, query: Query) -> Result<SqlRows> {
        Ok(SqlRows {
            responses: self.request(Operation::Sql { branch, query }).await?,
            decoder: StreamDecoder::new(),
            emitted: false,
        })
    }

    pub async fn health(&self) -> Result<Health> {
        let mut responses = self.request(Operation::Health { watch: false }).await?;
        let initial = responses.health().await?.ok_or_else(|| invalid("missing project health"))?;
        if responses.next().await?.is_some() {
            return Err(invalid("unexpected health response"));
        }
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

struct Responses {
    lane: Option<OwnedMutexGuard<Lane>>,
    store: StoreId,
}

enum Item {
    Plan(Received<Payload>),
    Health(Health),
    Sql(Received<Payload>),
}

impl Responses {
    async fn next(&mut self) -> Result<Option<Item>> {
        let Some(lane) = &self.lane else { return Ok(None) };
        let frame = receive(lane).await?;
        if matches!(&*frame, Payload::Bytes(data) if data.first() == Some(&0)) {
            return Ok(Some(Item::Sql(frame)));
        }
        if matches!(&*frame, Payload::Bytes(data) if data.first() == Some(&tl_api::PLAN_FRAGMENT)) {
            return Ok(Some(Item::Plan(frame)));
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
            Reply::Health(state) => Ok(Some(Item::Health(state))),
            Reply::Ready { .. } => Err(invalid("unexpected session handshake")),
        }
    }

    async fn health(&mut self) -> Result<Option<Health>> {
        match self.next().await? {
            None => Ok(None),
            Some(Item::Health(state)) if state.store == self.store => Ok(Some(state)),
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
                    if matches!(&*frame, Payload::Bytes(data) if matches!(data.first().copied(), Some(0 | tl_api::PLAN_FRAGMENT))) {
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
    responses: Responses,
    decoder: StreamDecoder,
    emitted: bool,
}

impl SqlRows {
    /// Arrow schema is delivered even for zero rows.
    pub async fn next(&mut self) -> Result<Option<RecordBatch>> {
        while let Some(item) = self.responses.next().await? {
            let Item::Sql(frame) = item else { return Err(invalid("unexpected SQL response")) };
            let Payload::Bytes(data) = &*frame else { return Err(invalid("unexpected SQL descriptor")) };
            if data.first() != Some(&0) || data.len() < 2 {
                return Err(invalid("invalid SQL fragment"));
            }
            let mut input = Buffer::from(data.slice(1..));
            if let Some(batch) = self.decoder.decode(&mut input).map_err(runtime)? {
                if !input.is_empty() {
                    return Err(invalid("unexpected trailing SQL data"));
                }
                self.emitted = true;
                return Ok(Some(batch));
            }
        }
        self.decoder.finish().map_err(runtime)?;
        let schema = self.decoder.schema().ok_or_else(|| invalid("missing SQL schema"))?;
        if !self.emitted {
            self.emitted = true;
            return Ok(Some(RecordBatch::new_empty(schema)));
        }
        Ok(None)
    }
}
