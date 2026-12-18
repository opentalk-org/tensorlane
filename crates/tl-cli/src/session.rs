//! One authenticated connection with independent reusable response streams.
use arrow_array::RecordBatch;
use arrow_buffer::Buffer;
use arrow_ipc::reader::StreamDecoder;
use std::{path::Path, sync::Arc, time::Duration};
use tl_api::{
    FRAME_BYTES, Health, Observe, Operation, PROTOCOL_VERSION, Plan, PlanSummary, Query, Reply, Request,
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

mod actor;
mod edit;
mod history;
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

    pub async fn run(&self, request: tl_api::Run) -> Result<tl_api::RunInfo> {
        self.submit_run(Operation::Run(Box::new(request))).await
    }

    pub async fn retry(&self, request: tl_api::Retry) -> Result<tl_api::RunInfo> {
        self.submit_run(Operation::Retry(request)).await
    }

    async fn submit_run(&self, operation: Operation) -> Result<tl_api::RunInfo> {
        let mut responses = self.request(operation).await?;
        let Some(Item::Run(info)) = responses.next().await? else {
            return Err(invalid("missing run response"));
        };
        if responses.next().await?.is_some() {
            return Err(invalid("duplicate run response"));
        }
        Ok(*info)
    }

    pub async fn cancel_run(&self, id: tl_run::RunId) -> Result<bool> {
        let mut responses = self.request(Operation::CancelRun(id)).await?;
        let Some(Item::Cancelled(applied)) = responses.next().await? else {
            return Err(invalid("missing cancellation response"));
        };
        if responses.next().await?.is_some() {
            return Err(invalid("duplicate cancellation response"));
        }
        Ok(applied)
    }

    pub async fn observe(
        &self,
        branch: String,
        run: Option<tl_run::RunId>,
        mode: Observe,
        mut emit: impl FnMut(&tl_api::RunInfo) -> Result<()>,
    ) -> Result<tl_api::RunInfo> {
        let mut responses = self.request(Operation::Observe { branch, run: run.clone(), mode }).await?;
        let mut last: Option<Box<tl_api::RunInfo>> = None;
        while let Some(item) = responses.next().await? {
            let Item::Run(info) = item else { return Err(invalid("unexpected run observation")) };
            if run.as_ref().is_some_and(|id| *id != info.progress.run)
                || last.as_ref().is_some_and(|prev| {
                    !matches!(mode, Observe::Watch)
                        || prev.progress.run != info.progress.run
                        || prev.progress.state.terminal()
                        || prev.progress.sequence >= info.progress.sequence
                })
            {
                return Err(invalid("out of order run observation"));
            }
            emit(&info)?;
            last = Some(info);
        }
        let info = last.ok_or_else(|| invalid("missing run observation"))?;
        if matches!(mode, Observe::Watch | Observe::Wait { timeout_ms: None })
            && !info.progress.state.terminal()
        {
            return Err(invalid("run observation ended before completion"));
        }
        Ok(*info)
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

    pub(crate) async fn inspect(
        &self,
        branch: String,
        query: Query,
        read: tl_api::Inspection,
    ) -> Result<(Box<tl_api::Snapshot>, SqlRows)> {
        let mut responses = self.request(Operation::Inspect { branch, query, read }).await?;
        let Some(Item::Snapshot(snapshot)) = responses.next().await? else {
            return Err(invalid("missing SQL snapshot"));
        };
        Ok((snapshot, SqlRows { responses, decoder: StreamDecoder::new(), emitted: false }))
    }

    pub async fn sql(&self, branch: String, query: Query) -> Result<SqlRows> {
        Ok(SqlRows {
            responses: self.request(Operation::Sql { branch, query }).await?,
            decoder: StreamDecoder::new(),
            emitted: false,
        })
    }

    pub async fn resources(&self) -> Result<tl_api::Resources> {
        let mut responses = self.request(Operation::Resources).await?;
        let Some(Item::Resources(state)) = responses.next().await? else {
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
    Resources(Box<tl_api::Resources>),
    Snapshot(Box<tl_api::Snapshot>),
    Actor(tl_api::ActorPeer),
    Run(Box<tl_api::RunInfo>),
    Cancelled(bool),
    Branch(tl_api::BranchHead),
    Moved(Option<tl_run::CommitId>),
    History(Box<tl_api::HistoryEntry>),
    Edited(tl_run::CommitId),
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
            Reply::Resources(state) => Ok(Some(Item::Resources(state))),
            Reply::Snapshot(info) => Ok(Some(Item::Snapshot(info))),
            Reply::Actor(peer) => Ok(Some(Item::Actor(peer))),
            Reply::Branch(entry) => Ok(Some(Item::Branch(entry))),
            Reply::Moved(commit) => Ok(Some(Item::Moved(commit))),
            Reply::Cancelled(applied) => Ok(Some(Item::Cancelled(applied))),
            Reply::History(entry) => Ok(Some(Item::History(entry))),
            Reply::Edited(id) => Ok(Some(Item::Edited(id))),
            Reply::Run(info) => Ok(Some(Item::Run(info))),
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
