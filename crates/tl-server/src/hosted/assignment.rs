//! Only assignment metadata, Git and capabilities travel on this lane.
mod actor;
pub use actor::leased_actor;
mod edit;
mod slice;
use super::*;
use std::io::Read;

// Cancellation may drop the owner's dispatch future between any pair of
// messages. Stop the worker and discard crossing replies before reusing a slot.
pub(super) struct Attempt {
    pub(super) guard: Option<tokio::sync::OwnedMutexGuard<Option<Session>>>,
    pub(super) online: mpsc::Sender<Work>,
}
impl Drop for Attempt {
    fn drop(&mut self) {
        let Some(mut slot) = self.guard.take() else { return };
        let Some(Session { lane, .. }) = slot.take() else { return };
        let online = self.online.clone();
        tokio::spawn(async move {
            let reset = async {
                lane.send(Payload::Bytes(Default::default())).await?;
                while let Some(frame) = lane.receive().await? {
                    if frame.size() == 0 {
                        return Ok(());
                    }
                }
                Err(runtime("node disconnected"))
            };
            tokio::select! {
                _=online.closed()=>(),
                result=timeout(Duration::from_secs(10),reset)=>if matches!(result,Ok(Ok(()))) {*slot=Some(Session{lane,source:None});}
            }
        });
    }
}
async fn send(lane: &Lane, value: &impl serde::Serialize) -> Result<()> {
    lane.send(Payload::Bytes(serde_json::to_vec(value).map_err(runtime)?.into())).await
}
pub(super) async fn send_pack(lane: &Lane, mut file: fs::File, length: u64) -> Result<()> {
    let mut remaining = length as usize;
    while remaining > 0 {
        let mut data = vec![0; remaining.min(tl_api::FRAME_BYTES)];
        file.read_exact(&mut data).map_err(runtime)?;
        remaining -= data.len();
        lane.send(Payload::Bytes(data.into())).await?;
    }
    Ok(())
}
/// Blocks one output frame may carry; the owner bounds staged bytes.
const OUTPUT_BATCH: usize = 1024;

async fn receive<T: serde::de::DeserializeOwned>(lane: &Lane) -> Result<Result<T>> {
    let packet = lane.receive().await?.ok_or_else(|| runtime("compute node disconnected"))?;
    let Payload::Bytes(data) = &*packet else { return Err(invalid("invalid worker reply")) };
    serde_json::from_slice(data).map_err(|_| invalid("invalid worker metadata"))
}

// A joined worker may need a batch of scoped blob grants before it
// emits the next output block. Keep those replies on the existing lane.
async fn next_output<T: serde::de::DeserializeOwned, S: tl_storage::ObjectStore>(
    lane: &Lane,
    scope: &mut tl_store::BlobScope<'_, S>,
    recovery: Option<&tl_store::JobAccess<S>>,
    trusted: bool,
    mut auto: Option<&mut tl_store::BlockWriter<'_, S>>,
) -> Result<Result<T>> {
    let mut failed = false;
    loop {
        let packet = lane.receive().await?.ok_or_else(|| runtime("compute node disconnected"))?;
        let Payload::Bytes(data) = &*packet else { return Err(invalid("invalid worker reply")) };
        if let Some(logs) = data.strip_prefix(b"L") {
            let access = recovery.ok_or_else(|| invalid("failure logs outside assignment"))?;
            access.record_failure_logs(
                serde_json::from_slice(logs).map_err(|_| invalid("invalid worker logs"))?,
            )?;
            failed = true;
            continue;
        }
        if failed {
            return match serde_json::from_slice::<Result<T>>(data)
                .map_err(|_| invalid("invalid failure terminal"))?
            {
                Err(error) => Ok(Err(error)),
                Ok(_) => Err(invalid("failure diagnostics cannot seal an assignment")),
            };
        }
        if let Some(payload) = data.strip_prefix(b"P") {
            let writer = auto.as_deref_mut().ok_or_else(|| invalid("auto-drop requires a dense output"))?;
            let samples: [tl_run::CostSample; 2] =
                serde_json::from_slice(payload).map_err(|_| invalid("invalid auto-drop pilot samples"))?;
            writer.drop_auto(samples, scope.has_uploaded())?;
            continue;
        }
        if let Some(header) = data.strip_prefix(b"R") {
            let access = recovery.ok_or_else(|| invalid("row replay outside assignment"))?;
            let (coverage, count) =
                serde_json::from_slice(header).map_err(|_| invalid("invalid replay header"))?;
            let blocks = futures::stream::try_unfold((), |()| async {
                let frame: Option<tl_store::ReceivedBlock> = receive(lane).await??;
                Ok(frame.map(|block| (block, ())))
            });
            access
                .retain_remote(coverage, count, blocks, |grant| async move {
                    send(lane, &grant).await?;
                    receive(lane).await?
                })
                .await?;
            send(lane, &()).await?;
            failed = true;
            continue;
        }
        // Every worker reads its own input: pages need no trusted node.
        if let Some(request) = data.strip_prefix(b"G") {
            let (root, start): (tl_core::Hash, u64) =
                serde_json::from_slice(request).map_err(|_| invalid("invalid input page request"))?;
            send(lane, &scope.input_page(&root, start)?).await?;
            continue;
        }
        let Some(request) = data.strip_prefix(b"B") else {
            return serde_json::from_slice(data).map_err(|_| invalid("invalid worker metadata"));
        };
        if !trusted {
            return Err(invalid("blob transfer needs an authorized node"));
        }
        match serde_json::from_slice(request).map_err(|_| invalid("invalid blob request"))? {
            tl_pack::BlobPacket::Write(pack) => {
                send(lane, &scope.reserve(pack)?).await?;
                scope.accept(receive(lane).await??).await?;
                send(lane, &()).await?;
            }
            packet => send(lane, &scope.request(packet).await?).await?,
        }
    }
}

pub(super) async fn execute(
    (slot, crowd): (Slot, tl_coord::Crowd),
    online: mpsc::Sender<Work>,
    job: &tl_job::JobAssignment,
    payload: JobPayload<&mut tl_store::JobAccess<Provider>>,
    pack: impl FnOnce() -> Result<fs::File> + Send + 'static,
    secrets: &tl_core::Map<String, tl_job::SecretGrant>,
    peers: Option<&peers::Peers>,
) -> Result<Result<Vec<tl_job::JobEvent>>> {
    // Keep credentials separate from the durable assignment and scope
    // them to exactly the operation selected for this authenticated node.
    let mut values = tl_core::Map::new();
    if let tl_job::JobTask::Execute(work) = &job.task {
        for name in work.operation.secret_names() {
            let grant = secrets.get(name).ok_or_else(|| invalid("missing worker grant"))?;
            let checkpoint = if work.operation.uses_actor_secret(name) { grant.checkpoint } else { None };
            values.insert(name, tl_job::SecretGrant { value: grant.value.clone(), checkpoint });
        }
    }
    let recoverable = values.is_empty();
    let mut lease = Attempt { guard: Some(crowd.wait(slot.lock_owned()).await), online };
    let session =
        lease.guard.as_mut().and_then(|g| g.as_mut()).ok_or_else(|| runtime("lost compute session"))?;
    let lane = &session.lane;
    let mut projection = None;
    let (grants, access) = match payload {
        JobPayload::Compute(access) => {
            let mut inputs = access
                .selected_inputs(|action| async move {
                    send(lane, &action).await?;
                    receive(lane).await?
                })
                .await?;
            if let Some(peers) = peers {
                peers.warm(job, &mut inputs.inputs).await?;
                projection = peers.projection(job, &mut inputs)?;
            }
            (JobPayload::Compute(inputs), Some(access))
        }
        JobPayload::Build(request) => (JobPayload::Build(request), None),
    };
    // A verified immutable snapshot remains available until cancellation or a
    // different revision replaces it. Never reuse across sessions.
    if session.source.as_ref() == Some(&job.git_sha) {
        send(lane, &(job, &grants, 0u64, values)).await?;
    } else {
        let file = tokio::task::spawn_blocking(pack).await.map_err(runtime)??;
        let length = file.metadata().map_err(runtime)?.len();
        if !(1..=64 << 20).contains(&length) {
            return Err(invalid("Git pack exceeds the staging budget"));
        }
        send(lane, &(job, &grants, length, values)).await?;
        send_pack(lane, file, length).await?;
    }
    let Some(access) = access else {
        let result = receive(lane).await?;
        session.source = result.is_ok().then(|| job.git_sha.clone());
        lease.guard.take();
        return Ok(result);
    };
    let JobPayload::Compute(inputs) = &grants else { return Err(tl_core::Error::PlanStale) };
    let mut blobs = access.blob_scope(inputs);
    let recovery = recoverable.then_some(&*access);
    let trusted = peers.is_some_and(|p| p.trusted);
    if access.has_bundle() {
        let frames = futures::stream::try_unfold(blobs, |mut scope| async move {
            let mut item = next_output(lane, &mut scope, recovery, trusted, None).await??;
            if let tl_stream::PortMessage::Block(ref port, ref mut info) = item {
                scope.authorize(info, trusted)?;
                if let Some(peers) = peers {
                    peers.remember(info, inputs.inputs.deferred(port))?;
                }
            }
            Ok(Some((item, scope)))
        });
        let ports = access
            .receive_ports(frames, |grant| async move {
                send(lane, &grant).await?;
                receive(lane).await?
            })
            .await?;
        send(lane, &ports).await?;
    } else {
        let mut writer = access.blocks()?;
        // Blocks waiting to share the next block's upload; never answered.
        let mut shared = Vec::new();
        let receipt = loop {
            // One frame carries a whole batch: a header per frame would
            // pay a lane credit round trip every few blocks.
            let batch: Vec<tl_store::ReceivedBlock> =
                match next_output(lane, &mut blobs, recovery, trusted, Some(&mut writer)).await? {
                    Err(e) => return Ok(Err(e)),
                    Ok(None) => {
                        if access.has_actor() {
                            let receipt = receive(lane).await??;
                            access
                                .accept_actor(receipt, |grant| async move {
                                    send(lane, &grant).await?;
                                    receive(lane).await?
                                })
                                .await?;
                        }
                        let trace =
                            if access.completion_order() { Some(receive(lane).await??) } else { None };
                        break writer.finish_with_trace(trace).await?;
                    }
                    Ok(Some(batch)) => batch,
                };
            if batch.is_empty() || batch.len() > OUTPUT_BATCH {
                return Err(invalid("invalid output block batch"));
            }
            let last = batch.len() - 1;
            for (i, mut info) in batch.into_iter().enumerate() {
                blobs.authorize(&mut info, trusted)?;
                if writer.temporary() {
                    writer = writer.retain(info.clone())?;
                    if let Some(peers) = peers {
                        peers.remember(&info, inputs.inputs.deferred(""))?;
                    }
                    continue;
                }
                if info.block().is_shared() {
                    shared.push(info.clone());
                    writer = writer.stage(info)?;
                    continue;
                }
                // Only the batch's last block closes a shared upload.
                if i != last {
                    return Err(invalid("an unshared block must end its batch"));
                }
                let (pending, grant) = writer.reserve(info.clone())?;
                send(lane, &grant).await?;
                writer = match receive(lane).await? {
                    Ok(etag) => {
                        let next = pending.accept(etag).await?;
                        for info in shared.drain(..).chain([info]) {
                            if let Some(peers) = peers {
                                peers.remember(&info, inputs.inputs.deferred(""))?;
                            }
                        }
                        next
                    }
                    Err(e) => return Ok(Err(e)),
                };
            }
        };
        send(lane, &receipt).await?;
    }
    let scopes = match receive(lane).await? {
        Ok(scopes) => scopes,
        Err(e) => return Ok(Err(e)),
    };
    send(lane, &access.coverage(scopes)?).await?;
    let result = receive(lane).await?;
    session.source = result.is_ok().then(|| job.git_sha.clone());
    lease.guard.take();
    if result.is_ok()
        && let Some(partition) = projection
    {
        partition.await?;
    }
    Ok(result)
}

/// How long a job waits for a slot.
const ROOM: std::time::Duration = std::time::Duration::from_secs(60);

impl Nodes {
    /// A free slot of an authorized node, waiting while an idle actor
    /// session makes room.
    pub(super) async fn trusted(&self) -> Result<(std::net::IpAddr, String, Attempt)> {
        let until = tokio::time::Instant::now() + ROOM;
        self.4
            .wait(async {
                loop {
                    let full = match self.free() {
                        Ok(slot) => return Ok(slot),
                        Err(full) => full,
                    };
                    let joined = self.0.lock().unwrap().iter().any(|w| w.trusted && !w.query.is_closed());
                    if !joined || tokio::time::Instant::now() > until {
                        return Err(full);
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                }
            })
            .await
    }

    fn free(&self) -> Result<(std::net::IpAddr, String, Attempt)> {
        self.0
            .lock()
            .unwrap()
            .iter()
            .filter(|w| w.trusted && !w.query.is_closed())
            .find_map(|w| {
                w.compute.iter().take(w.slots).find_map(|s| {
                    let guard = s.clone().try_lock_owned().ok()?;
                    guard.as_ref()?;
                    Some((w.peer.ip, w.id.clone(), Attempt { guard: Some(guard), online: w.query.clone() }))
                })
            })
            .ok_or_else(|| runtime("no trusted worker slot available"))
    }

    pub(super) async fn maintenance<T: serde::de::DeserializeOwned>(
        &self,
        task: tl_stream::RemoteTask,
    ) -> Result<T> {
        let (_, _, mut lease) = self.trusted().await?;
        let lane = &lease
            .guard
            .as_ref()
            .and_then(|g| g.as_ref())
            .ok_or_else(|| runtime("lost maintenance slot"))?
            .lane;
        let reply = tokio::select! {
            _ = lease.online.closed() => return Err(runtime("maintenance worker disconnected")),
            result = timeout(Duration::from_secs(900),async {
                send(lane, &task).await?;
                receive(lane).await
            }) => result.map_err(|_| runtime("maintenance grant expired"))??,
        };
        lease.guard.take();
        reply
    }
}
