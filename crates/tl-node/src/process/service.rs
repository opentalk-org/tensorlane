//! A single authenticated peer, one assigned worker and one grant for the
//! durable prefix. The owner and launcher receive no call or result payloads.
use super::{secret::Service, stage::Stage, wire};
use std::{path::PathBuf, pin::Pin, sync::Arc, time::Duration};
use tl_core::{Result, invalid, runtime};
use tl_job::{JobAssignment, JobEvent, JobTask, JobUpdate};
use tl_repo::GitVfs;
use tl_run::Preview;
use tl_stream::ActorJournal;
use tokio::{
    io::{AsyncReadExt, AsyncWrite, AsyncWriteExt},
    net::{UnixListener, UnixStream},
    sync::{oneshot, watch},
};

mod calls;
const LIMIT: usize = 64 << 20;

async fn write(socket: &mut (impl AsyncWrite + Unpin), tag: u8, bytes: &[u8]) -> Result<()> {
    if bytes.is_empty() || bytes.len() > LIMIT {
        return Err(invalid("invalid actor frame length"));
    }
    socket.write_u8(tag).await.map_err(runtime)?;
    socket.write_u32(bytes.len() as u32).await.map_err(runtime)?;
    socket.write_all(bytes).await.map_err(runtime)
}

async fn connect(
    job: &JobAssignment,
    id: &str,
    ticket: &str,
    ready: oneshot::Sender<JobEvent>,
) -> Result<UnixStream> {
    let private = tempfile::tempdir().map_err(runtime)?;
    let address = private.path().join("host.sock");
    let listener = UnixListener::bind(tl_net::HostSocket::new(private.path())?).map_err(runtime)?;
    let address = address.to_str().ok_or_else(|| invalid("non-UTF8 actor socket"))?.to_owned();
    let event = JobEvent {
        sequence: 0,
        lease: job.lease.clone(),
        update: JobUpdate::ActorReady { actor: id.to_owned(), address },
    };
    ready.send(event).map_err(|_| runtime("actor lease closed"))?;
    tokio::time::timeout(Duration::from_secs(10), async {
        let (mut peer, _) = listener.accept().await.map_err(runtime)?;
        let mut proof = [0; 32];
        peer.read_exact(&mut proof).await.map_err(runtime)?;
        if peer.peer_cred().map_err(runtime)?.uid() != rustix::process::geteuid().as_raw()
            || ticket.as_bytes() != proof
        {
            return Err(invalid("unauthorized actor peer"));
        }
        Ok(peer)
    })
    .await
    .map_err(runtime)?
}

async fn begin(
    worker: &mut UnixStream,
    spec: &[u8],
    log: &mut impl ActorJournal,
    service: &Service,
) -> Result<(Vec<u8>, Vec<u8>)> {
    let saved = log.resume().await?;
    let context = format!("state/{}", log.next());
    let prior = saved.as_ref().map(|bytes| service.open(&context, bytes.clone())).transpose()?;
    if prior.is_some() != (log.next() != 0) {
        return Err(invalid("missing sealed actor state"));
    }
    worker.write_u32(spec.len() as u32).await.map_err(runtime)?;
    worker.write_all(spec).await.map_err(runtime)?;
    worker.write_u64(log.next()).await.map_err(runtime)?;
    if let Some(state) = &prior {
        if state.is_empty() || state.len() > LIMIT {
            return Err(invalid("invalid prior actor state"));
        }
        worker.write_u32(state.len() as u32).await.map_err(runtime)?;
        worker.write_all(state).await.map_err(runtime)?;
    }
    match worker.read_u8().await.map_err(runtime)? {
        b'M' => (),
        b'E' if service.confidential() => return Err(runtime("actor with secret failed to start")),
        b'E' => return Err(runtime(String::from_utf8_lossy(&wire::read(worker, 32768).await?))),
        _ => return Err(invalid("missing actor readiness")),
    }
    let methods = wire::read(worker, wire::CONTROL).await?;
    let state = calls::state(worker, LIMIT).await?;
    if prior.is_some_and(|p| p != state) {
        return Err(invalid("actor restored a different state"));
    }
    let state = match saved {
        Some(frame) => frame,
        None => service.seal(&context, state, LIMIT)?,
    };
    Ok((methods, state))
}

/// Run one assigned actor. The caller has already matched the log to the
/// job's lease and `cancelled` ends the session when that grant does.
pub fn start_actor(
    job: Arc<JobAssignment>,
    log: impl ActorJournal,
    mut cancelled: watch::Receiver<bool>,
    source: Arc<GitVfs>,
    ticket: String,
    ready: oneshot::Sender<JobEvent>,
) -> Pin<Box<dyn Future<Output = Result<JobEvent>> + Send>> {
    Box::pin(async move {
        let JobTask::StartActor { id, .. } = &job.task else {
            return Err(invalid("expected actor assignment"));
        };
        if ticket.len() != 32 {
            return Err(invalid("wrong actor revision or peer capability"));
        }

        let peer = connect(&job, id, &ticket, ready);
        let task = serve(job.clone(), source, peer, log, cancelled.clone());
        let cap = job.resources.clone();
        tokio::select! {
            biased;
            _ = cancelled.changed() => Err(tl_core::Error::PlanStale),
            result = super::limits::enforce(cap, task) => result,
        }
    })
}

pub(crate) async fn serve(
    job: Arc<JobAssignment>,
    source: Arc<GitVfs>,
    connect: impl Future<Output = Result<UnixStream>> + Send,
    mut log: impl ActorJournal,
    cancelled: watch::Receiver<bool>,
) -> Result<JobEvent> {
    job.validate()?;
    let JobTask::StartActor { id, spec } = &job.task else {
        return Err(invalid("expected actor assignment"));
    };
    if source.preview() != Preview::Commit(job.git_sha.clone()) {
        return Err(invalid("wrong actor revision"));
    }
    let mut call = spec.call.clone();
    let service = Service::bind(id, &mut call)?;
    let bytes = serde_json::to_vec(&call).map_err(runtime)?;
    if bytes.len() > wire::CONTROL {
        return Err(invalid("actor control exceeds worker budget"));
    }
    let disk = job.resources.disk_bytes;
    let stage = tokio::task::spawn_blocking(move || {
        let python = std::env::var_os("TL_WORKER_PYTHON").map(PathBuf::from);
        Stage::prepare(source, python, None, std::env::temp_dir(), disk, cancelled)
    })
    .await
    .map_err(runtime)??;
    let (mut child, mut worker) = stage.start(&["--service"]).await?;
    let (methods, state) = begin(&mut worker, &bytes, &mut log, &service).await?;
    let mut peer = connect.await?;
    peer.write_u64(log.next()).await.map_err(runtime)?;
    write(&mut peer, b'M', &methods).await?;
    calls::replay(&mut peer, &mut log, &service).await?;
    log.end_replay();
    calls::run(&mut peer, &mut worker, &mut log, state, &service).await?;
    worker.shutdown().await.map_err(runtime)?;
    if worker.read_u8().await.map_err(runtime)? != b'D' {
        return Err(invalid("incomplete actor session"));
    }
    wire::eof(&mut worker).await?;
    child.finish().await?;
    Ok(JobEvent {
        lease: job.lease.clone(),
        sequence: 1,
        update: JobUpdate::Finished { metrics: Default::default(), failed_rows: 0, segments_root: None },
    })
}
