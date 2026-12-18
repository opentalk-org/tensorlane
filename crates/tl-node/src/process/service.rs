//! A single authenticated peer, one assigned worker and one grant for the
//! durable prefix. The owner and launcher receive no call or result payloads.
use super::{stage::Stage, wire};
use std::{path::PathBuf, pin::Pin, sync::Arc, time::Duration};
use tl_core::{Result, invalid, runtime};
use tl_job::{JobAssignment, JobEvent, JobTask, JobUpdate};
use tl_repo::GitVfs;
use tl_run::Preview;
use tl_store::{ActorActivation, ActorJournal, ActorLog};
use tokio::{
    io::{AsyncReadExt, AsyncWrite, AsyncWriteExt},
    net::{UnixListener, UnixStream},
    sync::oneshot,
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
    let private = tempfile::tempdir_in("/tmp").map_err(runtime)?;
    let address = private.path().join("actor");
    let listener = UnixListener::bind(&address).map_err(runtime)?;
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
) -> Result<(Vec<u8>, Vec<u8>)> {
    let prior = log.resume().await?;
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
        b'E' => return Err(runtime(String::from_utf8_lossy(&wire::read(worker, 32768).await?))),
        _ => return Err(invalid("missing actor readiness")),
    }
    let methods = wire::read(worker, wire::CONTROL).await?;
    let state = calls::state(worker, LIMIT).await?;
    if prior.is_some_and(|p| p != state) {
        return Err(invalid("actor restored a different state"));
    }
    Ok((methods, state))
}

pub fn start_actor<S>(
    activation: ActorActivation<S, JobAssignment>,
    source: Arc<GitVfs>,
    ticket: String,
    ready: oneshot::Sender<JobEvent>,
) -> Pin<Box<dyn Future<Output = Result<JobEvent>> + Send>>
where
    ActorLog<S>: ActorJournal,
{
    Box::pin(async move {
        let (job, log) = activation.into_parts();
        let mut cancelled = log.cancellation();
        tokio::select! {
            biased;
            _ = cancelled.changed() => Err(tl_core::Error::PlanStale),
            result = serve(job, source, ticket, ready, log) => result,
        }
    })
}

async fn serve<S>(
    job: Arc<JobAssignment>,
    source: Arc<GitVfs>,
    ticket: String,
    ready: oneshot::Sender<JobEvent>,
    mut log: ActorLog<S>,
) -> Result<JobEvent>
where
    ActorLog<S>: ActorJournal,
{
    job.validate()?;
    let JobTask::StartActor { id, spec } = &job.task else {
        return Err(invalid("expected actor assignment"));
    };
    let lease = &job.lease;
    if !log.permits(
        id,
        &lease.run,
        &lease.store,
        lease.owner_term,
        &lease.authorization,
        lease.eviction_epoch,
    ) {
        return Err(tl_core::Error::PermissionDenied("actor log outside assigned lease".into()));
    }
    if source.preview() != Preview::Commit(job.git_sha.clone()) || ticket.len() != 32 {
        return Err(invalid("wrong actor revision or peer capability"));
    }
    let bytes = serde_json::to_vec(&spec.call).map_err(runtime)?;
    if bytes.len() > wire::CONTROL {
        return Err(invalid("actor control exceeds worker budget"));
    }
    let cancelled = log.cancellation();
    let disk = job.resources.disk_bytes;
    let stage = tokio::task::spawn_blocking(move || {
        let python = std::env::var_os("TL_WORKER_PYTHON").map(PathBuf::from);
        Stage::prepare(source, python, None, std::env::temp_dir(), disk, cancelled)
    })
    .await
    .map_err(runtime)??;
    let (mut child, mut worker) = stage.start(&["--service"])?;
    let (methods, state) = begin(&mut worker, &bytes, &mut log).await?;
    let mut peer = connect(&job, id, &ticket, ready).await?;
    peer.write_u64(log.next()).await.map_err(runtime)?;
    write(&mut peer, b'M', &methods).await?;
    calls::replay(&mut peer, &mut log).await?;
    log.end_replay();
    calls::run(&mut peer, &mut worker, &mut log, state).await?;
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
