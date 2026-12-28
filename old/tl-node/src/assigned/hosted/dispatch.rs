//! Bind admitted work to its immutable Git snapshot and resource reservation.
use super::*;
use std::io::Write;
use tl_job::JobPayload;
use tokio::sync::oneshot;

pub(super) async fn unpack(
    lane: &Lane<'_>,
    sha: tl_run::GitRevision,
    mut length: u64,
) -> Result<(tempfile::TempDir, tl_run::GitRevision, Arc<GitVfs>)> {
    if !(1..=64 << 20).contains(&length) {
        return Err(invalid("invalid assigned source length"));
    }
    let mut file = tempfile::tempfile().map_err(runtime)?;
    while length > 0 {
        let data = lane.receive().await?;
        if data.is_empty() || data.len() as u64 > length {
            return Err(invalid("source length mismatch"));
        }
        length -= data.len() as u64;
        file.write_all(&data).map_err(runtime)?;
    }

    tokio::task::spawn_blocking(move || {
        let dir = tempfile::tempdir().map_err(runtime)?;
        let source = tl_repo::GitRepository::unpack_assignment(dir.path(), sha.as_str(), file)?;
        Ok((dir, sha, Arc::new(source)))
    })
    .await
    .map_err(runtime)?
}

pub(super) async fn assignments(
    lane: &Lane<'_>,
    capacity: &Capacity,
    cache: &crate::peers::Cache,
) -> Result<()> {
    let mut cached = None;
    loop {
        let data = lane.receive().await?;
        if let Some(header) = data.strip_prefix(b"A") {
            send(lane, actor::run(lane, capacity, cache, header).await).await?;
            continue;
        }
        if let Some(header) = data.strip_prefix(b"S") {
            send(lane, slice::slice(lane, header, capacity).await).await?;
            continue;
        }
        // Control tasks are tagged. Compute/build assignments are tuples.
        if data.first() == Some(&b'{') {
            match serde_json::from_slice(&data).map_err(|_| invalid("invalid control assignment"))? {
                tl_stream::RemoteTask::Edit(input) => send(lane, edit(lane, *input).await).await?,
                tl_stream::RemoteTask::Select(mask) => send(lane, refresh::select(mask).await).await?,
                tl_stream::RemoteTask::Repack(job) => send(lane, job.perform().await).await?,
                tl_stream::RemoteTask::Sample(uri, format) => {
                    send(lane, files::remote_version(uri, format).await).await?
                }
            }
            continue;
        }
        let (job, inputs, length, values): (
            JobAssignment,
            JobPayload<RemoteInputs>,
            u64,
            Map<String, tl_job::SecretGrant>,
        ) = serde_json::from_slice(&data).map_err(|_| invalid("invalid assignment metadata"))?;
        drop(data);
        job.validate()?;
        if length > 64 << 20 {
            return Err(invalid("source pack exceeds capacity"));
        }
        let reply = async {
            if length > 0 {
                cached = Some(unpack(lane, job.git_sha.clone(), length).await?);
            }
            let source = cached
                .as_ref()
                .filter(|(_, sha, _)| sha == &job.git_sha)
                .map(|(_, _, source)| source.clone())
                .ok_or_else(|| invalid("missing assigned Git revision"))?;
            let _reservation = cache.claim(capacity, &job).await?;
            match inputs {
                JobPayload::Compute(mut grants) => {
                    let (pager, mut pages) = pager();
                    let paged = grants.paged();
                    if paged {
                        grants.set_pager(pager);
                    }
                    let task = async {
                        let task = run(&job, source, grants, lane, cache);
                        tokio::pin!(task);
                        // Serve the scan's page requests while the job keeps
                        // running: a page waits for the lane's exchange lock,
                        // which the job's own writer may hold.
                        let mut fetching = futures::stream::FuturesUnordered::new();
                        loop {
                            tokio::select! {
                                result = &mut task => break result,
                                Some((root, start, reply)) = pages.recv(), if paged => {
                                    fetching.push(async move {
                                        let _ = reply.send(input_page(lane, root, start).await);
                                    });
                                }
                                Some(()) = futures::StreamExt::next(&mut fetching), if !fetching.is_empty() => {}
                            }
                        }
                    };
                    crate::with_secrets(
                        Arc::new(values),
                        crate::process::limits::enforce(job.resources.clone(), task),
                    )
                    .await
                }
                JobPayload::Build(request) => {
                    let (_keep, stop) = watch::channel(false);
                    crate::build(Arc::new(job), source, request, stop).await.map(Vec::from)
                }
            }
        }
        .await;
        send(lane, reply).await?;
    }
}

pub(crate) type PageRequest = (tl_core::Hash, u64, oneshot::Sender<Result<tl_pack::QueryGrants>>);

/// A pager whose requests the assignment's dispatch loop answers on the lane.
pub(crate) fn pager() -> (tl_pack::Pager, mpsc::Receiver<PageRequest>) {
    let (requests, pages) = mpsc::channel::<PageRequest>(1);
    let pager: tl_pack::Pager = Arc::new(move |root, start| {
        let requests = requests.clone();
        Box::pin(async move {
            let (reply, answer) = oneshot::channel();
            requests.send((root, start, reply)).await.map_err(|_| runtime("input pages closed"))?;
            answer.await.map_err(|_| runtime("input pages closed"))?
        })
    });
    (pager, pages)
}

async fn input_page(lane: &Lane<'_>, root: tl_core::Hash, start: u64) -> Result<tl_pack::QueryGrants> {
    let _guard = lane.exchange.lock().await;
    let mut data = vec![b'G'];
    serde_json::to_writer(&mut data, &(root, start)).map_err(runtime)?;
    lane.stream.send(Payload::Bytes(data.into())).await?;
    receive(lane).await
}
