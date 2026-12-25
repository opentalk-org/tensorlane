//! Joined query worker. Only the authenticated project issues assignments.
use crate::process::ipc::Limited;
use arrow_ipc::writer::StreamWriter;
use futures::StreamExt;
use std::{
    os::{
        linux::net::SocketAddrExt,
        unix::net::{SocketAddr, UnixListener, UnixStream},
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tl_core::{Result, invalid, runtime};
use tl_job::{Capacity, Heartbeat, QueryAssignment, RustSource, WorkerId};
use tl_net::{Channel, Credit, Payload, PeerStream, Socket};
use tl_sql::{Batches, DataFusion, Engine};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

mod shuffle;

type Lane = Channel<Payload>;

// A Linux abstract socket disappears on crash. Authenticate both local peers
// by uid. Separate HOME settings allow independent node processes in tests.
fn endpoint() -> Result<(SocketAddr, u32)> {
    let home = std::env::var_os("HOME").ok_or_else(|| invalid("missing node home"))?;
    let uid = tokio::net::UnixStream::pair().map_err(runtime)?.0.peer_cred().map_err(runtime)?.uid();
    let name = tl_core::digest("node-control", [&uid.to_be_bytes()[..], home.as_encoded_bytes()]);
    Ok((SocketAddr::from_abstract_name(name.as_bytes()).map_err(runtime)?, uid))
}

pub async fn control(scale: Option<&str>) -> Result<()> {
    let n = match scale {
        Some(s) => s
            .strip_prefix("ops=")
            .and_then(|n| n.parse::<u8>().ok())
            .filter(|&n| (n as usize) <= Capacity::COMPUTE_STREAMS)
            .ok_or_else(|| invalid("expected ops=0..8"))?,
        None => u8::MAX,
    };
    let (addr, uid) = endpoint()?;
    let link = UnixStream::connect_addr(&addr).map_err(|_| runtime("no local node running"))?;
    link.set_nonblocking(true).map_err(runtime)?;
    let mut link = tokio::net::UnixStream::from_std(link).map_err(runtime)?;
    if link.peer_cred().map_err(runtime)?.uid() != uid {
        return Err(invalid("unexpected node owner"));
    }
    link.write_u8(n).await.map_err(runtime)?;
    match link.read_u8().await.map_err(runtime)? {
        0 => Ok(()),
        _ => Err(invalid("requested slots exceed node capacity")),
    }
}

async fn maintain(
    beats: &Lane,
    capacity: &Capacity,
    cache: &crate::peers::Cache,
    scale: &mut Option<usize>,
) -> Result<()> {
    let host = std::fs::read_to_string("/proc/sys/kernel/hostname").map_err(runtime)?;
    let mut node = Heartbeat {
        worker: WorkerId(host.trim().to_owned()),
        labels: std::env::var("TL_NODE_LABELS")
            .unwrap_or_else(|_| "cpu".into())
            .split(',')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
            .collect(),
        region: std::env::var("TL_REGION").unwrap_or_default(),
        abi: RustSource::ABI.into(),
        free: capacity.clone(),
        can_build_rust: capacity.ram_bytes >= 1536 << 20 && crate::build::sdk_path()?.is_file(),
        peer_addr: cache.peer_addr()?,
        warm_ops: Default::default(),
        warm_artifacts: Default::default(),
    };
    let (addr, uid) = endpoint()?;
    let listener = UnixListener::bind_addr(&addr).map_err(runtime)?;
    listener.set_nonblocking(true).map_err(runtime)?;
    let listener = tokio::net::UnixListener::from_std(listener).map_err(runtime)?;
    let mut tick = tokio::time::interval(Duration::from_secs(3));
    // A rejoined session keeps the operator's last `--scale`.
    let mut slots = Some(scale.map_or(capacity.compute_slots(), |n| n.min(capacity.compute_slots())));
    let mut reply: Option<tokio::net::UnixStream> = None;
    loop {
        let mut stats = crate::usage(&std::env::temp_dir(), false)?;
        stats.peer_cache_bytes = cache.bytes();
        cache.heartbeat(capacity, &mut node)?;
        let data = serde_json::to_vec(&(&node, slots, &stats, &stats.input_rows)).map_err(runtime)?;
        beats.send(Payload::Bytes(data.into())).await?;
        let ack = beats.receive().await?.ok_or_else(|| runtime("control session disconnected"))?;
        if ack.size() != 0 {
            let Payload::Bytes(data) = &*ack else {
                return Err(invalid("invalid heartbeat acknowledgement"));
            };
            for run in serde_json::from_slice::<Vec<String>>(data).map_err(runtime)? {
                cache.pipes.retire(&run)?;
            }
        }
        if let Some(mut stream) = reply.take() {
            let _ = stream.write_u8(0).await;
        }
        if slots.is_none() {
            return Ok(());
        }
        tokio::select! {
            _=tick.tick()=>(),
            control=listener.accept()=>{
                let (mut stream,_)=control.map_err(runtime)?;
                if stream.peer_cred().map_err(runtime)?.uid()!=uid {continue;}
                let Ok(Ok(n))=tokio::time::timeout(Duration::from_secs(1),stream.read_u8()).await else {continue};
                if n!=u8::MAX && n as usize>capacity.compute_slots() {
                    let _=stream.write_u8(1).await;
                    continue;
                }
                slots=(n!=u8::MAX).then_some(n as usize);
                if slots.is_some() {*scale=slots;}
                reply=Some(stream);
            }
        }
    }
}

/// Serve the host until the node drains. The host fences every session
/// whose peer exchange failed (runtime.md transport), and a lost link ends
/// the session too. Both are `Runtime` errors: rejoin with a new session and
/// the last requested scale. Authorization and capacity errors stop the node.
pub async fn serve<F, C>(connect: F) -> Result<()>
where
    F: Fn() -> C,
    C: std::future::Future<Output = Result<Socket>>,
{
    const FIRST: Duration = Duration::from_millis(100);
    let mut scale = None;
    let mut socket = connect().await?;
    let mut delay = FIRST;
    loop {
        let started = std::time::Instant::now();
        match join(socket, &mut scale).await {
            Ok(()) => return Ok(()),
            Err(error @ tl_core::Error::Runtime(_)) => eprintln!("node session ended: {error}; rejoining"),
            Err(error) => return Err(error),
        }
        // A session that ran for a while resets the backoff. One that the
        // host closes at once backs off up to ten seconds.
        if started.elapsed() > Duration::from_secs(30) {
            delay = FIRST;
        }
        socket = loop {
            tokio::time::sleep(delay).await;
            delay = (delay * 2).min(Duration::from_secs(10));
            match connect().await {
                Ok(socket) => break socket,
                Err(tl_core::Error::Runtime(_)) => continue,
                Err(error) => return Err(error),
            }
        };
    }
}

async fn join(socket: Socket, scale: &mut Option<usize>) -> Result<()> {
    let mut windows = [Credit { frames: 4, bytes: 1 << 20 }; Capacity::NODE_STREAMS];
    windows[2] = tl_net::TUNNEL_WINDOW; // The peer lane.
    let mut lanes = tl_net::session(socket, &windows)?;
    let (jobs, beats) = (lanes.remove(1), lanes.remove(0));
    let peers = lanes.remove(0);
    let cache = crate::peers::Cache::bind().await?;
    let capacity = crate::local_capacity(&std::env::temp_dir())?;
    if capacity.cpu_millis < 1000 || capacity.ram_bytes < 512 << 20 {
        return Err(invalid("insufficient capacity for SQL"));
    }
    let engine = DataFusion::with_spill(256 << 20, 1, crate::query::spill(&capacity))?;
    let mut compute = lanes
        .iter()
        .map(|lane| crate::assigned::hosted::serve(lane, &capacity, &cache))
        .collect::<futures::stream::FuturesUnordered<_>>();
    tokio::select! {
        result = maintain(&beats,&capacity,&cache,scale) => result,
        result = work(&jobs, engine,&cache) => result,
        result = crate::peers::serve(&cache,&peers) => result,
        result = compute.next() => result.ok_or_else(||runtime("no compute lanes"))?,
    }
}

type Request<Q> = tl_job::QueryTask<
    (Q, Vec<tl_sql::CatalogView>, tl_pack::QueryGrants),
    tl_pack::VerifyPack,
    tl_pack::MediaRange,
    Box<tl_stream::SqlProjection>,
>;

async fn catalog(lane: &Lane, grants: &mut tl_pack::QueryGrants, mut remaining: u64) -> Result<bool> {
    use std::io::Write;
    let mut file = tempfile::tempfile().map_err(runtime)?;
    while remaining > 0 {
        let frame = lane.receive().await?.ok_or_else(|| runtime("catalog interrupted"))?;
        let Payload::Bytes(data) = &*frame else { return Err(invalid("invalid catalog frame")) };
        if data.is_empty() {
            return Ok(false);
        }
        remaining = remaining.checked_sub(data.len() as u64).ok_or_else(|| invalid("catalog overrun"))?;
        file.write_all(data).map_err(runtime)?;
    }
    grants.attach_catalog(file)?;
    Ok(true)
}

async fn work(lane: &Lane, engine: DataFusion, cache: &crate::peers::Cache) -> Result<()> {
    while let Some(frame) = lane.receive().await? {
        let Payload::Bytes(data) = &*frame else { return Err(invalid("invalid assignment")) };
        // A cancellation can cross a completed reply.
        if data.is_empty() {
            continue;
        }
        let mut job: QueryAssignment<Request<_>> = serde_json::from_slice(data).map_err(runtime)?;
        drop(frame);
        // Consume all metadata before the cancellation select can poll the
        // same lane. An empty frame cancels a metadata transfer in progress.
        let mut cancelled = false;
        if let Request::Query((_, _, grants)) = &mut job.request
            && let length @ 1.. = grants.catalog_len()?
        {
            cancelled = !tokio::time::timeout(Duration::from_secs(900), catalog(lane, grants, length))
                .await
                .map_err(runtime)??;
        }
        // A paged input requests each later grant page on this lane.
        let (pager, mut pages) = crate::assigned::hosted::pager();
        let run = async {
            if cancelled {
                return Err(runtime("SQL cancelled"));
            }
            let now = SystemTime::now().duration_since(UNIX_EPOCH).map_err(runtime)?;
            let ttl = job.expires_at_s.saturating_sub(now.as_secs());
            if !(1..=900).contains(&ttl) {
                return Err(invalid("expired SQL assignment"));
            }
            let (request, views, grants) = match job.request {
                Request::Query(args) => args,
                Request::Projection(projection) => {
                    use tl_sql::View;
                    let inputs = projection.inputs()?;
                    let rows = if projection.spec.filtered() {
                        engine.filtered_from(&projection.spec, inputs, projection.first)?
                    } else {
                        engine.view(&projection.spec, inputs)?
                    };
                    return tokio::time::timeout(
                        Duration::from_secs(ttl),
                        projection.publish(&cache.pipes, rows),
                    )
                    .await
                    .map_err(runtime)?;
                }
                Request::Doctor => {
                    let report =
                        tokio::task::spawn_blocking(crate::build::audit).await.map_err(runtime)??;
                    return fragments(lane, &serde_json::to_vec(&report).map_err(runtime)?).await;
                }
                Request::Range(grant) => {
                    let bytes = tokio::time::timeout(Duration::from_secs(ttl), grant.read())
                        .await
                        .map_err(runtime)??;
                    return fragments(lane, &bytes).await;
                }
                Request::Verify(pack) => {
                    return tokio::time::timeout(Duration::from_secs(ttl), pack.verify())
                        .await
                        .map_err(runtime)?;
                }
            };
            let mut grants = grants;
            if grants.paged() {
                grants.set_pager(pager);
            }
            let bounds = grants.stream_boundaries();
            let observed = tl_pack::Observed::default();
            let verify = observed.check(&grants);
            tokio::time::timeout(Duration::from_secs(ttl), async {
                let rows = if grants.shuffle().is_some() {
                    let buckets = shuffle::exchange(lane, cache, &job.id, &views, &grants, &observed).await?;
                    engine.query(request, &views, move |scan| buckets.scan(scan)).await?
                } else {
                    engine.query(request, &views, move |scan| grants.scan(scan, &observed)).await?
                };
                stream_rows(lane, rows, bounds, verify).await
            })
            .await
            .map_err(runtime)?
        };
        tokio::pin!(run);
        let mut waiting = std::collections::VecDeque::new();
        let result = loop {
            tokio::select! {
                result = &mut run => break result,
                Some((root, start, reply)) = pages.recv() => {
                    let mut data = vec![b'G'];
                    serde_json::to_writer(&mut data, &(root, start)).map_err(runtime)?;
                    lane.send(Payload::Bytes(data.into())).await?;
                    waiting.push_back(reply);
                }
                frame = lane.receive() => match frame? {
                    Some(frame) if frame.size()==0 => break Err(runtime("SQL cancelled")),
                    Some(frame) if !waiting.is_empty() => {
                        let Payload::Bytes(data) = &*frame else { return Err(invalid("invalid SQL page")) };
                        let page = serde_json::from_slice(data).map_err(|_| invalid("invalid SQL page"))?;
                        if let Some(reply) = waiting.pop_front() {
                            let _ = reply.send(page);
                        }
                    }
                    _ => return Err(invalid("interrupted SQL assignment")),
                },
            }
        };
        // Every page request is answered, even after the query stopped.
        while !waiting.is_empty() {
            match lane.receive().await? {
                Some(frame) if frame.size() == 0 => continue,
                Some(_) => drop(waiting.pop_front()),
                None => return Err(runtime("lost coordinator during SQL paging")),
            }
        }
        let done = serde_json::to_vec(&(job.id.clone(), result)).map_err(runtime)?;
        lane.send(Payload::Bytes(done.into())).await?;
    }
    Ok(())
}

async fn fragments(lane: &Lane, data: &[u8]) -> Result<()> {
    for part in data.chunks((1 << 20) - 1) {
        let mut fragment = vec![0];
        fragment.extend_from_slice(part);
        lane.send(Payload::Bytes(fragment.into())).await?;
    }
    Ok(())
}

async fn stream_rows(
    lane: &Lane,
    mut rows: Batches,
    (first, last): (bool, bool),
    verify: impl Fn(&arrow_array::RecordBatch) -> Result<()>,
) -> Result<()> {
    let mut writer = StreamWriter::try_new(Limited { out: Vec::new(), remaining: 64 << 20 }, rows.schema())
        .map_err(runtime)?;
    // Contiguous shards form one Arrow IPC stream. Only the leading node
    // emits the schema and only the trailing node closes the stream.
    if !first {
        writer.get_mut().out.clear();
    }
    loop {
        let batch = rows.next().await.transpose()?;
        if let Some(batch) = &batch {
            verify(batch)?;
            writer.write(batch).map_err(runtime)?;
        } else if last {
            writer.finish().map_err(runtime)?;
        }
        let sink = writer.get_mut();
        fragments(lane, &sink.out).await?;
        sink.out.clear();
        sink.remaining = 64 << 20;
        if batch.is_none() {
            return Ok(());
        }
    }
}

/// Run inside the authenticated SDK client. This upload grants no read access.
pub async fn upload_edit(grant: Vec<u8>, rows: Vec<u8>) -> Result<Vec<(String, String)>> {
    let grants = serde_json::from_slice(&grant).map_err(|_| invalid("invalid edit grant"))?;
    tl_pack::WriteGrant::upload_edit(grants, rows.into()).await
}
