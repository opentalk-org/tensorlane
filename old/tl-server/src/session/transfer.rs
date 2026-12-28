//! Relay short-lived grants only as opaque frames over authenticated streams.
//! The client and owner never receive a bucket key or the uploaded columns.
use super::{
    Caller, Lane, ObjectStore, Payload, PeerStream, Project, Reply, Result, edit, invalid, runtime, send,
};
use std::{collections::VecDeque, sync::Arc, time::Duration};
use tokio::sync::{Mutex, mpsc, oneshot};

/// What the holder of an exported table asks its owner for.
#[derive(serde::Deserialize, serde::Serialize)]
#[serde(untagged)]
enum ExportRequest {
    /// Payloads of these stored descriptors. An empty list ends the export.
    Blobs(Vec<String>),
    /// The grants of a root from this block on.
    Page(tl_core::Hash, u64),
    /// The states of the actors that this table comes from.
    States {},
}

/// A scan waiting for the next grants of an input from another store.
struct PageRequest {
    input: usize,
    root: tl_core::Hash,
    start: u64,
    reply: oneshot::Sender<tl_pack::QueryGrants>,
}

/// Later pages of `input`, requested through the session that relays them.
fn pager(input: usize, requests: mpsc::Sender<PageRequest>) -> tl_pack::Pager {
    Arc::new(move |root, start| {
        let requests = requests.clone();
        Box::pin(async move {
            let (reply, page) = oneshot::channel();
            let request = PageRequest { input, root, start, reply };
            requests.send(request).await.map_err(|_| runtime("input pages closed"))?;
            page.await.map_err(|_| runtime("input pages closed"))
        })
    })
}

pub(super) async fn fragment(lane: &Lane) -> Result<Vec<u8>> {
    receive(lane, 16384).await
}

async fn receive(lane: &Lane, limit: usize) -> Result<Vec<u8>> {
    let packet = lane.receive().await?.ok_or_else(|| invalid("interrupted transfer"))?;
    let Payload::Bytes(data) = &*packet else { return Err(invalid("unexpected transfer descriptor")) };
    match &data[..] {
        [tl_api::EDIT_FRAGMENT, body @ ..] if body.len() <= limit => Ok(body.to_vec()),
        _ => Err(invalid("malformed transfer frame")),
    }
}

pub(super) async fn forward(lane: &Lane, value: &impl serde::Serialize) -> Result<()> {
    let mut packet = vec![tl_api::EDIT_FRAGMENT];
    serde_json::to_writer(&mut packet, value).map_err(|_| invalid("invalid transfer frame"))?;
    if packet.len() > tl_api::FRAME_BYTES {
        return Err(invalid("transfer metadata exceeds frame limit"));
    }
    lane.send(Payload::Bytes(packet.into())).await
}

pub(super) async fn offer<S: ObjectStore + Clone + 'static>(
    lane: &Lane,
    owner: &Project<S>,
    caller: &Caller,
    branch: String,
    hosted: bool,
) -> Result<()> {
    let transfer = owner.offer(caller, branch, move |pack, reads| async move {
        send(lane, Reply::Offer(Box::new(pack))).await?;
        if hosted {
            forward(lane, &reads).await?;
            // Keep the source snapshot until the client worker has finished
            // copying the exact generation or declined the transfer.
            let ack: Vec<String> = packet(lane).await?;
            if !ack.is_empty() {
                return Err(invalid("invalid copy acknowledgement"));
            }
            return Ok(None);
        }
        packet(lane).await
    });
    if let Some(tag) = tokio::time::timeout(Duration::from_secs(300), transfer).await.map_err(runtime)?? {
        forward(lane, &tag).await?;
    }
    Ok(())
}

pub(super) async fn import<S: ObjectStore + Clone + 'static>(
    lane: &Lane,
    owner: &Project<S>,
    caller: &Caller,
    nodes: &crate::hosted::Nodes,
    destination: String,
    pack: tl_run::SourcePack,
) -> Result<()> {
    let mut file = tempfile::tempfile().map_err(runtime)?;
    edit::source(lane, &mut file).await?;
    let transfer = owner.import(
        caller,
        destination,
        pack,
        file,
        Box::new(move |grant| {
            Box::pin(async move {
                forward(lane, &grant).await?;
                packet(lane).await
            })
        }),
        Box::new(move |job| Box::pin(verify(nodes, job))),
    );
    let id = tokio::time::timeout(Duration::from_secs(300), transfer).await.map_err(runtime)??;
    send(lane, Reply::Moved(Some(id))).await
}

pub(super) async fn packet<T: serde::de::DeserializeOwned>(lane: &Lane) -> Result<T> {
    serde_json::from_slice(&receive(lane, tl_api::FRAME_BYTES - 1).await?)
        .map_err(|_| invalid("invalid transfer metadata"))
}

pub(super) async fn pull<S: ObjectStore + Clone + 'static>(
    lane: &Lane,
    owner: &Project<S>,
    caller: &Caller,
    request: tl_api::Pull,
    hosted: bool,
) -> Result<()> {
    let transfer = async {
        // An upstream export names a branch. An import always names a
        // canonical alias:project/branch and is local-owner only.
        if hosted || !request.name.contains(':') {
            if request.tables.is_empty() || request.tables.len() > 256 {
                return Err(invalid("invalid table count"));
            }
            let (branch, commit) = (&request.name, &request.commit);
            for table in request.tables {
                let query = Project::<S>::pull_query(&table, request.slice.as_deref());
                let (_, mut result) =
                    owner.shared_query(caller, branch.clone(), query, commit.clone(), table.clone()).await?;
                let job = result.batches();
                forward(lane, job).await?;
                loop {
                    match packet(lane).await? {
                        ExportRequest::Blobs(ids) if ids.is_empty() => break,
                        ExportRequest::Blobs(ids) => {
                            forward(lane, &owner.pull_grants(caller, &job.request.2, &ids)?).await?
                        }
                        ExportRequest::Page(root, start) => {
                            let page = owner.pull_page(caller, &job.request.2, root, start).await?;
                            forward(lane, &page).await?
                        }
                        ExportRequest::States {} => {
                            forward(lane, &owner.pull_states(caller, branch, commit, &table).await?).await?
                        }
                    }
                }
            }
            Ok(())
        } else {
            // Scans ask for pages while staging asks for descriptors. Each
            // request keeps the stream until its reply has arrived.
            let (requests, mut pages) = mpsc::channel(1);
            let exchange = &Mutex::new(());
            let pull = owner.pull(
                caller,
                request,
                Box::new(move || {
                    let requests = requests.clone();
                    Box::pin(async move {
                        let mut job: tl_job::QueryAssignment<(_, _, tl_store::IssuedGrants)> =
                            packet(lane).await?;
                        job.request.2.reads.set_pager(pager(0, requests));
                        Ok(job)
                    })
                }),
                Box::new(move |ids| {
                    Box::pin(async move {
                        let _turn = exchange.lock().await;
                        forward(lane, &ids).await?;
                        if ids.is_empty() { Ok(Vec::new()) } else { packet(lane).await }
                    })
                }),
                Box::new(move || {
                    Box::pin(async move {
                        let _turn = exchange.lock().await;
                        forward(lane, &ExportRequest::States {}).await?;
                        packet(lane).await
                    })
                }),
            );
            let serve = async {
                while let Some(PageRequest { root, start, reply, .. }) = pages.recv().await {
                    let _turn = exchange.lock().await;
                    forward(lane, &(root, start)).await?;
                    // A scan that already failed no longer wants its page.
                    let _ = reply.send(packet(lane).await?);
                }
                std::future::pending::<Result<()>>().await
            };
            let id = tokio::select! {
                id = pull => id?,
                failed = serve => return failed,
            };
            send(lane, Reply::Moved(Some(id))).await
        }
    };
    tokio::time::timeout(Duration::from_secs(300), transfer).await.map_err(runtime)?
}

/// The client's answer to the oldest page request, or none once it cancels.
async fn page_or_cancel(lane: &Lane) -> Result<Option<tl_pack::QueryGrants>> {
    let frame = lane.receive().await?.ok_or_else(|| invalid("interrupted SQL input"))?;
    let Payload::Bytes(data) = &*frame else { return Err(invalid("unexpected SQL descriptor")) };
    if let Some(page) = data.strip_prefix(&[tl_api::EDIT_FRAGMENT]) {
        return serde_json::from_slice(page).map(Some).map_err(|_| invalid("invalid SQL input page"));
    }
    let request: tl_api::Request = serde_json::from_slice(data).map_err(|_| invalid("invalid request"))?;
    match request.operation {
        tl_api::Operation::Cancel => Ok(None),
        _ => Err(invalid("unexpected SQL control packet")),
    }
}

pub(super) async fn federated<S: ObjectStore + Clone + 'static>(
    lane: &Lane,
    owner: &Project<S>,
    (caller, keys): (&Caller, &crate::identity::Keys),
    (branch, query): (String, tl_api::Query),
    tables: Vec<(String, String)>,
) -> Result<()> {
    if tables.is_empty() || tables.len() > 8 {
        return Err(invalid("expected one to eight remote inputs"));
    }
    let transfer = async {
        let (requests, mut pages) = mpsc::channel(1);
        let mut jobs = Vec::new();
        for (input, (alias, table)) in tables.into_iter().enumerate() {
            let mut job: tl_job::QueryAssignment<(_, _, tl_store::IssuedGrants)> = packet(lane).await?;
            job.request.2.reads.set_pager(pager(input, requests.clone()));
            jobs.push((alias, table, job));
        }
        let run = async {
            let result = owner.federated(caller, branch, query, jobs).await?;
            let budget = super::Budget::of(caller, keys, &result);
            super::sql::stream(lane, result, budget).await
        };
        tokio::pin!(run);
        let mut waiting = VecDeque::new();
        let result = loop {
            tokio::select! {
                result = &mut run => break result,
                Some(PageRequest { input, root, start, reply }) = pages.recv() => {
                    forward(lane, &(input, root, start)).await?;
                    waiting.push_back(reply);
                }
                page = page_or_cancel(lane) => {
                    let Some(page) = page? else { return Ok(()) };
                    let reply = waiting.pop_front().ok_or_else(|| invalid("unexpected input page"))?;
                    let _ = reply.send(page);
                }
            }
        };
        // The client answers every request, even one the query no longer
        // needs. The next operation must not find that answer on its stream.
        while waiting.pop_front().is_some() {
            if page_or_cancel(lane).await?.is_none() {
                return Ok(());
            }
        }
        result
    };
    tokio::time::timeout(Duration::from_secs(300), transfer).await.map_err(runtime)?
}

async fn verify(
    nodes: &crate::hosted::Nodes,
    job: tl_job::QueryAssignment<tl_pack::VerifyPack>,
) -> Result<()> {
    let mut rx = nodes.dispatch_task(&tl_job::QueryAssignment {
        id: job.id.clone(),
        expires_at_s: job.expires_at_s,
        request: tl_job::QueryTask::<(), _>::Verify(job.request),
    })?;
    let Some(Payload::Bytes(data)) = rx.recv().await else {
        return Err(runtime("verification node disconnected"));
    };
    let (id, result): (String, Result<()>) = serde_json::from_slice(&data).map_err(runtime)?;
    if id != job.id {
        return Err(invalid("unrelated verification response"));
    }
    result
}

pub(super) async fn delegate<S: ObjectStore + Clone + 'static>(
    lane: &Lane,
    owner: &Project<S>,
    caller: &Caller,
    hosted: super::Hosted<'_>,
    branch: String,
    target: tl_run::StoreId,
    action: tl_api::Delegation,
) -> Result<()> {
    let (nodes, auth) = hosted;
    let transfer = owner.delegate(caller, branch, action).await?;
    let origin = transfer.origin().clone();
    let ticket = nodes.offer(auth, caller, target, transfer)?;
    send(lane, Reply::Origin(Box::new(origin))).await?;
    forward(lane, &ticket.token()).await?;
    // The issuing session pins an unclaimed ticket. Once the receiver
    // consumes it the receiving task holds the source read guard instead.
    let ack: Vec<String> =
        tokio::time::timeout(Duration::from_secs(60), packet(lane)).await.map_err(runtime)??;
    drop(ticket);
    if !ack.is_empty() {
        return Err(invalid("unexpected transfer acknowledgement"));
    }
    Ok(())
}

pub(super) async fn accept<S: ObjectStore + Clone + 'static>(
    lane: &Lane,
    owner: &Project<S>,
    caller: &Caller,
    hosted: super::Hosted<'_>,
    remote: String,
    ticket: String,
) -> Result<()> {
    let (nodes, auth) = hosted;
    let transfer = nodes.claim(auth, caller, &remote, &ticket)?;
    send(lane, Reply::Claimed).await?;
    let transfer = owner.receive_transfer(
        caller,
        remote,
        transfer,
        Box::new(move |(reads, writes)| {
            Box::pin(async move {
                let mut tags = Vec::with_capacity(writes.len());
                for write in writes {
                    let copy = tl_pack::PackCopy::scoped(write, &reads)?;
                    tags.push(nodes.repack(copy).await?.ok_or(tl_core::Error::PlanStale)?);
                }
                Ok(tags)
            })
        }),
        Box::new(move |job| Box::pin(verify(nodes, job))),
        Box::new(move |(mut export, writer)| {
            Box::pin(async move { nodes.slice(export.job.batches(), writer).await })
        }),
    );
    let (origin, id) = tokio::time::timeout(Duration::from_secs(300), transfer).await.map_err(runtime)??;
    send(lane, Reply::Origin(Box::new(origin))).await?;
    send(lane, Reply::Moved(id)).await
}

pub(super) async fn export<S: ObjectStore + Clone + 'static>(
    lane: &Lane,
    owner: &Project<S>,
    caller: &Caller,
    branch: String,
) -> Result<()> {
    use std::io::Write;
    let (origin, inputs, mut pack) = owner.export_source(caller, branch).await?;
    send(lane, Reply::Origin(Box::new(origin))).await?;
    forward(lane, &inputs).await?;
    super::stream::encode(lane, tl_api::EDIT_FRAGMENT, move |mut writer| {
        std::io::copy(&mut pack, &mut writer).map_err(runtime)?;
        writer.flush().map_err(runtime)
    })
    .await
}

pub(super) async fn track<S: ObjectStore + Clone + 'static>(
    lane: &Lane,
    owner: &Project<S>,
    caller: &Caller,
    remote: String,
    origin: tl_run::Origin,
) -> Result<()> {
    let mut file = tempfile::tempfile().map_err(runtime)?;
    let inputs = packet(lane).await?;
    edit::source(lane, &mut file).await?;
    owner.track(caller, remote, origin, inputs, file).await
}

pub(super) async fn stage<S: ObjectStore + Clone + 'static>(
    lane: &Lane,
    owner: &Project<S>,
    caller: &Caller,
    source: tl_run::Preview,
) -> Result<()> {
    let file = owner.stage_source(caller, source.clone(), None).await?;
    send(lane, Reply::Source { needed: file.is_some() }).await?;
    if let Some(mut file) = file {
        edit::source(lane, &mut file).await?;
        owner.stage_source(caller, source, Some(file)).await?;
    }
    Ok(())
}
