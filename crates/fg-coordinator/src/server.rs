//! The coordinator server: client and node links, the publish intake and notices.
//!
//! - `rpc/<n>` (client): `Rpc`, then its rows as `Batch`* up to `Mark::End` (or the client's
//!   close); the answer is `Reply`, `Batch`*, `Mark::End`, or one `Failed`.
//! - `node` (node): `Hello` is answered by `Welcome`; `Beat`s keep the node alive (K7).
//! - `publish/<gen>/<table>` (node or writing client): `Ids` then `Part` for each seq, and
//!   `Landed`; `Ack`s and `Refused` go back on the same stream.
//! - `notice` (anyone): `Subscribe`, then a `Notice` per committed round, job end or fence. A
//!   subscriber more than `NOTICES` behind has its stream failed and subscribes again.

use crate::intake::{Answer, Pending};
use crate::{Shared, control::Query, validate::id_rows};
use fg_link::{Link, Listener, Stream};
use fg_model::ids::{GenId, JobId, TableId};
use fg_model::wire::{Committed, ErrorKind, Failure, Mark, Msg, Notice, Refused, Reply, Subscribe, Welcome};
use fg_model::{Error, Result};
use fg_store::auth::Grant;
use std::collections::BTreeMap;
use std::sync::{Arc, atomic::Ordering::Relaxed};
use tokio::sync::broadcast::error::RecvError;

/// The grant of a link with no token: a local or tokenless peer is the owner.
pub(crate) static LOCAL: std::sync::LazyLock<Grant> = std::sync::LazyLock::new(|| Grant {
    id: "local".into(),
    kind: fg_model::rpc::TokenKind::Owner,
    org: None,
    hosts: vec![],
    policy: None,
});

/// Serves a client link as `grant`, else as what its token grants here.
pub(crate) async fn serve_client(s: &Arc<Shared>, link: Link, grant: Option<Grant>) -> Result<()> {
    let link = Arc::new(link);
    let grant = Arc::new(match grant {
        Some(g) => g,
        None => match crate::preflight::admit(s, &link, false).await {
            Ok(g) => g.unwrap_or_else(|| LOCAL.clone()),
            Err(why) => return crate::preflight::refuse(&link, &why).await,
        },
    });
    while let Some(stream) = link.accept().await {
        let (s, grant) = (s.clone(), grant.clone());
        tokio::spawn(async move { route(&s, stream, &grant).await });
    }
    Ok(())
}

pub(crate) async fn serve_node(s: &Arc<Shared>, link: Link) -> Result<()> {
    let link = Arc::new(link);
    if let Err(why) = crate::preflight::admit(s, &link, true).await {
        return crate::preflight::refuse(&link, &why).await;
    }
    let node = s.fleet.lock().unwrap().join(link.clone());
    s.place_waiting().await;
    while let Some(stream) = link.accept().await {
        let s = s.clone();
        tokio::spawn(async move {
            match stream.name() {
                "node" => hello(&s, node, stream).await,
                _ => route(&s, stream, &LOCAL).await,
            }
        });
    }
    s.node_lost(node).await;
    Ok(())
}

/// `fg server`: one task per link, until a listener fails.
pub(crate) async fn serve(c: crate::Coordinator, clients: Listener, nodes: Listener) -> Result<()> {
    let node_side = c.clone();
    let nodes = tokio::spawn(async move {
        while let Ok(link) = nodes.accept().await {
            let c = node_side.clone();
            tokio::spawn(async move { c.serve_node(link).await });
        }
    });
    let served = async {
        loop {
            let link = clients.accept().await?;
            let c = c.clone();
            tokio::spawn(async move { c.serve_client(link, None).await });
        }
    };
    let out: Result<()> = served.await;
    nodes.abort();
    out
}

/// Streams any peer may open.
async fn route(s: &Arc<Shared>, stream: Stream, grant: &Grant) {
    let name = stream.name().to_owned();
    match name.split('/').collect::<Vec<_>>()[..] {
        ["rpc", _] => rpc(s, stream, grant).await,
        ["notice"] => notices(s, stream).await,
        ["blob", _] => crate::chains::serve_blobs(s, &stream).await,
        ["publish", g, t] => match (g.parse(), t.parse()) {
            (Ok(g), Ok(t)) => publish(s, (GenId(g), TableId(t)), stream).await,
            _ => stream.fail(&format!("bad stream name {name}")).await,
        },
        _ => stream.fail(&format!("the coordinator serves no stream {name}")).await,
    }
}

/// The most request rows one rpc may send, in Arrow bytes, blobs aside; larger edits append
/// through a write grant, whose rows never pass through the coordinator. A define's literal
/// streams, so the cap is per frame there (`literal`).
pub(crate) const REQUEST_BYTES: usize = 64 << 20;

/// A frame's rows in Arrow bytes, as sliced; blobs (bound for packs) count none.
fn bytes(b: &arrow_array::RecordBatch) -> usize {
    let slice = |c: &arrow_array::ArrayRef| c.to_data().get_slice_memory_size().unwrap_or(usize::MAX);
    let blob = b.schema().metadata().contains_key(fg_model::rpc::BLOBS);
    if blob { 0 } else { b.columns().iter().map(slice).fold(0, usize::saturating_add) }
}

/// A request's rows as they arrive, each frame within `REQUEST_BYTES`.
fn frames(stream: &Stream) -> crate::literal::Frames<'_> {
    let over = || Error::Invalid(format!("a frame of rows over {} MiB", REQUEST_BYTES >> 20));
    Box::pin(futures::stream::unfold(Some(stream), move |stream| async move {
        let frame = match stream?.recv().await {
            Ok(Some(Msg::Batch(b))) if bytes(&b) > REQUEST_BYTES => Err(over()),
            Ok(Some(Msg::Batch(b))) => return Some((Ok(b), stream)),
            Ok(Some(Msg::Mark(Mark::End)) | None) => return None,
            Ok(Some(_)) => Err(Error::Invalid("request rows are Batch messages".into())),
            Err(e) => Err(e),
        };
        Some((frame, None))
    }))
}

async fn rpc(s: &Arc<Shared>, stream: Stream, grant: &Grant) {
    let Ok(Some(Msg::Rpc(rpc))) = stream.recv().await else {
        return stream.fail("an rpc stream starts with Rpc").await;
    };
    if let fg_model::rpc::Rpc::Define { table, options } = &rpc {
        let defined = crate::literal::define(s, table, options, frames(&stream)).await;
        let answer = defined.map(|()| crate::ControlAnswer { reply: Reply::Done, rows: vec![] });
        return answered(&stream, answer.map_err(Into::into)).await;
    }
    let (mut rows, mut total) = (vec![], 0);
    loop {
        match stream.recv().await {
            Ok(Some(Msg::Batch(b))) => {
                total += bytes(&b);
                if total > REQUEST_BYTES {
                    let why =
                        format!("rows over {} MiB: append them with a write grant", REQUEST_BYTES >> 20);
                    return stream.fail(&why).await;
                }
                rows.push(b);
            }
            Ok(Some(Msg::Mark(Mark::End)) | None) => break,
            Ok(Some(_)) => return stream.fail("request rows are Batch messages").await,
            Err(_) => return,
        }
    }
    if let Some(query) = crate::control::query_of(&rpc) {
        return serve_query(s, &stream, query, grant, &rpc).await;
    }
    // Tokens, join URIs and updates are the owner's (cli.md "Mutating commands").
    use fg_model::rpc::Rpc::{ClusterToken, TokenCreate, TokenRevoke, Upgrade};
    let owners = matches!(rpc, TokenCreate { .. } | TokenRevoke { .. } | ClusterToken | Upgrade { .. });
    if owners && let Err(e) = fg_store::auth::authorize(grant, &fg_store::auth::Access::Admin) {
        let _ = stream.send(Msg::Failed(e.failure())).await;
        return;
    }
    let answer: futures::future::BoxFuture<_> = Box::pin(crate::system::control(s, rpc, rows));
    answered(&stream, answer.await).await
}

/// Sends a control request's answer, or its failure, and closes the stream.
async fn answered(stream: &Stream, answer: crate::control::Answer) {
    let sent = async {
        match answer {
            Ok(a) => {
                stream.send(Msg::Reply(a.reply)).await?;
                for b in a.rows {
                    stream.send(Msg::Batch(b)).await?;
                }
                stream.send(Msg::Mark(Mark::End)).await
            }
            Err(crate::ControlError::Fault(e)) => stream.send(Msg::Failed(e.failure())).await,
            Err(e) => {
                let kind = if matches!(e, crate::ControlError::Plan(_)) {
                    ErrorKind::Plan
                } else {
                    ErrorKind::Conflict
                };
                stream.send(Msg::Failed(Failure { kind, message: e.to_string() })).await
            }
        }
    };
    if sent.await.is_ok() {
        stream.close().await;
    }
}

/// A client query: `Reply::Done`, then each batch as the serve layer yields it, then the end;
/// or one `Failed`. `follow` (`Job.logs(follow=True)`) queries the job's later lines until it ends.
async fn serve_query(s: &Shared, stream: &Stream, q: Result<Query>, grant: &Grant, rpc: &fg_model::rpc::Rpc) {
    use arrow_array::{cast::AsArray, types::Int64Type};
    use futures::StreamExt;
    let follow = match rpc {
        fg_model::rpc::Rpc::Logs { job, op, follow: true } => Some((*job, op.as_deref())),
        _ => None,
    };
    let wait = crate::control::Wait::AtMost(std::time::Duration::from_millis(500));
    let (mut tail, mut after) = (follow.map(|f| (f, false)), None);
    let sent = async {
        let mut batches = match async { s.serve_query(&q?, grant).await }.await {
            Ok(b) => b,
            Err(e) => return stream.send(Msg::Failed(e.failure())).await,
        };
        stream.send(Msg::Reply(Reply::Done)).await?;
        loop {
            while let Some(b) = batches.next().await {
                let b = match b {
                    Ok(b) => b,
                    Err(e) => return stream.send(Msg::Failed(e.failure())).await,
                };
                let t = b.column_by_name("t").and_then(|t| t.as_primitive_opt::<Int64Type>());
                after = after.max(t.and_then(|t| t.iter().flatten().max()));
                stream.send(Msg::Batch(b)).await?;
            }
            let Some(((job, op), false)) = tail else { break };
            let ended = s.status(job, wait).await.map(|(state, _)| crate::jobs::terminal(state)); // then its lines are in
            let next = async {
                Ok::<_, Error>((
                    ended?,
                    s.serve_query(&crate::control::logs_query(job, op, after), grant).await?,
                ))
            };
            (tail, batches) = match next.await {
                Ok((ended, b)) => (Some(((job, op), ended)), b),
                Err(e) => return stream.send(Msg::Failed(e.failure())).await,
            };
        }
        stream.send(Msg::Mark(Mark::End)).await
    };
    if sent.await.is_ok() {
        stream.close().await;
    }
}

/// A node's `node` stream: `Hello` → `Welcome`, then beats.
async fn hello(s: &Arc<Shared>, node: u64, stream: Stream) {
    let stream = Arc::new(stream);
    while let Ok(Some(msg)) = stream.recv().await {
        match msg {
            Msg::Hello(h) => {
                let name = h.node.clone();
                if let Err(e) = s.catalog.put(&[crate::metrics::node_row(&h, true)]).await {
                    return stream.fail(&format!("recording node {name}: {e}")).await;
                }
                if let Some(n) = s.fleet.lock().unwrap().nodes.get_mut(&node) {
                    (n.hello, n.listed, n.control) = (Some(h), true, Some(stream.clone()));
                }
                s.hellos.notify_waiters();
                let ms = |d: std::time::Duration| d.as_millis() as u64;
                let welcome = Welcome {
                    node: name,
                    cluster_version: crate::leases::VERSION.into(),
                    commit_interval_ms: ms(s.config.commit_interval),
                    beat_ms: ms(s.config.beat),
                    lease_ttl_ms: ms(s.config.lease_ttl),
                    stores: vec![],
                };
                if stream.send(Msg::Welcome(welcome)).await.is_err() {
                    return;
                }
                s.place_waiting().await;
                s.spread(node).await;
            }
            Msg::Reply(Reply::Json(removed)) => {
                s.node_gcs.lock().unwrap().remove(&node).map(|tx| tx.send(removed));
            }
            Msg::Beat(beat) => {
                let (open, rows) = {
                    let mut f = s.fleet.lock().unwrap();
                    let defs = f.nodes.get(&node).map(|n| n.defs(&f.leases)).unwrap_or_default();
                    match f.nodes.get_mut(&node) {
                        Some(n) => {
                            (n.seen, n.load, n.silent) = (std::time::Instant::now(), beat.load, false);
                            (!n.draining, crate::metrics::worker_rows(n, &defs, &beat.workers))
                        }
                        None => (false, vec![]),
                    }
                };
                // A failed write leaves the fleet's record unchanged: the next beat writes it again.
                let _ = crate::metrics::list_nodes(s).await;
                if !rows.is_empty() && s.catalog.put(&rows).await.is_ok() {
                    let mut f = s.fleet.lock().unwrap();
                    f.nodes.get_mut(&node).into_iter().for_each(|n| n.workers = beat.workers.clone());
                }
                // A node with free worker capacity takes work from the largest lease that fits.
                if open {
                    s.spread(node).await;
                }
            }
            _ => return stream.fail("the node stream carries Hello and Beat").await,
        }
    }
}

/// One writer's publish stream: parts into the intake; committed resends and refusals answered
/// at once, other acks after their round.
async fn publish(s: &Arc<Shared>, id: (GenId, TableId), stream: Stream) {
    let stream = Arc::new(stream);
    s.fleet.lock().unwrap().publish(id, stream.clone());
    let mut ids = None;
    while let Ok(Some(msg)) = stream.recv().await {
        let part = match msg {
            Msg::Ids(i) => {
                ids = Some(i);
                continue;
            }
            Msg::Part(p) => *p,
            Msg::Landed(l) => {
                s.landed(id, &l);
                continue;
            }
            _ => {
                stream.fail("publish streams carry Ids, Part and Landed").await;
                break;
            }
        };
        let seq = part.seq;
        let named = ids.take().filter(|i: &fg_model::wire::Ids| i.seq == seq);
        let pending = match named.map(|i| (id_rows(&i), i.probed)) {
            None => Ok(Pending::from(part)),
            Some((Ok(rows), probed)) => Ok(Pending { part, ids: rows, probed }),
            Some((Err(e), _)) => Err(e.to_string()),
        };
        let answer = pending.and_then(|p| s.publish(p).map_err(|r| r.to_string()));
        let sent = match answer {
            Ok(Answer::Queued) => Ok(()),
            Ok(Answer::Committed(seq)) => stream.send(Msg::Ack { seq, ids: 0..0, blocks: 0..0 }).await,
            Err(why) => stream.send(Msg::Refused(Refused { seq, kind: ErrorKind::Invalid, why })).await,
        };
        if sent.is_err() {
            break;
        }
    }
    s.fleet.lock().unwrap().unpublish(id, &stream);
    s.writer_closed(id.0).await;
}

/// Whether a subscriber wants `n`: its tables or jobs, or everything when it named none.
pub(crate) fn wanted(sub: &Subscribe, n: &Notice) -> bool {
    let tables = sub.tables.is_empty() || n.heads.iter().any(|(t, _)| sub.tables.contains(t));
    let jobs = sub.jobs.is_empty() || n.jobs.iter().any(|(j, _)| sub.jobs.contains(j));
    n.round >= sub.from_round && ((tables && jobs) || !n.fences.is_empty())
}

async fn notices(s: &Arc<Shared>, stream: Stream) {
    let Ok(Some(Msg::Subscribe(sub))) = stream.recv().await else {
        return stream.fail("a notice stream starts with Subscribe").await;
    };
    let mut rx = s.notices.subscribe();
    loop {
        tokio::select! {
            n = rx.recv() => match n {
                Ok(n) if !wanted(&sub, &n) => {}
                Ok(n) => if stream.send(Msg::Notice(n)).await.is_err() { return },
                Err(RecvError::Lagged(_)) => return stream.fail("notices lagged; subscribe again").await,
                Err(RecvError::Closed) => return stream.close().await,
            },
            m = stream.recv() => if !matches!(m, Ok(Some(_))) { return },
        }
    }
}

impl Shared {
    /// Sends a notice to every subscriber, numbered with the latest round.
    pub(crate) fn notify(&self, mut n: Notice) {
        n.round = self.round.load(Relaxed);
        let _ = self.notices.send(n);
    }

    /// The notice of a committed round: the new heads and the committed streams, numbered with
    /// the round the commit took.
    pub(crate) async fn notify_round(&self, heads: BTreeMap<TableId, u64>, committed: Vec<Committed>) {
        let round = self.round.load(Relaxed);
        let mut lance = vec![]; // the Lance version under each head (O-D1), which followers diff
        for &t in heads.keys() {
            lance.extend(self.catalog.head_row(t).await.ok().flatten().map(|h| (t, h.lance)));
        }
        self.followed(&heads).await;
        let follows = |t: TableId| {
            let fleet = self.fleet.lock().unwrap();
            fleet.leases.values().any(|h| h.lease.options.follow && h.lease.heads.iter().any(|i| i.1 == t))
        };
        let read: Vec<_> = lance.iter().filter(|v| follows(v.0)).copied().collect();
        let manifests = fg_store::tables::manifest_files(&self.store, &read).await; // they open with no GET
        let heads = heads.into_iter().collect();
        let _ = self.notices.send(Notice { round, heads, committed, lance, manifests, ..Notice::default() });
    }

    /// Adds each new head of a table a `follow=True` job reads to the job's `fg.jobs.inputs`: the
    /// job reads every version its inputs reach.
    async fn followed(&self, heads: &BTreeMap<TableId, u64>) {
        let mut reads: BTreeMap<JobId, Vec<(String, u64)>> = BTreeMap::new();
        for held in self.fleet.lock().unwrap().leases.values().filter(|h| h.lease.options.follow) {
            let read = held.lease.heads.iter().filter_map(|(n, t, _)| Some((n.clone(), *heads.get(t)?)));
            reads.entry(held.lease.job).or_default().extend(read);
        }
        for (job, read) in reads.into_iter().filter(|r| !r.1.is_empty()) {
            let Ok(Some(mut record)) = self.catalog.job(job).await else { continue };
            let mut inputs: Vec<serde_json::Value> = serde_json::from_str(&record.inputs).unwrap_or_default();
            for (table, version) in read {
                let input = serde_json::json!({"table": table, "version": version});
                if !inputs.contains(&input) {
                    inputs.push(input);
                }
            }
            record.inputs = serde_json::Value::Array(inputs).to_string();
            let _ = crate::blocks::defer(
                self,
                vec![(fg_store::reconcile::PROJECT, fg_store::reconcile::CatalogEdit::Job(record.clone()))],
            )
            .await;
        }
    }
}
