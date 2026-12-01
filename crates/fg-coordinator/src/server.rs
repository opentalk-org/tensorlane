//! The coordinator server: client and node links, the publish intake and notices.
//!
//! - `rpc/<n>` (client): `Rpc`, then its rows as `Batch`* up to `Mark::End` (or the client's
//!   close); the answer is `Reply`, `Batch`*, `Mark::End`, or one `Failed`.
//! - `node` (node): `Hello` is answered by `Welcome`; `Beat`s keep the node alive (K7).
//! - `publish/<gen>/<table>` (node or writing client): `Ids` then `Part` for each seq, and
//!   `Landed`; `Ack`s and `Refused` go back on the same stream.
//! - `notice` (anyone): `Subscribe`, then a `Notice` per committed round, job end or fence. A
//!   subscriber more than `NOTICES` behind has its stream failed and subscribes again.

use crate::intake::{Answer, Pending, Refusal, StreamId, part_bytes};
use crate::{Shared, control::Query, literal::REQUEST_BYTES, validate::id_rows};
use fg_link::{Listener, Stream};
use fg_model::ids::{GenId, JobId, TableId};
use fg_model::lease::Base64;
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

/// `fg server`: serves client and node links, one task per link, until a listener fails.
pub async fn serve(c: crate::Coordinator, clients: Listener, nodes: Listener) -> Result<()> {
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
pub(crate) async fn route(s: &Arc<Shared>, stream: Stream, grant: &Grant) {
    let name = stream.name().to_owned();
    match name.split('/').collect::<Vec<_>>()[..] {
        ["rpc", _] => rpc(s, stream, grant).await,
        ["notice"] => notices(s, stream, None).await,
        ["blob", _] => crate::chains::serve_blobs(s, &stream).await,
        ["publish", g, t] => match (g.parse(), t.parse()) {
            (Ok(g), Ok(t)) => publish(s, (GenId(g), TableId(t)), stream).await,
            _ => stream.fail(&format!("bad stream name {name}")).await,
        },
        _ => stream.fail(&format!("the coordinator serves no stream {name}")).await,
    }
}

async fn rpc(s: &Arc<Shared>, stream: Stream, grant: &Grant) {
    let Ok(Some(Msg::Rpc(rpc))) = stream.recv().await else {
        return stream.fail("an rpc stream starts with Rpc").await;
    };
    let mut frames = crate::literal::frames(&stream);
    if let fg_model::rpc::Rpc::Define { table, options } = &rpc {
        let defined = crate::literal::define(s, table, options, frames).await;
        let answer = defined.map(|()| crate::ControlAnswer { reply: Reply::Done, rows: vec![] });
        return answered(&stream, answer.map_err(Into::into)).await;
    }
    let (mut rows, mut total) = (vec![], 0);
    while let Some(b) = futures::StreamExt::next(&mut frames).await {
        let b = match b {
            Ok(b) => b,
            Err(e) => return stream.fail(&e.to_string()).await,
        };
        total += crate::literal::bytes(&b);
        if total > REQUEST_BYTES {
            return stream
                .fail(&format!("rows over {} MiB: append them with a write grant", REQUEST_BYTES >> 20))
                .await;
        }
        rows.push(b);
    }
    drop(frames);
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
                let plan = matches!(e, crate::ControlError::Plan(_));
                let kind = if plan { ErrorKind::Plan } else { ErrorKind::Conflict };
                stream.send(Msg::Failed(Failure { kind, message: e.to_string() })).await
            }
        }
    };
    if sent.await.is_ok() {
        stream.close().await;
    }
}

/// A query: `Reply::Done`, each batch, the end; or one `Failed`. `follow` tails a job's lines to its end.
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
            let logs = crate::control::logs_query(job, op, after);
            let next = async { Ok::<_, Error>((ended?, s.serve_query(&logs, grant).await?)) };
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
pub(crate) async fn hello(s: &Arc<Shared>, node: u64, stream: Stream) {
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
                s.spread(node);
            }
            Msg::Reply(Reply::Json(removed)) => {
                s.node_gcs.lock().unwrap().remove(&node).map(|tx| tx.send(removed));
            }
            Msg::Beat(mut beat) => {
                for w in &mut beat.workers {
                    w.status = crate::metrics::shown_status(&w.status).into(); // a flip is no change
                }
                let (open, back) = {
                    let mut f = s.fleet.lock().unwrap();
                    let Some(n) = f.nodes.get_mut(&node) else { continue };
                    let back = std::mem::replace(&mut n.silent, false);
                    (n.seen, n.load, n.beat.0) = (std::time::Instant::now(), beat.load, beat.workers);
                    (!n.draining, back)
                };
                // A failed write leaves the fleet's record unchanged: the next beat writes it again.
                let _ = crate::metrics::list_nodes(s).await;
                if back {
                    s.place_waiting().await; // the relets made while it was silent found no node
                }
                // A node with free workers takes work from the largest lease.
                if open {
                    s.spread(node);
                }
            }
            _ => return stream.fail("the node stream carries Hello and Beat").await,
        }
    }
}

/// A publish stream: parts into the intake; resends and refusals answered at once, acks after a round.
async fn publish(s: &Arc<Shared>, id: (GenId, TableId), stream: Stream) {
    let stream = Arc::new(stream);
    s.fleet.lock().unwrap().publish.insert(id, stream.clone());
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
        if s.intake.lock().unwrap().reads_abandoned(&part) {
            s.fence(id.0, crate::fence::Why::Lost).await; // read a failed append early: relet
            continue;
        }
        let named = ids.take().filter(|i: &fg_model::wire::Ids| i.seq == seq);
        let pending = match named.map(|i| (id_rows(&i), i.probed)) {
            None => Ok(Pending::from(part)),
            Some((Ok(rows), probed)) => Ok(Pending { part, ids: rows, probed }),
            Some((Err(e), _)) => Err(e.to_string()),
        };
        let answer = pending.and_then(|p| s.publish(p).map_err(|r| r.to_string()));
        let sent = match answer {
            Ok(Answer::Queued) => Ok(()),
            Ok(Answer::Committed(seq)) => {
                stream.send(Msg::Ack { seq, ids: 0..0, blocks: 0..0, siblings: vec![] }).await
            }
            Err(why) => {
                stream.send(Msg::Refused(Refused { seq, kind: ErrorKind::Invalid, why, cast: vec![] })).await
            }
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

/// Manifest files held for the notices in flight (`Shared::manifests`); a subscriber further behind
/// gets none, and its node reads the manifest itself.
const MANIFESTS: usize = 8;

/// A node's `notice` stream (`node`): only what a follow lease it runs reads; it uses no other.
pub(crate) async fn notices(s: &Arc<Shared>, stream: Stream, node: Option<u64>) {
    let Ok(Some(Msg::Subscribe(sub))) = stream.recv().await else {
        return stream.fail("a notice stream starts with Subscribe").await;
    };
    let mut rx = s.notices.subscribe();
    loop {
        tokio::select! {
            n = rx.recv() => match n {
                Ok(n) if !wanted(&sub, &n) || !followed(s, node, &n) => {}
                Ok(mut n) => {
                    n.manifests = s.manifests_of(&n.lance);
                    if stream.send(Msg::Notice(n)).await.is_err() { return }
                }
                Err(RecvError::Lagged(_)) => return stream.fail("notices lagged; subscribe again").await,
                Err(RecvError::Closed) => return stream.close().await,
            },
            m = stream.recv() => if !matches!(m, Ok(Some(_))) { return },
        }
    }
}

/// Whether node `node` (none: a client, served what it subscribed to) follows a table `n` moves
/// that its leases did not see move (`follows`).
fn followed(s: &Shared, node: Option<u64>, n: &Notice) -> bool {
    let by = |t: TableId| -> Vec<GenId> {
        n.committed.iter().filter(|c| c.table == t).map(|c| c.generation).collect()
    };
    let heads = n.heads.iter().map(|h| (h.0, by(h.0)));
    let mut tables = heads.chain(n.accepted.iter().map(|a| (a.0, vec![])));
    node.is_none_or(|on| tables.any(|(t, by)| s.follows(t, Some(on), &by)))
}

impl Shared {
    /// Sends a notice to every subscriber, numbered with the latest round.
    pub(crate) fn notify(&self, mut n: Notice) {
        n.round = self.round.load(Relaxed);
        let _ = self.notices.send(n);
    }

    /// The notice of a committed round: new heads and committed streams, numbered with its round.
    pub(crate) async fn notify_round(&self, heads: BTreeMap<TableId, u64>, committed: Vec<Committed>) {
        let round = self.round.load(Relaxed);
        let mut lance = vec![]; // the Lance version under each head (O-D1), which followers diff
        for &t in heads.keys() {
            lance.extend(self.catalog.head_row(t).await.ok().flatten().map(|h| (t, h.lance)));
        }
        self.followed(&heads);
        let read: Vec<_> = lance.iter().filter(|v| self.follows(v.0, None, &[])).copied().collect();
        let files = fg_store::tables::manifest_files(&self.store, &read).await; // they open with no GET
        let mut held = self.manifests.lock().unwrap();
        held.extend(files);
        let gone = held.len().saturating_sub(MANIFESTS);
        held.drain(..gone);
        let heads = heads.into_iter().collect();
        let _ = self.notices.send(Notice { round, heads, committed, lance, ..Notice::default() });
    }

    /// The held manifest files of the Lance versions `lance` (`notify_round`).
    pub(crate) fn manifests_of(&self, lance: &[(TableId, u64)]) -> Vec<(TableId, u64, Base64)> {
        let held = self.manifests.lock().unwrap();
        held.iter().filter(|m| lance.contains(&(m.0, m.1))).cloned().collect()
    }

    /// Adds each new head of a table a `follow=True` job reads to its `fg.jobs.inputs` (`round_edits`).
    pub(crate) fn followed(&self, heads: &BTreeMap<TableId, u64>) {
        let mut reads: BTreeMap<JobId, Vec<(String, u64)>> = BTreeMap::new();
        for held in self.fleet.lock().unwrap().leases.values().filter(|h| h.lease.options.follow) {
            let read = held.lease.heads.iter().filter_map(|(n, t, _)| Some((n.clone(), *heads.get(t)?)));
            reads.entry(held.lease.job).or_default().extend(read);
        }
        let mut runs = self.runs.lock().unwrap();
        for (job, read) in reads.into_iter().filter(|r| !r.1.is_empty()) {
            let Some(run) = runs.get_mut(&job) else { continue };
            let old = serde_json::from_str(&run.record.inputs);
            let mut inputs: Vec<serde_json::Value> = old.unwrap_or_default();
            for (table, version) in read {
                let input = serde_json::json!({"table": table, "version": version});
                if !inputs.contains(&input) {
                    inputs.push(input);
                    run.stale = true;
                }
            }
            run.record.inputs = serde_json::Value::Array(inputs).to_string();
        }
    }
}

impl crate::Shared {
    /// Takes a part from a writer; the ack follows the round that commits it.
    pub(crate) fn publish(&self, part: Pending) -> Result<Answer, Refusal> {
        let mut intake = self.intake.lock().unwrap();
        let pending = intake.pending_bytes(part.part.generation) + part_bytes(&part.part); // the gen's uncommitted bytes
        let ask = crate::round::trigger(&part.part, pending, self.config.window);
        let answer = intake.accept(part)?;
        drop(intake);
        if let (Answer::Queued, Some(why)) = (answer, ask) {
            self.kick(why);
        }
        Ok(answer)
    }

    /// Parts waiting on these PUTs may commit now (O-R9).
    pub(crate) fn landed(&self, stream: StreamId, l: &fg_model::wire::Landed) {
        self.intake.lock().unwrap().landed(stream, l);
        self.kick(crate::round::Trigger::Now);
    }
}
