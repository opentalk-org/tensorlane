//! Feedback loops (design §3.10): which calls return, when the never-returning calls stop,
//! the loop's live inputs and its one call record. The loop-key hit is the coordinator's
//! (planning); the node gets only loops that run.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use fg_core::{Error, Result};
use fg_graph::GraphIndex;
use fg_graph::streaming::LiveLog;
use fg_protocol::{CallRecord, CallStatus, EdgeId, JobPlan, LoopPlan, NodeKind, Shape};
use fg_store::system::CallEvent;
use tokio::sync::watch;

use crate::execution::edge::EdgeKind;
use crate::execution::runtime::Ctx;
use crate::execution::stage::{now_us, report_call};
use crate::execution::stream::{Param, Source, StreamArg};

/// The state of one running loop on this node.
pub struct LoopState {
    pub plan: LoopPlan,
    /// Member calls that return, with the returning members that feed them.
    returning: Vec<(String, Vec<String>)>,
    /// Members that run as `StreamOp` and report completion via `finished()`.
    stream_members: BTreeSet<String>,
    /// Members whose calls have ended (succeeded or failed).
    finished: watch::Sender<BTreeSet<String>>,
    /// Set once the returning calls have returned: endless calls stop.
    done: watch::Sender<bool>,
    /// Rows the loop's members produced.
    rows_out: AtomicU64,
    /// A `follow=True` job's loops never set `done` (kept, `E/runtime.rs:812`).
    follow: bool,
    emits_record: bool,
    started: i64,
}

impl LoopState {
    /// State for `plan` with its returning members from the graph.
    pub fn new(plan: LoopPlan, index: &GraphIndex<'_>) -> Arc<Self> {
        Self::build(plan, index, false, None)
    }

    fn build(
        plan: LoopPlan,
        index: &GraphIndex<'_>,
        follow: bool,
        local: Option<&[String]>,
    ) -> Arc<Self> {
        let returning = returning_calls(index, &plan.nodes);
        let all_stream: Vec<String> = plan
            .nodes
            .iter()
            .filter(|id| {
                matches!(
                    index.try_node(id).map(|n| &n.kind),
                    Ok(NodeKind::Call { shape, .. })
                        if !matches!(shape, Shape::Row | Shape::Expand | Shape::Actor)
                )
            })
            .cloned()
            .collect();
        let owner = all_stream.iter().min().cloned();
        let emits_record = match (local, owner) {
            (Some(stages), Some(o)) => stages.iter().any(|s| s == &o),
            (Some(_), None) => false,
            (None, _) => true,
        };
        let stream_members = match local {
            Some(stages) => all_stream
                .into_iter()
                .filter(|id| stages.iter().any(|s| s == id))
                .collect(),
            None => all_stream.into_iter().collect(),
        };
        Arc::new(LoopState {
            plan,
            returning,
            stream_members,
            finished: watch::channel(BTreeSet::new()).0,
            done: watch::channel(false).0,
            rows_out: AtomicU64::new(0),
            follow,
            emits_record,
            started: now_us(),
        })
    }

    /// Marks member `node`'s call ended and re-evaluates `done`.
    pub fn finished(&self, node: &str, rows_out: u64) {
        let mut added = false;
        self.finished.send_modify(|f| {
            added = f.insert(node.to_string());
        });
        if added {
            self.rows_out.fetch_add(rows_out, Ordering::Relaxed);
        }
        let now = self.finished.borrow().clone();
        if !self.follow && self.evaluate(&now) {
            self.done.send_replace(true);
        }
    }

    /// kept: E/runtime.rs:394-401 `loop_done`: resolves once the never-returning calls should
    /// stop (never for a `follow=True` job).
    pub async fn done(&self) {
        let mut rx = self.done.subscribe();
        if rx.wait_for(|d| *d).await.is_err() {
            std::future::pending::<()>().await;
        }
    }

    /// Whether `node` is a member.
    pub fn contains(&self, node: &str) -> bool {
        self.plan.nodes.contains(node)
    }

    /// kept: E/runtime.rs:1180-1205 `watch_loop`: done when some returning call finished and
    /// every running one is fed only by finished calls or itself, or when none is running.
    fn evaluate(&self, finished: &BTreeSet<String>) -> bool {
        let done: Vec<&String> = self
            .returning
            .iter()
            .map(|(n, _)| n)
            .filter(|n| finished.contains(*n))
            .collect();
        let running: Vec<&(String, Vec<String>)> = self
            .returning
            .iter()
            .filter(|(n, _)| !finished.contains(n))
            .collect();
        let fed_only_by_rows = running
            .iter()
            .all(|(n, up)| up.iter().all(|u| u == n || finished.contains(u)));
        (!done.is_empty() && fed_only_by_rows) || running.is_empty()
    }
}

/// kept: E/runtime.rs `returning_calls`: the members whose calls return (N→M, N→1), each with
/// the other such members upstream of it inside the loop.
pub fn returning_calls(
    index: &GraphIndex<'_>,
    members: &BTreeSet<String>,
) -> Vec<(String, Vec<String>)> {
    let single = |id: &str| matches!(index.try_node(id).map(|n| &n.kind), Ok(NodeKind::Call { shape, .. }) if shape.is_single_call());
    members
        .iter()
        .filter(|n| single(n))
        .map(|n| {
            let mut seen = BTreeSet::new();
            let mut stack = vec![n.clone()];
            let mut upstream = Vec::new();
            while let Some(x) = stack.pop() {
                let Ok(node) = index.try_node(&x) else {
                    continue;
                };
                for d in index.deps(node) {
                    if !members.contains(d) || !seen.insert(d.to_string()) {
                        continue;
                    }
                    if single(d) {
                        upstream.push(d.to_string());
                    } else {
                        stack.push(d.to_string());
                    }
                }
            }
            (n.clone(), upstream)
        })
        .collect()
}

/// The loops of one lease, by member node.
pub struct Loops {
    by_node: BTreeMap<String, Arc<LoopState>>,
}

impl Loops {
    /// One `LoopState` per `JobPlan.loops` entry with a member among this lease's stages.
    pub fn new(plan: &JobPlan, index: &GraphIndex<'_>, stages: &[String]) -> Self {
        let mut by_node = BTreeMap::new();
        for l in &plan.loops {
            if !stages.iter().any(|s| l.nodes.contains(s)) {
                continue;
            }
            let state = LoopState::build(l.clone(), index, plan.follow, Some(stages));
            for n in &l.nodes {
                by_node.insert(n.clone(), state.clone());
            }
        }
        Loops { by_node }
    }

    /// The loop holding `node`.
    pub fn of(&self, node: &str) -> Option<Arc<LoopState>> {
        self.by_node.get(node).cloned()
    }

    /// Every loop, once each.
    pub fn all(&self) -> impl Iterator<Item = &Arc<LoopState>> {
        let mut seen = BTreeSet::new();
        self.by_node
            .values()
            .filter(move |s| seen.insert(Arc::as_ptr(s)))
    }
}

/// The edges inside a loop whose kind changes: a back edge (from a member to an earlier member
/// in graph order) is `Stored`, so a cycle cannot deadlock on full `Bounded` edges. Edges not
/// listed keep their kind.
pub fn loop_edge_kinds(index: &GraphIndex<'_>, state: &LoopState) -> Vec<(EdgeId, EdgeKind)> {
    let order: BTreeMap<&str, usize> = index
        .spec
        .nodes
        .iter()
        .enumerate()
        .map(|(i, n)| (n.id.as_str(), i))
        .collect();
    let mut out = Vec::new();
    for m in &state.plan.nodes {
        let Ok(node) = index.try_node(m) else {
            continue;
        };
        for (table, columns) in index.reads(node) {
            let Ok(spec) = index.table(table) else {
                continue;
            };
            let mut from: BTreeSet<&str> = spec.source.nodes().into_iter().collect();
            for c in &spec.columns {
                if columns
                    .as_ref()
                    .is_none_or(|cs| cs.contains(&c.name.as_str()))
                {
                    from.insert(c.node.as_str());
                }
            }
            for p in from {
                if p == m || !state.plan.nodes.contains(p) {
                    continue;
                }
                if order.get(p) > order.get(m.as_str()) {
                    out.push((
                        EdgeId {
                            from: p.to_string(),
                            to: m.clone(),
                            table: table.to_string(),
                        },
                        EdgeKind::Stored,
                    ));
                }
            }
        }
    }
    out
}

/// The stream parameters of a member: inputs produced inside the loop are read live, every
/// other one at its leased version (kept rule, `E/stages/loop_rows.rs:44-68`).
pub fn live_params(
    ctx: &Ctx,
    streams: &[StreamArg],
    logs: &BTreeMap<String, Arc<LiveLog>>,
) -> Vec<Param> {
    streams
        .iter()
        .map(|s| Param {
            name: s.param.clone(),
            source: match logs.get(&s.table) {
                Some(log) => Source::Live {
                    table: s.table.clone(),
                    log: log.clone(),
                },
                None => {
                    let leased = || ctx.lease.inputs.get(&s.table).map(|h| h.version);
                    Source::Fixed {
                        table: s.table.clone(),
                        version: ctx
                            .plan
                            .fixed
                            .get(&s.table)
                            .copied()
                            .or_else(leased)
                            .unwrap_or(0),
                    }
                }
            },
            column: s.column.clone(),
        })
        .collect()
}

/// The loop's one `CallRecord` (key `LoopPlan.key`, op "loop" as today `E/runtime.rs:587`).
pub fn loop_record(ctx: &Ctx, state: &LoopState, status: CallStatus) -> CallRecord {
    CallRecord {
        id: fg_core::new_call_id(),
        job_id: ctx.job.clone(),
        op: "loop".into(),
        call_key: state.plan.key,
        table: None,
        status,
        rows_out: state.rows_out.load(Ordering::Relaxed),
        result_blob: None,
        cursor: None,
        base: None,
        rows_cached: 0,
        gpu_seconds: 0.0,
    }
}

/// Waits for every stream member of `state` to end, then sends `loop_record` (none for a
/// `follow=True` job, whose loop never ends, as today).
pub async fn finish_loop(ctx: Arc<Ctx>, state: Arc<LoopState>) -> Result<()> {
    let mut rx = state.finished.subscribe();
    let members = state.stream_members.clone();
    // Watch remote returning loop members (running on other machines) via coordinator catalog
    // so never-returning local generators (e.g. RL players) stop when remote trainers return.
    let remote_returning: Vec<(String, String)> = state
        .returning
        .iter()
        .filter(|(id, _)| !members.contains(id))
        .filter_map(|(id, _)| {
            let op = match ctx.graph.node(id).map(|n| &n.kind) {
                Some(NodeKind::Call { op, .. }) => op.clone(),
                _ => return None,
            };
            Some((id.clone(), op))
        })
        .collect();
    let watcher = if !remote_returning.is_empty() && !state.follow {
        let (c, s) = (ctx.clone(), state.clone());
        Some(tokio::spawn(async move {
            let mut notices = c.control.committed();
            let mut pending = remote_returning;
            while !pending.is_empty() && !*s.done.borrow() {
                let mut still = Vec::new();
                for (id, op) in pending {
                    match c.control.job_call_done(&c.job, &op).await {
                        Ok(true) => s.finished(&id, 0),
                        _ => still.push((id, op)),
                    }
                }
                pending = still;
                if pending.is_empty() || *s.done.borrow() {
                    break;
                }
                tokio::select! {
                    _ = c.cancelled() => break,
                    _ = notices.recv() => {}
                    _ = tokio::time::sleep(std::time::Duration::from_millis(200)) => {}
                }
            }
        }))
    } else {
        None
    };
    let wait_res = tokio::select! {
        r = rx.wait_for(|f| members.iter().all(|m| f.contains(m))) => r.map_err(|_| Error::Cancelled).map(drop),
        _ = ctx.cancelled() => Err(Error::Cancelled),
    };
    if let Some(h) = watcher {
        h.abort();
    }
    wait_res?;
    if !state.follow && state.emits_record {
        let rec = loop_record(&ctx, &state, CallStatus::Succeeded);
        report_call(
            &ctx,
            CallEvent {
                id: rec.id.clone(),
                job: ctx.job.clone(),
                op: "loop".into(),
                op_key: String::new(),
                call_key: Some(state.plan.key.to_hex()),
                partition: 0,
                worker: "default".into(),
                attempt: 1,
                started: state.started,
                finished: Some(now_us()),
                status: "succeeded".into(),
                rows_in: 0,
                rows_out: rec.rows_out,
                rows_cached: 0,
                cursor: None,
                gpu_seconds: 0.0,
                times: None,
                args: None,
            },
        );
        ctx.publisher.call_end(rec);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn state(returning: Vec<(&str, Vec<&str>)>) -> LoopState {
        LoopState {
            plan: LoopPlan {
                key: fg_core::Key([0; 32]),
                nodes: BTreeSet::new(),
            },
            returning: returning
                .into_iter()
                .map(|(n, u)| (n.to_string(), u.into_iter().map(String::from).collect()))
                .collect(),
            stream_members: BTreeSet::new(),
            finished: watch::channel(BTreeSet::new()).0,
            done: watch::channel(false).0,
            rows_out: AtomicU64::new(0),
            follow: false,
            started: 0,
            emits_record: false,
        }
    }

    fn set(xs: &[&str]) -> BTreeSet<String> {
        xs.iter().map(|x| x.to_string()).collect()
    }

    #[test]
    fn a_loop_is_done_once_its_returning_calls_returned() {
        // The trainer returns; the batcher reads only the trainer's rows: done.
        let s = state(vec![("trainer", vec![]), ("batcher", vec!["trainer"])]);
        assert!(!s.evaluate(&set(&[])));
        assert!(s.evaluate(&set(&["trainer"])));
        // b is fed only by a, which finished: done.
        let s = state(vec![("a", vec!["b"]), ("b", vec!["a"])]);
        assert!(s.evaluate(&set(&["a"])));
        // b is fed by c, still running: not done.
        let s = state(vec![("a", vec![]), ("b", vec!["c"]), ("c", vec![])]);
        assert!(!s.evaluate(&set(&["a"])));
        assert!(s.evaluate(&set(&["a", "b", "c"])));
    }
}
