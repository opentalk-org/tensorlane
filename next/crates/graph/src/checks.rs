//! Every refusal of a plan that needs only the graph and facts handed in (spec 4.1, 4.6):
//! each is a `PlanError` whose text names what to change. The coordinator pushes the three
//! whose facts only it has (`PolicyRejects`, `StoreUnseen`, `PackageNotLocked`) onto the same
//! list and fails `submit` with all texts joined by newlines.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::sync::Arc;

use arrow::datatypes::{DataType, Field, FieldRef, Fields, SchemaRef};
use fg_core::Key;
use fg_protocol::{ArgValue, Cost, GraphSpec, JobPlan, NodeKind, Resources, Shape, TableSource};

use crate::index::GraphIndex;
use crate::keys::{Identities, Inputs};

/// System tables a `follow=True` job reads live (spec 3.38, 4.8).
pub const APPENDED_TABLES: [&str; 3] = ["fg.calls", "fg.errors", "fg.logs"];

/// Every refusal at planning; each text names what to change (spec 4.1). Node fields hold
/// the step as an error names it (`op "f"`, `view "v"`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PlanError {
    /// Two different ops with one name (UA033).
    DuplicateOp {
        name: String,
    },
    /// Waits for complete input downstream of a followed node; `table`: the first live input
    /// outside its loop; `reason`: why it waits and why it cannot be followed (spec 4.8).
    FollowNeedsComplete {
        node: String,
        table: String,
        reason: String,
    },
    /// Inside a feedback loop and waits; `reason` from `waits` (spec 4.12).
    LoopWaits {
        node: String,
        reason: String,
    },
    /// Reads its own table live as stream `param` inside a feedback loop (spec 4.12).
    LoopOwnStream {
        node: String,
        table: String,
        param: String,
    },
    /// A listed editable table nobody of this run reads; `readers`: the graph's steps that
    /// read it (UA077, spec 4.12).
    EditableUnread {
        table: String,
        readers: Vec<String>,
    },
    /// Reads a live table directly and through the unlisted per-row step `through` (UA079).
    ReadTwice {
        node: String,
        table: String,
        through: String,
    },
    /// Listed nodes read steps as stored that are not current; `run`: what to run first; row
    /// bounds per step (spec 4.11).
    Stale {
        steps: Vec<StaleStep>,
        run: String,
    },
    /// A host policy rejects the step (UC060); pushed by the coordinator.
    PolicyRejects {
        node: String,
        host: String,
        reason: String,
    },
    /// `refresh=` names an op this job does not run (UA068).
    RefreshNotRun {
        op: String,
    },
    /// keep= refusals (UA071, US027), raised by the coordinator's `kept_keys` (spec 4.10).
    KeepAndRefresh {
        op: String,
    },
    KeepNotRun {
        op: String,
    },
    KeepNotPerRow {
        op: String,
    },
    KeepNoOtherCode {
        op: String,
    },
    KeepGroup {
        op: String,
    },
    /// `fg.Batch(cost=)` names a missing or non-numeric column of a committed table (UA019).
    CostColumn {
        op: String,
        table: String,
        column: String,
        reason: String,
    },
    /// A view names a column no input has (UA058).
    ViewColumn {
        view: String,
        column: String,
    },
    /// A view's SQL does not plan against the job's schemas (spec 4.1).
    ViewSql {
        view: String,
        reason: String,
    },
    /// Writers disagree on a column type (UA047).
    WriterTypes {
        table: String,
        column: String,
        writers: Vec<String>,
    },
    /// A store root a step's node cannot see; (node, reason); pushed by the coordinator.
    StoreUnseen {
        uri: String,
        store_id: String,
        nodes: Vec<(String, String)>,
    },
    UnknownOp {
        worker: String,
        op: String,
    },
    Diamond {
        node: String,
        through: String,
    },
    /// A Value computed in this job from the table the column is on; `what` names the
    /// argument, `value` the Value's step (spec 4.12).
    ValueOfOwnTable {
        node: String,
        what: String,
        value: String,
        table: String,
    },
    /// A worker larger than the largest node (UC060, 6.39).
    WorkerTooBig {
        worker: String,
        need: String,
    },
    /// A package an op reaches is not in its env's uv.lock (UA090); pushed by the coordinator.
    PackageNotLocked {
        op: String,
        package: String,
    },
    /// A never-ending writer ranked before a finite one under an ordered reader (US074).
    EndlessWriterFirst {
        reader: String,
        endless: String,
        finite: String,
    },
    /// A stored view reads an external table without FOR VERSION AS OF (6.38).
    ExternalUnversioned {
        table: String,
        snapshot: String,
    },
}

/// One step a listed node reads as stored that is not current.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StaleStep {
    /// `table` or `table.column`.
    pub step: String,
    /// "holds the sample of job <j> (limit=)", "has rows no job computed", or what changed.
    pub what: String,
    pub job: Option<String>,
    /// Rows to redo; None from fg-graph, the coordinator fills it (spec 4.11).
    pub rows: Option<u64>,
}

/// What the catalog says about earlier jobs, filled by the coordinator.
#[derive(Clone, Debug, Default)]
pub struct Recorded {
    /// (table, column or "" rows) → who computed it.
    pub columns: BTreeMap<(String, String), RecordedColumn>,
    /// op → op keys with committed cells (keep=, refresh=).
    pub ops_run: BTreeMap<String, BTreeSet<Key>>,
    /// Writer node ids with no end (follow sources).
    pub endless: BTreeSet<String>,
}

/// The job that computed a part last, with its code key.
#[derive(Clone, Debug)]
pub struct RecordedColumn {
    pub code_key: Key,
    pub job: String,
    pub limited: bool,
    pub complete: bool,
    /// When `!complete` and an earlier job recorded different code on the same part, that job id.
    pub mixed_with: Option<String>,
}

impl fmt::Display for PlanError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            PlanError::DuplicateOp { name } => write!(
                f,
                "two different ops are named {name:?}; give one a distinct name="
            ),
            PlanError::FollowNeedsComplete { node, reason, .. } => write!(
                f,
                "{node} waits for complete input downstream of a followed node in a continuous job: {reason}; run it in a batch run (without follow=True)"
            ),
            PlanError::LoopWaits { node, reason } => {
                write!(
                    f,
                    "{node} is inside a feedback loop and would wait forever: {reason}"
                )
            }
            PlanError::LoopOwnStream { node, table, param } => write!(
                f,
                "{node} reads its own table {table:?} live as stream {param:?} inside a feedback loop, so each cell would wait for itself; compute it on another table"
            ),
            PlanError::EditableUnread { table, readers } => {
                let readers = readers.join(", ");
                write!(
                    f,
                    "{table} is listed, but no step of this run reads it: list its readers ({readers})"
                )
            }
            PlanError::ReadTwice {
                node,
                table,
                through,
            } => write!(
                f,
                "{node} reads {table:?} both directly and through {through}, which is not listed: list it too"
            ),
            PlanError::Stale { steps, run } => {
                writeln!(
                    f,
                    "this run would read steps as stored that are not current:"
                )?;
                for s in steps {
                    write!(f, "- {}: {}", s.step, s.what)?;
                    if let Some(n) = s.rows {
                        write!(f, " (up to {n} row{})", if n == 1 { "" } else { "s" })?;
                    }
                    writeln!(f)?;
                }
                write!(
                    f,
                    "run them first with the steps between, or add them to this run: p.run({run})"
                )
            }
            PlanError::PolicyRejects { node, host, reason } => {
                write!(f, "{node}: host {host} rejects it: {reason}")
            }
            PlanError::RefreshNotRun { op } => {
                write!(f, "refresh= names op {op:?}, which this job does not run")
            }
            PlanError::KeepAndRefresh { op } => write!(f, "keep= and refresh= both name op {op:?}"),
            PlanError::KeepNotRun { op } => {
                write!(f, "keep= names op {op:?}, which this job does not run")
            }
            PlanError::KeepNotPerRow { op } => write!(
                f,
                "keep= names op {op:?}, which is not a per-row (1→1) op: only those keep their cells"
            ),
            PlanError::KeepNoOtherCode { op } => {
                write!(f, "keep= names op {op:?}, which never ran with other code")
            }
            PlanError::KeepGroup { op } => {
                write!(
                    f,
                    "keep= names op {op:?}, a DDP group op: a DDP group op cannot be kept"
                )
            }
            PlanError::CostColumn {
                op,
                table,
                column,
                reason,
            } => {
                write!(
                    f,
                    "op {op}: Batch(cost={column:?}) on table {table:?} {reason}"
                )
            }
            PlanError::ViewColumn { view, column } => {
                write!(
                    f,
                    "view {view:?} names column {column:?}, which none of its inputs has"
                )
            }
            PlanError::ViewSql { view, reason } => write!(f, "view {view:?}: {reason}"),
            PlanError::WriterTypes {
                table,
                column,
                writers,
            } => write!(
                f,
                "writers {} of table {table:?} give column {column:?} different types; make them agree",
                writers.join(", ")
            ),
            PlanError::StoreUnseen {
                uri,
                store_id,
                nodes,
            } => {
                let why: Vec<String> = nodes.iter().map(|(n, r)| format!("{n}: {r}")).collect();
                write!(
                    f,
                    "store {uri} (store_id {store_id}) is not seen by {}; place the step on a node that sees it or mount the root there",
                    why.join("; ")
                )
            }
            PlanError::UnknownOp { worker, op } => {
                write!(f, "p.worker({worker:?}) names unknown op {op:?}")
            }
            PlanError::Diamond { node, through } => {
                write!(
                    f,
                    "{node} reads {through} twice through unlisted per-row steps; list {through}"
                )
            }
            PlanError::ValueOfOwnTable {
                node,
                what,
                value,
                table,
            } => write!(
                f,
                "{node} ({what}) waits for the Value of {value}, which is computed from table {table:?} in the same job, while {table:?} waits for that column: run {value} in an earlier job, or compute the column on another table"
            ),
            PlanError::WorkerTooBig { worker, need } => {
                write!(
                    f,
                    "p.worker({worker:?}) needs {need}, more than the largest node has"
                )
            }
            PlanError::PackageNotLocked { op, package } => write!(
                f,
                "op {op:?} reaches package {package:?}, which its env's uv.lock does not hold: add it to the env"
            ),
            PlanError::EndlessWriterFirst {
                reader,
                endless,
                finite,
            } => write!(
                f,
                "{reader} reads in table order, but writer {endless:?} never ends and is ranked before writer {finite:?}, whose rows it would never reach: rank {finite:?} first"
            ),
            PlanError::ExternalUnversioned { table, snapshot } => write!(
                f,
                "{table} is read without a snapshot, which is not reproducible: add FOR VERSION AS OF {snapshot} or make the view store=False"
            ),
        }
    }
}

impl std::error::Error for PlanError {}

impl From<PlanError> for fg_core::Error {
    fn from(e: PlanError) -> fg_core::Error {
        fg_core::Error::Planning(e.to_string())
    }
}

/// Every refusal of a plan that needs only the graph and these facts, in this order:
/// definition, listing, loops and follow, keep/refresh, stale, views, writers, costs,
/// workers. Empty = plannable. `heads`: stored schema per table; `limits`: the largest node.
pub fn check(
    index: &GraphIndex,
    plan: &JobPlan,
    recorded: &Recorded,
    heads: &BTreeMap<String, SchemaRef>,
    limits: &Resources,
) -> Vec<PlanError> {
    let mut out = Vec::new();
    duplicates(index.spec, &mut out);
    listing(index, plan, &mut out);
    loop_and_follow(index, plan, &mut out);
    keep_refresh(index, plan, &mut out);
    stale(index, plan, recorded, &mut out);
    views(index, &mut out);
    writers(index, recorded, heads, &mut out);
    costs(index, heads, &mut out);
    workers(index, limits, &mut out);
    out
}

/// A step as an error names it.
fn name(index: &GraphIndex, id: &str) -> String {
    let Ok(node) = index.try_node(id) else {
        return id.to_string();
    };
    match &node.kind {
        NodeKind::Call { op, .. } => format!("op {op:?}"),
        NodeKind::View { .. } => format!("view {:?}", index.table_of(id).unwrap_or(id)),
        NodeKind::Of { type_name, .. } => format!("of({type_name})"),
        NodeKind::Graph { name, .. } => format!("graph {name:?}"),
    }
}

/// How a run names a node's output: `table.column` for a column, else its table.
fn step_name(index: &GraphIndex, id: &str) -> String {
    match (index.column_of(id), index.table_of(id)) {
        (Some((t, c)), _) => format!("{t}.{c}"),
        (None, Some(t)) => t.to_string(),
        (None, None) => id.to_string(),
    }
}

/// The loop `l` holds the node or table `name` (or one of the table's producers).
fn loop_holds(index: &GraphIndex, l: &BTreeSet<String>, name: &str) -> bool {
    l.contains(name) || index.producers(name).iter().any(|p| l.contains(p))
}

/// A table is live for its readers when its producer runs in this job, it is a live
/// editable table, or a growing system table followed; a node when it runs in this job.
fn is_live(index: &GraphIndex, plan: &JobPlan, name: &str) -> bool {
    plan.listed.contains(name)
        || plan.live_tables.contains(name)
        || (plan.follow && APPENDED_TABLES.contains(&name))
        || index
            .producers(name)
            .iter()
            .any(|p| plan.listed.contains(p))
}

/// Why a node cannot start before its inputs are complete, if it must wait.
fn waits(index: &GraphIndex, id: &str, live: &dyn Fn(&str) -> bool) -> Option<String> {
    let node = index.try_node(id).ok()?;
    match &node.kind {
        NodeKind::Call {
            shape: Shape::Reduce,
            ..
        } => Some("an N→1 op reads its whole input".into()),
        NodeKind::Call { shape, args, .. } => args
            .iter()
            .find_map(|a| match &a.value {
                ArgValue::Value { node: v } if index.try_node(v).is_ok() && live(v) => {
                    Some(format!(
                        "argument {:?} is a Value of a call that has to return first",
                        a.param
                    ))
                }
                ArgValue::Stream { table, .. }
                    if matches!(shape, Shape::RowStream | Shape::ExpandStream) && live(table) =>
                {
                    Some(format!(
                        "a per-row op reads stream {:?} in full for each row",
                        a.param
                    ))
                }
                _ => None,
            })
            .or_else(|| {
                index.op_of(id)?.init_values.iter().find_map(|v| {
                    (index.try_node(&v.node).is_ok() && live(&v.node)).then(|| {
                        format!(
                            "init {:?} is a Value of a call that has to return first",
                            v.param
                        )
                    })
                })
            }),
        NodeKind::View { inputs, .. } => {
            let reason = index.view(id).set_based.as_ref()?;
            let live: Vec<String> = inputs
                .iter()
                .filter(|t| live(t))
                .map(|t| format!("{t:?}"))
                .collect();
            let verb = if live.len() == 1 { "is" } else { "are" };
            let needs = format!("set-based SQL ({reason}) needs complete inputs");
            (!live.is_empty()).then(|| format!("{needs}, and {} {verb} live", live.join(", ")))
        }
        _ => None,
    }
}

/// A column's cells wait for its Values (arguments and `init`), and its table sends rows to
/// readers once their cells are computed: a Value computed in this job from that table
/// would wait forever.
fn own_table_values(index: &GraphIndex, plan: &JobPlan, id: &str) -> Option<PlanError> {
    let (table, _) = index.column_of(id)?;
    let node = index.try_node(id).ok()?;
    let NodeKind::Call { args, .. } = &node.kind else {
        return None;
    };
    let args = args.iter().filter_map(|a| match &a.value {
        ArgValue::Value { node } => Some((format!("argument {:?}", a.param), node.as_str())),
        _ => None,
    });
    let inits = index.op_of(id).into_iter().flat_map(|op| &op.init_values);
    let mut values = args.chain(inits.map(|v| (format!("init {:?}", v.param), v.node.as_str())));
    let (what, v) = values.find(|(_, v)| {
        let hit = !plan.follow
            && plan.limit.is_none()
            && plan
                .calls
                .get(*v)
                .is_some_and(|cp| cp.by.is_none() && cp.hits.contains(&0))
            && !index.op_of(v).is_some_and(|o| plan.refreshes(&o.name));
        plan.listed.contains(*v) && !hit && reads_live(index, plan, v).contains(table)
    })?;
    Some(PlanError::ValueOfOwnTable {
        node: name(index, id),
        what,
        value: name(index, v),
        table: table.to_string(),
    })
}

/// The tables `id` reads in this job, directly or through listed nodes.
fn reads_live(index: &GraphIndex, plan: &JobPlan, id: &str) -> BTreeSet<String> {
    let mut seen = BTreeSet::new();
    let mut tables = BTreeSet::new();
    let mut todo = vec![id.to_string()];
    while let Some(n) = todo.pop() {
        if !seen.insert(n.clone()) {
            continue;
        }
        for i in index.inputs(&n) {
            todo.extend(
                index
                    .producers(&i.table)
                    .iter()
                    .filter(|p| plan.listed.contains(*p))
                    .cloned(),
            );
            tables.insert(i.table);
        }
    }
    tables
}

/// Why a node that waits for complete input in a continuous job cannot instead run again at
/// each settled version of its live inputs, as the text that follows `waits`'s reason ("" or
/// ", and ..."); None when it can: a stored set-based view outside loops whose live inputs
/// are all editable tables read live.
fn not_followed(index: &GraphIndex, plan: &JobPlan, id: &str) -> Option<String> {
    let node = index.try_node(id).ok()?;
    let NodeKind::View { inputs, .. } = &node.kind else {
        return Some(String::new());
    };
    if index.loops().iter().any(|l| l.contains(id)) {
        return Some(String::new());
    }
    if !index.stored(id) {
        return Some(", and with store=False no version of it is kept up to date".into());
    }
    let other = inputs
        .iter()
        .filter(|t| is_live(index, plan, t) && !plan.live_tables.contains(*t));
    let other: Vec<String> = other.map(|t| format!("{t:?}")).collect();
    let kept = "a continuous job keeps a view up to date over editable tables only";
    match other.as_slice() {
        [] => None,
        [one] => Some(format!(", and {one} is not an editable table ({kept})")),
        _ => Some(format!(
            ", and {} are not editable tables ({kept})",
            other.join(", ")
        )),
    }
}

/// DuplicateOp, UnknownOp.
fn duplicates(spec: &GraphSpec, out: &mut Vec<PlanError>) {
    let mut seen: BTreeMap<&str, Key> = BTreeMap::new();
    let mut named: BTreeSet<&str> = BTreeSet::new();
    for o in &spec.ops {
        let first = *seen.entry(o.name.as_str()).or_insert(o.op_key);
        if first != o.op_key && named.insert(o.name.as_str()) {
            out.push(PlanError::DuplicateOp {
                name: o.name.clone(),
            });
        }
    }
    for w in &spec.workers {
        for op in w.ops.iter().filter(|op| !seen.contains_key(op.as_str())) {
            out.push(PlanError::UnknownOp {
                worker: w.name.clone(),
                op: op.clone(),
            });
        }
    }
}

/// LoopOwnStream, LoopWaits, ValueOfOwnTable, FollowNeedsComplete, for the feedback loops
/// holding a listed node.
fn loop_and_follow(index: &GraphIndex, plan: &JobPlan, out: &mut Vec<PlanError>) {
    let mut loops = index.loops();
    loops.retain(|l| l.iter().any(|n| plan.listed.contains(n)));
    for l in &loops {
        for id in l {
            // A per-row stream over its own table inside a loop: each cell waits for itself.
            if let NodeKind::Call {
                shape: Shape::RowStream,
                args,
                ..
            } = &index.node(id).kind
                && let Some((own, _)) = index.column_of(id)
                && let Some(a) = args
                    .iter()
                    .find(|a| matches!(&a.value, ArgValue::Stream { table, .. } if table == own))
            {
                let param = a.param.clone();
                out.push(PlanError::LoopOwnStream {
                    node: name(index, id),
                    table: own.to_string(),
                    param,
                });
                continue;
            }
            if let Some(reason) = waits(index, id, &|name| loop_holds(index, l, name))
                && !reason.starts_with("a per-row op reads stream")
            {
                out.push(PlanError::LoopWaits {
                    node: name(index, id),
                    reason,
                });
            }
        }
    }
    out.extend(
        plan.listed
            .iter()
            .filter_map(|id| own_table_values(index, plan, id)),
    );
    if !plan.follow {
        return;
    }
    for id in &plan.listed {
        let loop_of = loops.iter().find(|l| l.contains(id));
        let outside_live = |name: &str| {
            !loop_of.is_some_and(|l| loop_holds(index, l, name)) && is_live(index, plan, name)
        };
        if let Some(reason) = waits(index, id, &outside_live)
            && let Some(why) = not_followed(index, plan, id)
        {
            let table = index
                .inputs(id)
                .into_iter()
                .map(|i| i.table)
                .find(|t| outside_live(t));
            out.push(PlanError::FollowNeedsComplete {
                node: name(index, id),
                table: table.unwrap_or_default(),
                reason: format!("{reason}{why}"),
            });
        }
    }
}

/// EditableUnread, ReadTwice, Diamond.
fn listing(index: &GraphIndex, plan: &JobPlan, out: &mut Vec<PlanError>) {
    let read = index.editable_reads(&plan.listed);
    for t in &plan.live_tables {
        let editable = index
            .table(t)
            .is_ok_and(|s| matches!(s.source, TableSource::Editable));
        if !editable || read.contains(t) {
            continue;
        }
        let readers = index
            .spec
            .nodes
            .iter()
            .filter(|n| index.reads(n).iter().any(|(r, _)| r == t));
        let readers: Vec<String> = readers.map(|n| name(index, &n.id)).collect();
        if !readers.is_empty() {
            out.push(PlanError::EditableUnread {
                table: t.clone(),
                readers,
            });
        }
    }
    let produced_live = |t: &str| {
        plan.live_tables.contains(t)
            || (plan.follow && APPENDED_TABLES.contains(&t))
            || index.producers(t).iter().any(|p| plan.listed.contains(p))
    };
    for id in &plan.listed {
        let direct = index.inputs(id).into_iter().map(|i| i.table);
        let direct: BTreeSet<String> = direct.filter(|t| produced_live(t)).collect();
        // Unlisted stored per-row steps this node reads.
        let middles = index
            .deps(index.node(id))
            .into_iter()
            .filter(|d| !plan.listed.contains(*d));
        let middles: Vec<&str> = middles
            .filter(|d| index.shape(d).is_some_and(|s| s.is_per_row()) && index.stored(d))
            .collect();
        // A listed node reading a live table both directly and through an unlisted per-row
        // node would mix live rows with stale ones (design §3.4).
        let twice = middles.iter().find_map(|d| match &index.node(d).kind {
            NodeKind::Call {
                row_table: Some(t), ..
            } if direct.contains(t) => Some((t, d)),
            _ => None,
        });
        if let Some((t, d)) = twice {
            out.push(PlanError::ReadTwice {
                node: name(index, id),
                table: t.clone(),
                through: name(index, d),
            });
        }
        // One unlisted per-row step read directly and again through another one.
        let again = |a: &str| {
            middles
                .iter()
                .any(|b| *b != a && index.deps(index.node(b)).contains(&a))
        };
        if let Some(a) = middles.iter().find(|a| again(a)) {
            out.push(PlanError::Diamond {
                node: name(index, id),
                through: step_name(index, a),
            });
        }
    }
}

/// RefreshNotRun only. The Keep* refusals are raised by the coordinator's `kept_keys`
/// (spec 4.10).
fn keep_refresh(index: &GraphIndex, plan: &JobPlan, out: &mut Vec<PlanError>) {
    let runs = |op: &str| {
        plan.listed.iter().any(|id| {
            matches!(index.try_node(id).map(|n| &n.kind), Ok(NodeKind::Call { op: o, .. }) if o == op)
        })
    };
    let named: BTreeSet<&String> = plan.refresh.iter().chain(plan.slices.keys()).collect();
    out.extend(
        named
            .into_iter()
            .filter(|op| !runs(op))
            .map(|op| PlanError::RefreshNotRun { op: op.clone() }),
    );
}

/// Stale: listed nodes read the steps they do not list as stored, so planning fails when
/// such a step, upstream through any chain, holds rows its definition here no longer
/// computes, or a sample of a run with `limit=` (unless this run has a limit too). Exempt:
/// steps reading no table (sources), feedback loops and actors.
fn stale(index: &GraphIndex, plan: &JobPlan, recorded: &Recorded, out: &mut Vec<PlanError>) {
    let in_loops: BTreeSet<String> = index.loops().into_iter().flatten().collect();
    let no_inputs = Inputs::default();
    let ids = Identities::new(index, &no_inputs);
    let mut steps = Vec::new();
    let mut seen = BTreeSet::new();
    let mut visited: BTreeSet<String> = plan.listed.iter().cloned().collect();
    let mut todo: Vec<String> = plan.listed.iter().cloned().collect();
    while let Some(id) = todo.pop() {
        for (table, columns) in index.reads(index.node(&id)) {
            if table.starts_with("fg.") || plan.live_tables.contains(table) {
                continue;
            }
            // (part, the node computing it here)
            let mut parts: Vec<(String, Option<String>)> = Vec::new();
            let writers = matches!(
                index.table(table).map(|s| &s.source),
                Ok(TableSource::Writers { .. })
            );
            if !writers {
                parts.push((String::new(), index.producers(table).first().cloned()));
            } else if !index
                .producers(table)
                .iter()
                .any(|p| plan.listed.contains(p))
            {
                parts.push((String::new(), None));
            }
            for p in index.producers(table).iter().filter(|_| writers) {
                if !plan.listed.contains(p) && index.stored(p) && visited.insert(p.clone()) {
                    todo.push(p.clone());
                }
            }
            if let Ok(spec) = index.table(table) {
                let read = |c: &str| {
                    !c.starts_with('~') && columns.as_ref().is_none_or(|cs| cs.contains(&c))
                };
                let read = spec.columns.iter().filter(|c| read(&c.name));
                parts.extend(read.map(|c| (c.name.clone(), Some(c.node.clone()))));
            }
            for (part, n) in parts {
                if let Some(n) = &n {
                    if plan.listed.contains(n) || !index.stored(n) {
                        continue;
                    }
                    if visited.insert(n.clone()) {
                        todo.push(n.clone());
                    }
                }
                let step = if part.is_empty() {
                    table.to_string()
                } else {
                    format!("{table}.{part}")
                };
                if !seen.insert(step.clone()) {
                    continue;
                }
                let writers_rows = part.is_empty() && writers;
                let stale = |what: String, job: Option<&String>| StaleStep {
                    step,
                    what,
                    job: job.cloned(),
                    rows: None,
                };
                let Some(rc) = recorded.columns.get(&(table.to_string(), part.clone())) else {
                    // A named table's rows no writer computed are empty: its producer has to
                    // run first.
                    let named = index.table(table).is_ok_and(|s| s.named);
                    if part.is_empty()
                        && named
                        && n.as_ref().is_some_and(|n| !in_loops.contains(n))
                        && !writers_rows
                    {
                        steps.push(stale("has rows no job computed".into(), None));
                    }
                    continue;
                };
                if rc.limited && plan.limit.is_none() {
                    steps.push(stale(
                        format!("holds the sample of job {} (limit=)", rc.job),
                        Some(&rc.job),
                    ));
                    continue;
                }
                let Some(n) = n else { continue };
                let source =
                    index.reads(index.node(&n)).is_empty() && index.deps(index.node(&n)).is_empty();
                let exempt = writers_rows
                    || in_loops.contains(&n)
                    || source
                    || index.shape(&n) == Some(Shape::Actor);
                if exempt {
                    continue;
                }
                if let Some(older) = &rc.mixed_with {
                    steps.push(stale(
                        format!(
                            "job {}, which did not complete, computed part of it with other code than job {older}",
                            rc.job
                        ),
                        Some(&rc.job),
                    ));
                    continue;
                }
                if rc.code_key == ids.code_key(&n) {
                    continue;
                }
                let what = match rc.complete {
                    true => format!(
                        "{} changed since job {} computed it",
                        name(index, &n),
                        rc.job
                    ),
                    false => format!(
                        "job {}, which did not complete, computed part of it with other code",
                        rc.job
                    ),
                };
                steps.push(stale(what, Some(&rc.job)));
            }
        }
    }
    if steps.is_empty() {
        return;
    }
    let mut run: Vec<String> = steps.iter().map(|s| s.step.clone()).collect();
    for s in plan.listed.iter().map(|id| step_name(index, id)) {
        if !run.contains(&s) {
            run.push(s);
        }
    }
    out.push(PlanError::Stale {
        steps,
        run: run.join(", "),
    });
}

/// ViewColumn, ViewSql, ExternalUnversioned, from the view facts.
fn views(index: &GraphIndex, out: &mut Vec<PlanError>) {
    for n in &index.spec.nodes {
        let NodeKind::View { store, .. } = &n.kind else {
            continue;
        };
        let facts = index.view(&n.id);
        let view = index.table_of(&n.id).unwrap_or(&n.id).to_string();
        if let Some(reason) = &facts.sql_error {
            // DataFusion's text for a column no input has.
            out.push(match reason.split_once("No field named ") {
                Some((_, rest)) => {
                    let column = rest
                        .split_whitespace()
                        .next()
                        .unwrap_or(rest)
                        .trim_end_matches(['.', ',']);
                    PlanError::ViewColumn {
                        view,
                        column: column.to_string(),
                    }
                }
                None => PlanError::ViewSql {
                    view,
                    reason: reason.clone(),
                },
            });
        }
        let unpinned = facts
            .external
            .iter()
            .filter(|(_, pinned, _)| *store && pinned.is_none());
        out.extend(
            unpinned.map(|(table, _, current)| PlanError::ExternalUnversioned {
                table: table.clone(),
                snapshot: current.clone().unwrap_or_else(|| "<snapshot>".into()),
            }),
        );
    }
}

/// Compatible Arrow types unify as in `fg_store::tables::schema::unify` (spec 5.12).
fn unify_types(a: &DataType, b: &DataType) -> Option<DataType> {
    use DataType::*;
    if a == b {
        return Some(a.clone());
    }
    let num = |t: &DataType| t.is_integer() || t.is_floating();
    let elem = |x: &FieldRef, y: &FieldRef| {
        unify_types(x.data_type(), y.data_type()).map(|t| Arc::new(Field::new(x.name(), t, true)))
    };
    Some(match (a, b) {
        (Null, t) | (t, Null) => t.clone(),
        (x, y) if x.is_integer() && y.is_integer() => Int64,
        (x, y) if num(x) && num(y) => Float64,
        (Utf8 | LargeUtf8 | Utf8View, Utf8 | LargeUtf8 | Utf8View) => Utf8,
        (Binary | LargeBinary | BinaryView, Binary | LargeBinary | BinaryView) => Binary,
        (Struct(fa), Struct(fb)) => {
            let mut fields = fa
                .iter()
                .map(|f| {
                    let t = fb
                        .find(f.name())
                        .map_or(Some(f.data_type().clone()), |(_, g)| {
                            unify_types(f.data_type(), g.data_type())
                        })?;
                    Some(Field::new(f.name(), t, true))
                })
                .collect::<Option<Vec<_>>>()?;
            fields.extend(
                fb.iter()
                    .filter(|g| fa.find(g.name()).is_none())
                    .map(|g| g.as_ref().clone().with_nullable(true)),
            );
            Struct(Fields::from(fields))
        }
        (List(x), List(y)) | (List(x), LargeList(y)) | (LargeList(x), List(y)) => List(elem(x, y)?),
        (LargeList(x), LargeList(y)) => LargeList(elem(x, y)?),
        _ => return None,
    })
}

/// WriterTypes (copying writers whose source tables give a column incompatible stored types),
/// EndlessWriterFirst.
fn writers(
    index: &GraphIndex,
    recorded: &Recorded,
    heads: &BTreeMap<String, SchemaRef>,
    out: &mut Vec<PlanError>,
) {
    for t in &index.spec.tables {
        let TableSource::Writers { writers } = &t.source else {
            continue;
        };
        // column → (unified type so far, conflict, writer names)
        let mut types: BTreeMap<String, (DataType, bool, Vec<String>)> = BTreeMap::new();
        for p in index.producers(&t.name) {
            let NodeKind::View { sources, .. } = &index.node(p).kind else {
                continue;
            };
            for arm in sources {
                let Some(schema) = heads.get(&arm.table) else {
                    continue;
                };
                let fields = schema
                    .fields()
                    .iter()
                    .filter(|f| !f.name().starts_with('_'));
                for f in fields.filter(|f| arm.column.as_ref().is_none_or(|c| c == f.name())) {
                    types
                        .entry(f.name().clone())
                        .and_modify(|(unified, conflict, writers)| {
                            writers.push(arm.name.clone());
                            if !*conflict {
                                match unify_types(unified, f.data_type()) {
                                    Some(u) => *unified = u,
                                    None => *conflict = true,
                                }
                            }
                        })
                        .or_insert_with(|| (f.data_type().clone(), false, vec![arm.name.clone()]));
                }
            }
        }
        for (column, (_, conflict, writers)) in types {
            if conflict {
                out.push(PlanError::WriterTypes {
                    table: t.name.clone(),
                    column,
                    writers,
                });
            }
        }
        // Writers in rank order, under a reader that reads the table in order.
        let reader = index.spec.nodes.iter().find(|n| match &n.kind {
            NodeKind::Call { args, .. } => args
                .iter()
                .any(|a| matches!(&a.value, ArgValue::Stream { table, .. } if *table == t.name)),
            _ => false,
        });
        let Some(reader) = reader else { continue };
        let mut ranked: Vec<(u64, &str, &str)> = writers
            .iter()
            .filter_map(|w| match &w.rows {
                fg_protocol::WriterRows::Node { node } => {
                    Some((w.rank.unwrap_or(0), w.name.as_str(), node.as_str()))
                }
                _ => None,
            })
            .collect();
        ranked.sort();
        let endless = ranked
            .iter()
            .find(|(_, _, n)| recorded.endless.contains(*n));
        if let Some((rank, endless_name, _)) = endless
            && let Some((_, finite, _)) = ranked
                .iter()
                .find(|(r, _, n)| r > rank && !recorded.endless.contains(*n))
        {
            out.push(PlanError::EndlessWriterFirst {
                reader: name(index, &reader.id),
                endless: endless_name.to_string(),
                finite: finite.to_string(),
            });
        }
    }
}

/// CostColumn: `fg.Batch(cost="column")` over a committed table (in `heads`, produced by no
/// step here). A table live or written in the job fails at its first batch instead.
fn costs(index: &GraphIndex, heads: &BTreeMap<String, SchemaRef>, out: &mut Vec<PlanError>) {
    for n in &index.spec.nodes {
        let NodeKind::Call {
            op,
            row_table: Some(table),
            ..
        } = &n.kind
        else {
            continue;
        };
        let cost = index
            .op(op)
            .ok()
            .and_then(|o| o.options.batch.as_ref()?.cost.as_ref());
        let (Some(Cost::Column(column)), Some(schema)) = (cost, heads.get(table)) else {
            continue;
        };
        let reason = match schema.field_with_name(column) {
            _ if index.produced(table) => continue,
            Err(_) => "names no column of it".to_string(),
            Ok(f) if !(f.data_type().is_numeric() || f.data_type() == &DataType::Null) => {
                format!("names a column of type {}, not a number", f.data_type())
            }
            Ok(_) => continue,
        };
        out.push(PlanError::CostColumn {
            op: op.clone(),
            table: table.clone(),
            column: column.clone(),
            reason,
        });
    }
}

/// WorkerTooBig: one process of a worker needs more than the largest node has. No check
/// when no node is known (all limits 0).
fn workers(index: &GraphIndex, limits: &Resources, out: &mut Vec<PlanError>) {
    if limits.cpu == 0.0 && limits.gpu == 0.0 && limits.memory_bytes == 0 {
        return;
    }
    for w in &index.spec.workers {
        let memory = fg_core::parse_memory(&w.memory).unwrap_or(0);
        let mut need = Vec::new();
        if w.cpu > limits.cpu {
            need.push(format!("cpu={} (largest node {})", w.cpu, limits.cpu));
        }
        if w.gpu > limits.gpu {
            need.push(format!("gpu={} (largest node {})", w.gpu, limits.gpu));
        }
        if memory > limits.memory_bytes {
            need.push(format!(
                "memory={} (largest node {} bytes)",
                w.memory, limits.memory_bytes
            ));
        }
        if !need.is_empty() {
            out.push(PlanError::WorkerTooBig {
                worker: w.name.clone(),
                need: need.join(", "),
            });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn op(name: &str, key: &str) -> serde_json::Value {
        serde_json::json!({"name": name, "op_key": key.repeat(64), "code_hash": "", "packages": {}, "reaches": [], "init": "", "doc": null,
            "is_class": false, "is_async": false, "is_generator": false, "params": [{"name": "x", "stream": false}],
            "options": {"batch": null, "by": null, "key": "id", "store": true, "concurrency": 1, "retries": 3, "timeout": null, "resume": null}})
    }

    fn plan(listed: &[&str]) -> JobPlan {
        serde_json::from_value(serde_json::json!({
            "job_id": "job-1", "listed": listed, "live_tables": [], "fixed": {}, "recipes": {},
            "refresh": [], "limit": null, "follow": false, "bundle": "0".repeat(64)
        }))
        .unwrap()
    }

    #[test]
    fn two_ops_with_one_name_and_an_unknown_worker_op_are_refused() {
        let spec: GraphSpec = serde_json::from_value(serde_json::json!({
            "ops": [op("same", "1"), op("same", "2")],
            "nodes": [], "tables": [],
            "workers": [{"name": "w", "ops": ["nope"], "env": null, "cpu": 1.0, "gpu": 0.0, "memory": "1GB", "count": 1, "hosts": []}]
        }))
        .unwrap();
        let index = GraphIndex::new(&spec).unwrap();
        let errors = check(
            &index,
            &plan(&[]),
            &Recorded::default(),
            &BTreeMap::new(),
            &Resources::default(),
        );
        assert_eq!(
            errors,
            vec![
                PlanError::DuplicateOp {
                    name: "same".into()
                },
                PlanError::UnknownOp {
                    worker: "w".into(),
                    op: "nope".into()
                }
            ]
        );
        assert_eq!(
            errors[1].to_string(),
            "p.worker(\"w\") names unknown op \"nope\""
        );
    }

    #[test]
    fn a_step_computed_by_other_code_is_stale() {
        let spec: GraphSpec = serde_json::from_value(serde_json::json!({
            "ops": [op("f", "1"), op("g", "2")],
            "nodes": [
                {"id": "f", "kind": "call", "op": "f", "shape": "row", "key_base": "1".repeat(64), "row_table": "t",
                 "args": [{"param": "x", "arg": "column", "table": "t", "column": "x", "fields": []}]},
                {"id": "g", "kind": "call", "op": "g", "shape": "row", "key_base": "2".repeat(64), "row_table": "t",
                 "args": [{"param": "x", "arg": "column", "table": "t", "column": "a", "fields": []}]}
            ],
            "tables": [{"name": "t", "source": "editable", "named": true, "columns": [
                {"name": "a", "node": "f", "stored": true}, {"name": "b", "node": "g", "stored": true}]}]
        }))
        .unwrap();
        let index = GraphIndex::new(&spec).unwrap();
        let mut recorded = Recorded::default();
        recorded.columns.insert(
            ("t".into(), "a".into()),
            RecordedColumn {
                code_key: Key::of(b"old"),
                job: "job-0".into(),
                limited: false,
                complete: true,
                mixed_with: None,
            },
        );
        let errors = check(
            &index,
            &plan(&["g"]),
            &recorded,
            &BTreeMap::new(),
            &Resources::default(),
        );
        let [PlanError::Stale { steps, run, .. }] = errors.as_slice() else {
            panic!("{errors:?}")
        };
        assert_eq!(steps[0].step, "t.a");
        assert_eq!(run, "t.a, t.b");
        let current = Identities::new(&index, &Inputs::default()).code_key("f");
        recorded
            .columns
            .get_mut(&("t".into(), "a".into()))
            .unwrap()
            .code_key = current;
        assert!(
            check(
                &index,
                &plan(&["g"]),
                &recorded,
                &BTreeMap::new(),
                &Resources::default()
            )
            .is_empty()
        );
    }

    #[test]
    fn init_values_wait_in_loops_and_under_follow() {
        let spec: GraphSpec = serde_json::from_value(serde_json::json!({
            "ops": [
                {"name": "train", "op_key": "1".repeat(64), "code_hash": "", "packages": {}, "reaches": [], "init": "", "doc": null,
                 "is_class": false, "is_async": false, "is_generator": false, "params": [{"name": "xs", "stream": true}],
                 "options": {"batch": null, "by": null, "key": "id", "store": true, "concurrency": 1, "retries": 3, "timeout": null, "resume": null}},
                {"name": "play", "op_key": "2".repeat(64), "code_hash": "", "packages": {}, "reaches": [], "init": "", "doc": null,
                 "is_class": true, "is_async": false, "is_generator": true, "params": [],
                 "init_values": [{"param": "model", "node": "t"}],
                 "options": {"batch": null, "by": null, "key": "id", "store": true, "concurrency": 1, "retries": 3, "timeout": null, "resume": null}}
            ],
            "nodes": [
                {"id": "p", "kind": "call", "op": "play", "shape": "source", "key_base": "1".repeat(64), "row_table": null, "args": []},
                {"id": "t", "kind": "call", "op": "train", "shape": "reduce", "key_base": "2".repeat(64), "row_table": null,
                 "args": [{"param": "xs", "arg": "stream", "table": "episodes"}]}
            ],
            "tables": [
                {"name": "episodes", "source": "node", "node": "p", "named": true, "columns": []}
            ]
        }))
        .unwrap();
        let index = GraphIndex::new(&spec).unwrap();
        let errors = check(
            &index,
            &plan(&["p", "t"]),
            &Recorded::default(),
            &BTreeMap::new(),
            &Resources::default(),
        );
        assert!(
            errors
                .iter()
                .any(|e| matches!(e, PlanError::LoopWaits { node, reason }
                if node == "op \"play\"" && reason.contains("init \"model\""))),
            "expected LoopWaits for play's init Value, got {errors:?}"
        );

        // Outside a loop under follow=True, init_values pointing to a live Value call triggers FollowNeedsComplete.
        let follow_spec: GraphSpec = serde_json::from_value(serde_json::json!({
            "ops": [
                {"name": "make_val", "op_key": "1".repeat(64), "code_hash": "", "packages": {}, "reaches": [], "init": "", "doc": null,
                 "is_class": false, "is_async": false, "is_generator": false, "params": [],
                 "options": {"batch": null, "by": null, "key": "id", "store": true, "concurrency": 1, "retries": 3, "timeout": null, "resume": null}},
                {"name": "use_val", "op_key": "2".repeat(64), "code_hash": "", "packages": {}, "reaches": [], "init": "", "doc": null,
                 "is_class": true, "is_async": false, "is_generator": false, "params": [{"name": "x", "stream": false}],
                 "init_values": [{"param": "model", "node": "v"}],
                 "options": {"batch": null, "by": null, "key": "id", "store": true, "concurrency": 1, "retries": 3, "timeout": null, "resume": null}}
            ],
            "nodes": [
                {"id": "v", "kind": "call", "op": "make_val", "shape": "value", "key_base": "1".repeat(64), "row_table": null, "args": []},
                {"id": "u", "kind": "call", "op": "use_val", "shape": "row", "key_base": "2".repeat(64), "row_table": "docs",
                 "args": [{"param": "x", "arg": "column", "table": "docs", "column": "text", "fields": []}]}
            ],
            "tables": [
                {"name": "docs", "source": "editable", "named": true, "columns": [{"name": "out", "node": "u", "stored": true}]}
            ]
        }))
        .unwrap();
        let mut p = plan(&["v", "u"]);
        p.follow = true;
        let index = GraphIndex::new(&follow_spec).unwrap();
        let errors = check(
            &index,
            &p,
            &Recorded::default(),
            &BTreeMap::new(),
            &Resources::default(),
        );
        assert!(
            errors.iter().any(
                |e| matches!(e, PlanError::FollowNeedsComplete { node, reason, .. }
                if node == "op \"use_val\"" && reason.contains("init \"model\""))
            ),
            "expected FollowNeedsComplete for use_val's init Value, got {errors:?}"
        );
    }

    #[test]
    fn writer_types_unify_compatible_arrow_types() {
        use arrow::datatypes::Schema;
        let spec: GraphSpec = serde_json::from_value(serde_json::json!({
            "ops": [],
            "nodes": [
                {"id": "u", "kind": "view", "sql": "", "params": {}, "store": true, "inputs": ["s1", "s2"],
                 "sources": [
                     {"name": "w1", "table": "s1", "rank": 0},
                     {"name": "w2", "table": "s2", "rank": 1}
                 ]}
            ],
            "tables": [
                {"name": "s1", "source": "editable", "named": true, "columns": []},
                {"name": "s2", "source": "editable", "named": true, "columns": []},
                {"name": "merged", "source": "writers", "named": true, "columns": [],
                 "writers": [
                     {"name": "w1", "rows": "node", "node": "u", "rank": 0},
                     {"name": "w2", "rows": "node", "node": "u", "rank": 1}
                 ]}
            ]
        }))
        .unwrap();
        let index = GraphIndex::new(&spec).unwrap();
        let check_schemas = |a: Schema, b: Schema| {
            let mut heads = BTreeMap::new();
            heads.insert("s1".into(), Arc::new(a));
            heads.insert("s2".into(), Arc::new(b));
            check(
                &index,
                &plan(&[]),
                &Recorded::default(),
                &heads,
                &Resources::default(),
            )
        };
        let compatible = check_schemas(
            Schema::new(vec![
                Field::new("n", DataType::Null, true),
                Field::new("i", DataType::Int32, true),
                Field::new("f", DataType::Int64, true),
                Field::new("s", DataType::Utf8, true),
                Field::new("b", DataType::Binary, true),
            ]),
            Schema::new(vec![
                Field::new("n", DataType::Utf8, true),
                Field::new("i", DataType::Int64, true),
                Field::new("f", DataType::Float32, true),
                Field::new("s", DataType::LargeUtf8, true),
                Field::new("b", DataType::LargeBinary, true),
            ]),
        );
        assert!(
            compatible.is_empty(),
            "expected compatible types to unify, got {compatible:?}"
        );

        let incompatible = check_schemas(
            Schema::new(vec![Field::new("x", DataType::Int64, true)]),
            Schema::new(vec![Field::new("x", DataType::Utf8, true)]),
        );
        assert_eq!(
            incompatible,
            vec![PlanError::WriterTypes {
                table: "merged".into(),
                column: "x".into(),
                writers: vec!["w1".into(), "w2".into()],
            }]
        );
    }
}
