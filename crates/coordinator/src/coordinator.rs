use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use arrow_array::cast::AsArray;
use fg_core::{Error, Hasher, Key, Result, new_job_id};
use fg_graph::GraphIndex;
use fg_protocol::{
    CallRecord, CallStatus, CommitRecord, ControlPlane, GraphSpec, JobPlan, NodeKind, NodeSpec,
    Progress, RunRequest, Shape, TableSource, Target,
};
use fg_store::catalog::{
    CallRow, Catalog, Identity, JobRow, OpRow, ViewRow, WriterCode, now_micros,
};
use fg_store::tables::Tables;
use futures::TryStreamExt;
use futures::future::{BoxFuture, try_join_all};

/// How a job ended.
#[derive(Clone, Debug)]
pub enum JobOutcome {
    Succeeded,
    /// Ended with some rows failed (in `fg.errors`), every op with a row that did not; the
    /// first failure.
    Partial(String),
    Failed(String),
    Cancelled,
}

/// Whether a running job's counters hold every row it ran.
enum Counters {
    /// Counted by this process since the job was planned.
    Whole,
    /// Taken back after a restart (`adopt`): rows that failed while no coordinator counted
    /// them are in `fg.errors` only.
    SinceAdopted,
}

/// Bytes of files a job's plan carries to its nodes at most (`JobPlan::files`): within a
/// connection's first send window, so the lease costs no extra round trip.
const PLAN_FILES: usize = 12 << 10;

struct Running {
    cancelled: AtomicBool,
    progress: Mutex<BTreeMap<String, Progress>>,
    counters: Counters,
    /// `table.column` → recipe version, pinned at submit.
    recipes: BTreeMap<String, String>,
    outputs: Mutex<BTreeSet<String>>,
    /// The counters last written to the catalog; None once `record_outputs` wrote the final
    /// ones, so no later save replaces them.
    saved: tokio::sync::Mutex<Option<BTreeMap<String, Progress>>>,
    /// The tags of the versions the job reads, written while it runs (`plan`).
    tagging: Mutex<Option<tokio::task::JoinHandle<Result<()>>>>,
    /// Tables the job may write, with the version planning read: tagged once at its end,
    /// at their final version if it wrote them, else at this one.
    deferred_tags: Mutex<Vec<(String, u64)>>,
    /// The job's plan fingerprint when nodes could leave every cell a hit (`noop_key`):
    /// the coverage consumers its nodes send are kept under it.
    fingerprint: Mutex<Option<Key>>,
    /// Every listed cell is a hit at the planned heads: the `fg.calls` rows to write (a hit
    /// template and the rows of its table), and no node runs the job (`end_noop`).
    noop: Mutex<Option<Vec<(serde_json::Value, u64)>>>,
    /// Per table the job committed: the version its job tag is being written at, started
    /// when the commit was recorded (`committed`), so the job's end rarely waits for one.
    early_tags: Mutex<HashMap<String, (u64, Tagging)>>,
    /// Per table the job committed: the version of its last commit, which its tag names.
    last_commits: Mutex<HashMap<String, u64>>,
    /// The op caches the job appended to: their key indexes are folded after its end.
    caches: Mutex<BTreeSet<String>>,
}

/// A job tag being written.
type Tagging = tokio::task::JoinHandle<Result<()>>;

/// The coordinator of one project: plans jobs and keeps their records. It holds no row
/// data and no per-row state.
pub struct Coordinator {
    catalog: Catalog,
    tables: Arc<Tables>,
    /// The project's SQL, which reaches the other projects of its organization.
    sql: Arc<fg_store::sql::SqlEngine>,
    running: Mutex<HashMap<String, Arc<Running>>>,
    /// Per (table, plan fingerprint): the coverage consumers and hit rows the table's
    /// stage sent when a job of that plan recorded coverage (`cover`, `noop_key`).
    memo: Mutex<HashMap<(String, Key), Memo>>,
}

/// What a node's table stage builds from a plan, as it sent it: its coverage consumers
/// (`fg_store::coverage::Consumer`s) and one `fg.calls` hit template per column.
#[derive(Clone)]
struct Memo {
    consumers: serde_json::Value,
    hits: Vec<serde_json::Value>,
}

/// External tables a view's SQL reads, with the snapshot it names (if any).
fn external_reads(sql: &str) -> Result<Vec<(String, Option<u64>)>> {
    let (rewritten, versioned) = fg_store::sql::rewrite_versions(sql)?;
    let mut out: Vec<(String, Option<u64>)> = versioned
        .into_iter()
        .filter(|(t, _)| fg_store::sql::parse_external(t).is_some())
        .map(|(t, v)| match v {
            fg_store::sql::VersionRef::Snapshot(n) => (t, Some(n)),
            fg_store::sql::VersionRef::Id(_) => (t, None),
        })
        .collect();
    let mut toks = rewritten.split('"');
    toks.next();
    for (i, quoted) in toks.enumerate() {
        if i % 2 == 0 && !quoted.contains("@@") && fg_store::sql::parse_external(quoted).is_some() {
            out.push((quoted.to_string(), None));
        }
    }
    Ok(out)
}

fn target_name(t: &Target) -> String {
    match t {
        Target::Table { table } => table.clone(),
        Target::Column { table, column } => format!("{table}.{column}"),
        Target::Node { node } => node.clone(),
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

/// What a step is, in an error.
fn kind_of(node: &NodeSpec) -> String {
    match &node.kind {
        NodeKind::Call { op, .. } => format!("op '{op}'"),
        NodeKind::View { .. } => "view".into(),
        NodeKind::Of { type_name, .. } => format!("of({type_name})"),
        NodeKind::Graph { name, .. } => format!("graph '{name}'"),
    }
}

/// A listed editable table that steps of this script read, none of them listed: listing it
/// runs nothing, so the run would leave those steps behind (design §3.4). Alone it records a
/// version of the table under the job (`FOR VERSION AS OF '<job>'`).
fn check_editable_targets(
    index: &GraphIndex,
    targets: &[Target],
    listed: &BTreeSet<String>,
) -> Result<()> {
    let read = index.editable_reads(listed);
    for t in targets {
        let Target::Table { table } = t else { continue };
        if !matches!(index.table(table)?.source, TableSource::Editable) || read.contains(table) {
            continue;
        }
        let readers: BTreeSet<String> = index
            .spec
            .nodes
            .iter()
            .filter(|n| index.reads(n).iter().any(|(r, _)| r == table))
            .map(|n| step_name(index, &n.id))
            .collect();
        if !readers.is_empty() {
            let readers: Vec<String> = readers.into_iter().collect();
            return Err(Error::Planning(format!(
                "{table} is listed, but no step of this run reads it: list its readers ({})",
                readers.join(", ")
            )));
        }
    }
    Ok(())
}

/// Recipes of every named column a graph defines: `table.column` → recipe key.
fn defined_recipes(
    index: &GraphIndex,
    graph: &fg_protocol::GraphSpec,
) -> Result<BTreeMap<String, String>> {
    let mut recipes = BTreeMap::new();
    for t in &graph.tables {
        for c in t.columns.iter().filter(|c| c.stored) {
            if let NodeKind::Call { key_base, .. } = &index.node(&c.node)?.kind {
                recipes.insert(format!("{}.{}", t.name, c.name), key_base.to_hex());
            }
        }
    }
    Ok(recipes)
}

/// The code a part's stored cells were computed with.
enum Stored {
    /// One code key since the last job that completed it, the newest job's.
    Current(String, String),
    /// The newest job, which did not complete, computed some rows with other code than an
    /// older job left in the others.
    Mixed { newest: String, older: String },
    /// A job wrote it that recorded no code (a catalog rebuilt from commit logs without it).
    Unknown(String),
    /// Computed by a step exempt from the code check (a source, a loop, an actor), or by
    /// no job.
    Exempt,
}

/// The name a client gives the unnamed output table of a call (`anonymous_name`,
/// python/fieldgraph/graph/spec.py).
fn anonymous_name(op: &str, base: &str) -> String {
    format!("_t_{op}_{}", &base[..12])
        .replace('.', "_")
        .replace(['<', '>'], "")
}

/// A progress row at zero for every listed op and view.
fn counted(index: &GraphIndex, listed: &BTreeSet<String>) -> BTreeMap<String, Progress> {
    listed
        .iter()
        .filter_map(|id| match &index.node(id).ok()?.kind {
            NodeKind::Call { op, .. } => Some(op.clone()),
            NodeKind::View { .. } => index.table_of(id).map(str::to_string),
            _ => None,
        })
        .map(|name| (name, Progress::default()))
        .collect()
}

/// Whether a job over `listed` runs op `op`. `listed` holds the unstored nodes the listed
/// ones read (`GraphIndex::listed`).
fn runs_op(index: &GraphIndex, listed: &BTreeSet<String>, op: &str) -> bool {
    listed.iter().any(
        |id| matches!(index.node(id).map(|n| &n.kind), Ok(NodeKind::Call { op: o, .. }) if o == op),
    )
}

/// The op key of a column's recipe, as `fg.ops` records it.
fn recipe_op_key(
    index: &GraphIndex,
    graph: &fg_protocol::GraphSpec,
    table: &str,
    column: &str,
) -> Result<String> {
    let node = index
        .column_node(table, column)
        .ok_or_else(|| Error::Planning(format!("{table}.{column} is not a computed column")))?;
    let NodeKind::Call { op, .. } = &node.kind else {
        return Err(Error::Planning(format!(
            "{table}.{column} is not an op call"
        )));
    };
    let spec = graph
        .ops
        .iter()
        .find(|o| &o.name == op)
        .ok_or_else(|| Error::Planning(format!("unknown op {op:?}")))?;
    Ok(crate::streaming::recorded_op_key(index, op, spec.op_key).to_hex())
}

impl Coordinator {
    /// Fragments the latest versions of `tables` hold together (0 for a table not written
    /// yet): a split job leases fragments, so fewer than two per node leave nodes idle.
    pub async fn fragments(&self, tables: &[String]) -> Result<usize> {
        let mut n = 0;
        for t in tables {
            if let Some(ds) = self.tables.latest(t).await? {
                n += ds.manifest().fragments.len();
            }
        }
        Ok(n)
    }

    /// Take back a job an earlier coordinator process planned and that still runs (a
    /// restart): its recipes count for conflicts again, and its outputs get tagged when it
    /// ends.
    pub async fn adopt(&self, plan: &JobPlan) -> Result<()> {
        if self.running.lock().unwrap().contains_key(&plan.job_id) {
            return Ok(());
        }
        let index = GraphIndex::new(&plan.graph)?;
        let recipes = defined_recipes(&index, &plan.graph)?;
        let outputs = self.catalog.tables_committed_by(&plan.job_id).await?;
        // A job leased again after a restart goes on from the counters its last commit saved.
        let mut progress = counted(&index, &plan.listed);
        progress.extend(self.saved_progress(&plan.job_id).await?);
        self.running.lock().unwrap().insert(
            plan.job_id.clone(),
            Arc::new(Running {
                cancelled: AtomicBool::new(false),
                progress: Mutex::new(progress.clone()),
                counters: Counters::SinceAdopted,
                recipes,
                outputs: Mutex::new(outputs.into_iter().collect()),
                saved: tokio::sync::Mutex::new(Some(progress)),
                tagging: Mutex::new(None),
                deferred_tags: Mutex::default(),
                early_tags: Mutex::default(),
                last_commits: Mutex::default(),
                fingerprint: Mutex::default(),
                noop: Mutex::default(),
                caches: Mutex::default(),
            }),
        );
        Ok(())
    }

    pub fn new(
        catalog: Catalog,
        tables: Arc<Tables>,
        sql: Arc<fg_store::sql::SqlEngine>,
    ) -> Coordinator {
        Coordinator {
            catalog,
            tables,
            sql,
            running: Mutex::default(),
            memo: Mutex::default(),
        }
    }

    pub fn catalog(&self) -> &Catalog {
        &self.catalog
    }

    /// Give each op whose code keeps the cells of earlier code (`keep=`, now or in an
    /// earlier run) the op key of that code, and its calls their `key_base` under it. Returns
    /// op name → the op key of the code that runs, for the ops it changed.
    async fn kept_keys(&self, req: &mut RunRequest) -> Result<BTreeMap<String, Key>> {
        let kept = self.catalog.kept().await?;
        let mut keeps: BTreeMap<&str, Key> = BTreeMap::new();
        if !req.keep.is_empty() {
            let index = GraphIndex::new(&req.graph)?;
            let (listed, _) = index.listed(&req.targets)?;
            for name in &req.keep {
                if req.refresh.contains(name) {
                    return Err(Error::Planning(format!(
                        "keep= and refresh= both name op {name:?}"
                    )));
                }
                if !runs_op(&index, &listed, name) {
                    return Err(Error::Planning(format!(
                        "keep= names op {name:?}, which this job does not run"
                    )));
                }
                let per_row = req.graph.nodes.iter().all(|n| match &n.kind {
                    NodeKind::Call { op, shape, .. } if op == name => *shape == Shape::Row,
                    _ => true,
                });
                if !per_row {
                    return Err(Error::Planning(format!(
                        "keep= names op {name:?}, which is not a per-row (1→1) op: only \
                         those keep their cells"
                    )));
                }
                match self.stored_op_key(&index, name).await? {
                    Some(k) if k != index.op(name)?.op_key => keeps.insert(name, k),
                    _ => {
                        return Err(Error::Planning(format!(
                            "keep= names op {name:?}, which never ran with other code"
                        )));
                    }
                };
            }
        }
        let mut real = BTreeMap::new();
        for op in &mut req.graph.ops {
            let to = match keeps.get(op.name.as_str()) {
                Some(k) => *k,
                None => match kept.get(&(op.name.clone(), op.op_key.to_hex())) {
                    Some(k) => Key::from_hex(k)
                        .ok_or_else(|| Error::Protocol(format!("bad kept op key {k:?}")))?,
                    None => continue,
                },
            };
            if to == op.op_key {
                continue;
            }
            real.insert(op.name.clone(), op.op_key);
            op.op_key = to;
            // The calls run under the earlier code's `key_base` too: their keys, their
            // cells' recipe and the column's stay that code's across later edits. Code keyed
            // by earlier releases' walker is named by its rest under that walker.
            let legacy = op.legacy_op_key == Some(to);
            for n in &mut req.graph.nodes {
                if let NodeKind::Call {
                    op: o,
                    key_rest,
                    key_base,
                    legacy_key_rest,
                    ..
                } = &mut n.kind
                    && *o == op.name
                {
                    let rest = match legacy_key_rest {
                        Some(rest) if legacy => Some(rest.as_str()),
                        _ => key_rest.as_deref(),
                    };
                    let rest = rest.ok_or_else(|| {
                        Error::Planning(format!(
                            "op {:?} keeps earlier cells, but this client sends no key_rest",
                            op.name
                        ))
                    })?;
                    *key_base = Key::call_base(&to, rest);
                }
            }
        }
        self.kept_calls(req, &kept, &real).await?;
        Ok(real)
    }

    /// Calls keyed by earlier releases' walker keep their data (redesign-step1.md 1.4): a
    /// call with no data under its base, whose legacy op key ran before the store's first run
    /// of this release, runs under its legacy base from now on (`kept_calls`), and its unnamed
    /// output table keeps its name. The client sends a legacy key only when the worker's env
    /// has the client's versions, so both keys name the same code and packages. `kept`:
    /// `keep=` of the legacy op keys.
    async fn kept_calls(
        &self,
        req: &mut RunRequest,
        kept: &BTreeMap<(String, String), String>,
        rewritten: &BTreeMap<String, Key>,
    ) -> Result<()> {
        let calls = self.catalog.kept_calls().await?;
        let since = match req.keys_v2 {
            true => Some(self.catalog.keys_v2_since(now_micros()).await?),
            false => None,
        };
        let legacy_ops: HashMap<String, Key> = req
            .graph
            .ops
            .iter()
            .filter_map(|o| Some((o.name.clone(), o.legacy_op_key?)))
            .collect();
        let mut renames = Vec::new();
        for n in &mut req.graph.nodes {
            let NodeKind::Call {
                op,
                key_base,
                legacy_key_base,
                legacy_key_rest,
                ..
            } = &mut n.kind
            else {
                continue;
            };
            if rewritten.contains_key(op.as_str()) {
                continue;
            }
            let new = key_base.to_hex();
            let old = match calls.get(&new) {
                Some(old) => old.clone(),
                None => {
                    let (Some(since), Some(legacy), Some(legacy_op)) =
                        (since, *legacy_key_base, legacy_ops.get(op.as_str()))
                    else {
                        continue;
                    };
                    let to = kept
                        .get(&(op.clone(), legacy_op.to_hex()))
                        .and_then(|k| Key::from_hex(k));
                    let old = match (to, legacy_key_rest.as_deref()) {
                        (Some(to), Some(rest)) => Key::call_base(&to, rest),
                        _ => legacy,
                    }
                    .to_hex();
                    if self.catalog.base_first_used(&new).await?.is_some()
                        || !matches!(self.catalog.op_defined(op, &legacy_op.to_hex()).await?, Some(t) if t < since)
                    {
                        continue;
                    }
                    self.catalog.keep_call(&new, &old).await?;
                    old
                }
            };
            *key_base = Key::from_hex(&old)
                .ok_or_else(|| Error::Protocol(format!("bad kept call base {old:?}")))?;
            renames.push((anonymous_name(op, &new), anonymous_name(op, &old)));
        }
        if renames.is_empty() {
            return Ok(());
        }
        let mut text = serde_json::to_string(&(&req.graph, &req.targets))
            .map_err(|e| Error::Protocol(e.to_string()))?;
        for (new, old) in renames {
            text = text.replace(&new, &old);
        }
        (req.graph, req.targets) =
            serde_json::from_str(&text).map_err(|e| Error::Protocol(e.to_string()))?;
        Ok(())
    }

    /// The op key of the code that computed the stored cells of the columns op `name` writes:
    /// the op's key in the graph of each job that committed them. `None` when no job did.
    async fn stored_op_key(&self, index: &GraphIndex<'_>, name: &str) -> Result<Option<Key>> {
        let mut found: Option<(Key, String)> = None;
        for t in &index.spec.tables {
            for c in &t.columns {
                if !c.stored
                    || !matches!(&index.node(&c.node)?.kind, NodeKind::Call { op, .. } if op == name)
                {
                    continue;
                }
                let writers = self.catalog.writers(&t.name, &[&c.name]).await?;
                for w in writers.values().flatten() {
                    if w.code == WriterCode::NotComputed {
                        continue;
                    }
                    let graph = self.catalog.job_graph(&w.job).await?;
                    let graph: Option<fg_protocol::GraphSpec> =
                        graph.and_then(|g| serde_json::from_str(&g).ok());
                    let Some(graph) = graph else {
                        return Err(Error::Planning(format!(
                            "keep= names op {name:?}, but job {} that computed {}.{} recorded \
                             no graph",
                            w.job, t.name, c.name
                        )));
                    };
                    let index = GraphIndex::new(&graph)?;
                    let key = match index.column_node(&t.name, &c.name).map(|n| &n.kind) {
                        Some(NodeKind::Call { op, .. }) if op == name => index.op(op)?.op_key,
                        _ => {
                            return Err(Error::Planning(format!(
                                "keep= names op {name:?}, but job {} computed {}.{} with \
                                 another op",
                                w.job, t.name, c.name
                            )));
                        }
                    };
                    let at = format!("{}.{} (job {})", t.name, c.name, w.job);
                    match &found {
                        Some((k, other)) if *k != key => {
                            return Err(Error::Planning(format!(
                                "keep= names op {name:?}, whose stored cells come from \
                                 different code: {other} and {at}"
                            )));
                        }
                        Some(_) => {}
                        None => found = Some((key, at)),
                    }
                }
            }
        }
        Ok(found.map(|(k, _)| k))
    }

    /// Plan a run (design §3.4) and record the job. Nothing has run when this returns.
    pub async fn submit(&self, mut req: RunRequest) -> Result<JobPlan> {
        // Ops whose code keeps earlier cells run under the earlier key; `fg.ops` records
        // their own.
        let real = self.kept_keys(&mut req).await?;
        let index = GraphIndex::new(&req.graph)?;
        let (listed, mut live_tables) = index.listed(&req.targets)?;
        check_editable_targets(&index, &req.targets, &listed)?;
        // Editable tables are read at their latest version: in a continuous job as they
        // change, and with `limit=` as the roots it caps (design §3.4, §3.9).
        if req.follow || req.limit.is_some() {
            live_tables.extend(index.editable_reads(&listed));
            live_tables.extend(self.reopened_editable_reads(&index, &listed).await?);
        }
        crate::streaming::check(&index, &listed, &live_tables, req.follow)?;
        self.check_upstream(&index, &req, &listed, &live_tables)
            .await?;
        for op in &req.refresh {
            if !runs_op(&index, &listed, op) {
                return Err(Error::Planning(format!(
                    "refresh= names op {op:?}, which this job does not run"
                )));
            }
        }
        for w in &req.graph.workers {
            for op in &w.ops {
                if index.op(op).is_err() {
                    return Err(Error::Planning(format!(
                        "p.worker({:?}) names unknown op {op:?}",
                        w.name
                    )));
                }
            }
        }

        // Two running jobs may not define different recipes for one column.
        let recipes = defined_recipes(&index, &req.graph)?;
        {
            let running = self.running.lock().unwrap();
            for (id, r) in running.iter() {
                for (col, v) in &recipes {
                    if let Some(other) = r.recipes.get(col)
                        && other != v
                    {
                        return Err(Error::RecipeConflict(format!(
                            "{col} has a different recipe in running job {id}"
                        )));
                    }
                }
            }
        }

        // `index=` of the tables this client defines: a bad column fails the job here, and
        // their BTREEs are built or dropped to match before it starts.
        let mut indexed = Vec::new();
        for t in &req.graph.tables {
            let mut coming: Vec<String> = t.columns.iter().map(|c| c.name.clone()).collect();
            // Whether every column the table can get is known: else a column it lacks may
            // still come with its rows.
            let known = match &t.source {
                TableSource::Existing => continue,
                TableSource::Writers { .. } => false,
                TableSource::Editable => true,
                TableSource::Node { node } => match index.node(node).map(|n| &n.kind) {
                    Ok(NodeKind::Call { op, .. }) => match &index.op(op)?.yield_schema {
                        Some(hex) => {
                            let schema = fg_store::tables::declared_schema(op, hex)?;
                            let unknown: Vec<String> = t
                                .index
                                .iter()
                                .filter(|c| !coming.contains(c))
                                .cloned()
                                .collect();
                            fg_store::tables::check_index_columns(&t.name, &schema, &unknown)?;
                            coming.extend(schema.fields().iter().map(|f| f.name().clone()));
                            true
                        }
                        None => false,
                    },
                    _ => false,
                },
            };
            indexed.push((t, known.then_some(coming)));
        }
        try_join_all(
            indexed
                .iter()
                .map(|(t, coming)| self.tables.set_index(&t.name, &t.index, coming.as_deref())),
        )
        .await?;

        let job_id = new_job_id();
        let row = JobRow {
            id: job_id.clone(),
            name: req.name.clone(),
            status: "queued".into(),
            submitted: now_micros(),
            started: None,
            finished: None,
            git_commit: req.git_commit.clone(),
            git_dirty_hash: req.git_dirty_hash.clone(),
            bundle: Some(req.bundle.clone()),
            client_host: Some(req.client_host.clone()),
            targets: serde_json::to_string(
                &req.targets.iter().map(target_name).collect::<Vec<_>>(),
            )
            .unwrap_or_default(),
            pinned: false,
            inputs: "[]".into(),
            error: None,
        };
        self.catalog.insert_job(&row).await?;
        if req.limit.is_some() {
            self.catalog.mark_limited(&job_id).await?;
        }
        self.catalog
            .set_job_graph(
                &job_id,
                &serde_json::to_string(&req.graph).unwrap_or_default(),
            )
            .await?;
        self.catalog
            .set_job_code(
                &job_id,
                &serde_json::to_string(&req.code).unwrap_or_default(),
            )
            .await?;

        let current: HashMap<String, String> = self
            .catalog
            .current_recipes()
            .await?
            .into_iter()
            .map(|r| (format!("{}.{}", r.table_name, r.column), r.version))
            .collect();
        for (col, v) in &recipes {
            if current.get(col) != Some(v) {
                let (t, c) = col.split_once('.').unwrap();
                let op_key = recipe_op_key(&index, &req.graph, t, c)?;
                self.catalog
                    .define_recipe(t, c, &op_key, v, Some(&job_id))
                    .await?;
            }
        }
        fg_store::sql::record_writers(&self.catalog, &req.graph, &job_id).await?;
        // The plan pins every current recipe, so readers can tell stale cells from current ones.
        let pinned: BTreeMap<String, String> = self
            .catalog
            .current_recipes()
            .await?
            .into_iter()
            .map(|r| (format!("{}.{}", r.table_name, r.column), r.version))
            .collect();
        for t in req
            .graph
            .tables
            .iter()
            .filter(|t| !matches!(t.source, fg_protocol::TableSource::Existing))
        {
            let kind = match (&t.source, index.producers(&t.name).first()) {
                (_, None) => "editable",
                (TableSource::Writers { .. }, Some(_)) => "op_output",
                (_, Some(n)) => match &n.kind {
                    NodeKind::View { .. } => "view",
                    NodeKind::Of { .. } => "of",
                    NodeKind::Call {
                        shape: Shape::Actor,
                        ..
                    } => "actor",
                    _ => "op_output",
                },
            };
            self.catalog.ensure_table(&t.name, kind).await?;
            if let TableSource::Node { node } = &t.source
                && let NodeKind::View {
                    sql, params, store, ..
                } = &index.node(node)?.kind
            {
                self.catalog
                    .define_view(&ViewRow {
                        name: t.name.clone(),
                        sql: sql.clone(),
                        params: serde_json::to_string(params).unwrap_or_default(),
                        stored: *store,
                    })
                    .await?;
            }
        }
        // A graph is one named node in lineage; its version is the hash of its inner keys.
        for node in &req.graph.nodes {
            let NodeKind::Graph {
                name,
                key,
                inner,
                doc,
                ..
            } = &node.kind
            else {
                continue;
            };
            if !inner.iter().any(|i| listed.contains(i)) {
                continue;
            }
            // Each inner op and view with the hash of its version, as for a Python op.
            let reaches: Vec<String> = inner
                .iter()
                .filter_map(|i| match index.node(i).map(|n| &n.kind) {
                    Ok(NodeKind::Call { op, .. }) => {
                        let key = index.op(op).ok()?.op_key.to_hex();
                        Some(format!("{op}={}", &key[..16]))
                    }
                    Ok(NodeKind::View { sql, params, .. }) => {
                        let version = format!(
                            "{}\n{}",
                            fg_store::sql::normalized_sql(sql),
                            serde_json::to_string(params).ok()?
                        );
                        let hash = fg_core::Key::of(version.as_bytes()).to_hex();
                        Some(format!("{}={}", index.table_of(i)?, &hash[..16]))
                    }
                    _ => None,
                })
                .collect();
            self.catalog
                .record_op(&OpRow {
                    name: name.clone(),
                    op_key: key.to_hex(),
                    code_hash: key.to_hex(),
                    packages: "{}".into(),
                    reaches: serde_json::to_string(&reaches).unwrap_or_default(),
                    init: String::new(),
                    args: "[]".into(),
                    defined_in_job: Some(job_id.clone()),
                    doc: doc.clone(),
                    keeps: None,
                })
                .await?;
        }
        // A view is a node like an op: its leading SQL comments are its description.
        for node in req.graph.nodes.iter().filter(|n| listed.contains(&n.id)) {
            let NodeKind::View {
                sql,
                params,
                inputs,
                ..
            } = &node.kind
            else {
                continue;
            };
            let Some(name) = index.table_of(&node.id) else {
                continue;
            };
            let bound = if params.is_empty() {
                sql.clone()
            } else {
                fg_store::sql::bind(
                    sql,
                    &fg_store::sql::Params::Named(params.clone().into_iter().collect()),
                )?
            };
            let mut key = Hasher::new("fg-view-def");
            key.field(fg_store::sql::normalized_sql(&bound).as_bytes());
            let key = key.finish().to_hex();
            let args: Vec<String> = params.iter().map(|(k, v)| format!("{k}={v}")).collect();
            let doc: Vec<&str> = sql
                .lines()
                .map(str::trim)
                .take_while(|l| l.starts_with("--"))
                .map(|l| l.trim_start_matches('-').trim())
                .collect();
            self.catalog
                .record_op(&OpRow {
                    name: name.to_string(),
                    op_key: key.clone(),
                    code_hash: key,
                    packages: "{}".into(),
                    reaches: serde_json::to_string(inputs).unwrap_or_default(),
                    init: String::new(),
                    args: serde_json::to_string(&args).unwrap_or_default(),
                    defined_in_job: Some(job_id.clone()),
                    doc: (!doc.is_empty()).then(|| doc.join("\n")),
                    keeps: None,
                })
                .await?;
        }
        for op in &req.graph.ops {
            let calls: Vec<_> = req
                .graph
                .nodes
                .iter()
                .filter_map(|n| match &n.kind {
                    NodeKind::Call { op: o, args, .. }
                        if o == &op.name && listed.contains(&n.id) =>
                    {
                        Some(args)
                    }
                    _ => None,
                })
                .collect();
            let code = real.get(&op.name).copied().unwrap_or(op.op_key);
            if req.keep.contains(&op.name) && code != op.op_key {
                self.catalog
                    .keep_cells(&op.name, &code.to_hex(), &op.op_key.to_hex())
                    .await?;
            }
            let op_key = crate::streaming::recorded_op_key(&index, &op.name, code).to_hex();
            let args: Vec<String> = calls
                .iter()
                .flat_map(|args| {
                    args.iter().filter_map(|a| match &a.value {
                        fg_protocol::ArgValue::Const { text, .. } => {
                            Some(format!("{}={text}", a.param))
                        }
                        fg_protocol::ArgValue::Secret { name } => {
                            Some(format!("{}=secret('{name}')", a.param))
                        }
                        fg_protocol::ArgValue::Value { node } => {
                            Some(format!("{}=Value({node})", a.param))
                        }
                        _ => None,
                    })
                })
                .collect();
            let args = serde_json::to_string(&args).unwrap_or_default();
            self.catalog
                .record_op(&OpRow {
                    name: op.name.clone(),
                    op_key: op_key.clone(),
                    code_hash: op.code_hash.clone(),
                    packages: serde_json::to_string(&op.packages).unwrap_or_default(),
                    reaches: serde_json::to_string(&op.reaches).unwrap_or_default(),
                    init: op.init.clone(),
                    args: args.clone(),
                    defined_in_job: Some(job_id.clone()),
                    doc: op.doc.clone(),
                    keeps: None,
                })
                .await?;
            if !calls.is_empty() {
                self.catalog.set_op_args(&op.name, &op_key, &args).await?;
            }
        }

        // Unlisted inputs are read at the version committed now (rule 4).
        let mut fixed = BTreeMap::new();
        let mut inputs = Vec::new();
        let mut unread = Vec::new();
        for id in &listed {
            let node = index.node(id)?;
            if let NodeKind::View { sql, store, .. } = &node.kind {
                let (_, versioned) = fg_store::sql::rewrite_versions(sql)?;
                for (table, version) in versioned {
                    let fg_store::sql::VersionRef::Id(id) = version else {
                        continue;
                    };
                    let job = match id.strip_prefix("call-") {
                        Some(_) => self.catalog.call(&id).await?.map(|c| c.job),
                        None => Some(id.clone()),
                    };
                    if let Some(job) = job
                        && self.catalog.is_collected(&job).await?
                    {
                        return Err(Error::VersionGone(format!(
                            "{table} FOR VERSION AS OF '{id}': garbage collection removed the versions of job {job}"
                        )));
                    }
                }
                for (table, snapshot) in external_reads(sql)? {
                    match snapshot {
                        Some(v) => inputs
                            .push(serde_json::json!({"node": id, "table": table, "version": v})),
                        None if *store => {
                            // The coordinator may not reach the external store.
                            let pin = match fg_store::sql::current_snapshot(&table).await {
                                Ok(s) => format!(
                                    "its current snapshot is {s}; add FOR VERSION AS OF {s}"
                                ),
                                Err(_) => "add FOR VERSION AS OF <snapshot>".into(),
                            };
                            return Err(Error::Planning(format!(
                                "view {}: {table} is read without a snapshot, which is not \
                                 reproducible: {pin} or make the view store=False",
                                index.table_of(id).unwrap_or(id)
                            )));
                        }
                        None => {}
                    }
                }
            }
            for input in index.inputs(node) {
                let producer_listed = index
                    .producers(&input.table)
                    .iter()
                    .any(|p| listed.contains(&p.id));
                if producer_listed
                    || live_tables.contains(&input.table)
                    || fixed.contains_key(&input.table)
                {
                    continue;
                }
                fixed.insert(input.table.clone(), 0);
                unread.push((inputs.len(), input.table.clone()));
                inputs.push(serde_json::json!({"node": id, "table": input.table}));
            }
        }
        // Their versions and tags, the live tables' and the op caches' snapshots, all
        // tables at once: each is a few round trips to the store.
        let snapshots = req.graph.ops.iter();
        let snapshots = snapshots.map(|op| fg_store::cache::snapshot(&self.tables, &op.name));
        let (read, live, caches) = futures::try_join!(
            try_join_all(unread.iter().map(|(_, t)| self.read_version(t))),
            try_join_all(live_tables.iter().map(|t| self.read_version(t))),
            try_join_all(snapshots),
        )?;
        // The tags name what the job read (`FOR VERSION AS OF '<job>'`) and keep it from GC;
        // nothing in the job needs them, so they are written beside it and awaited at its end.
        let tags: Vec<(String, u64)> = unread
            .iter()
            .map(|(_, t)| t)
            .zip(&read)
            .chain(live_tables.iter().zip(&live))
            .filter(|(t, v)| **v > 0 && fg_store::sql::project_table(t).is_none())
            .map(|(t, v)| (t.clone(), *v))
            .chain(caches.iter().flatten().cloned())
            .collect();
        let cache_versions: BTreeMap<String, u64> = req
            .graph
            .ops
            .iter()
            .zip(&caches)
            .filter_map(|(op, c)| Some((op.name.clone(), c.as_ref()?.1)))
            .collect();
        // A table the job writes is tagged once, at its end (`record_outputs`).
        let writes = |t: &str| {
            listed.iter().any(|n| {
                index.table_of(n) == Some(t) || index.column_of(n).is_some_and(|(c, _)| c == t)
            })
        };
        let (deferred_tags, tags): (Vec<_>, Vec<_>) =
            tags.into_iter().partition(|(t, _)| writes(t));
        let tagging = {
            let (tables, job) = (self.tables.clone(), job_id.clone());
            tokio::spawn(async move {
                try_join_all(tags.iter().map(|(t, v)| tables.tag(t, &job, *v)))
                    .await
                    .map(|_| ())
            })
        };
        for ((at, t), version) in unread.into_iter().zip(read) {
            fixed.insert(t, version);
            inputs[at]["version"] = version.into();
        }
        // A fixed table's identity is that of the nodes whose succeeded run wrote what it
        // holds (as if they were listed), else the version of what its readers take from it:
        // the cells of its columns listed in this job come from those nodes instead.
        let mut versions = BTreeMap::new();
        let mut recorded = BTreeMap::new();
        for (t, v) in &fixed {
            let ids: BTreeMap<String, Key> = self
                .catalog
                .identities(t, *v)
                .await?
                .into_iter()
                .filter_map(|(c, k)| Some((c, Key::from_hex(&k)?)))
                .collect();
            let skipped: Vec<String> = index
                .table(t)
                .map(|spec| {
                    spec.columns
                        .iter()
                        .filter(|c| listed.contains(&c.node) || ids.contains_key(&c.name))
                        .map(|c| c.name.clone())
                        .collect()
                })
                .unwrap_or_default();
            let v = if skipped.is_empty() {
                *v
            } else {
                self.catalog.content_version(t, *v, &skipped).await?
            };
            versions.insert(t.clone(), v);
            if !ids.is_empty() {
                recorded.insert(t.clone(), ids);
            }
        }
        for (t, version) in live_tables.iter().zip(live) {
            versions.insert(t.clone(), version);
            inputs.push(serde_json::json!({"node": t, "table": t, "version": version}));
        }
        // Tables with writers other scripts defined: their rows are not this graph's alone.
        let mut foreign = BTreeSet::new();
        for t in &req.graph.tables {
            if let TableSource::Writers { writers } = &t.source {
                let current = self.catalog.sources(&t.name).await?;
                if current
                    .iter()
                    .any(|s| !writers.iter().any(|w| w.name == s.name))
                {
                    foreign.insert(t.name.clone());
                }
            }
        }
        let streaming = crate::streaming::plan(
            &index,
            &crate::streaming::Inputs {
                listed: &listed,
                live_tables: &live_tables,
                versions: &versions,
                recorded: &recorded,
                foreign: &foreign,
                limit: req.limit,
            },
        )?;
        let identities: Vec<Identity> = streaming
            .identities
            .iter()
            .map(|(t, c, k, code)| Identity {
                table: t.clone(),
                part: c.clone(),
                key: k.to_hex(),
                code: code.to_hex(),
            })
            .collect();
        self.catalog.record_identities(&job_id, &identities).await?;
        let mut codes: BTreeMap<String, BTreeMap<String, String>> = BTreeMap::new();
        for i in &identities {
            codes
                .entry(i.table.clone())
                .or_default()
                .insert(i.part.clone(), i.code.clone());
        }
        self.catalog
            .set_job_inputs(&job_id, &serde_json::Value::Array(inputs).to_string())
            .await?;
        self.catalog
            .set_job_status(&job_id, "running", None)
            .await?;
        let progress = counted(&index, &listed);
        self.running.lock().unwrap().insert(
            job_id.clone(),
            Arc::new(Running {
                cancelled: AtomicBool::new(false),
                progress: Mutex::new(progress),
                counters: Counters::Whole,
                recipes: recipes.clone(),
                outputs: Mutex::default(),
                saved: tokio::sync::Mutex::new(Some(BTreeMap::new())),
                tagging: Mutex::new(Some(tagging)),
                deferred_tags: Mutex::new(deferred_tags),
                early_tags: Mutex::default(),
                last_commits: Mutex::default(),
                fingerprint: Mutex::default(),
                noop: Mutex::default(),
                caches: Mutex::default(),
            }),
        );
        let versions = try_join_all(
            req.graph
                .tables
                .iter()
                .map(|t| self.tables.latest_version(&t.name)),
        )
        .await?;
        let new_tables: BTreeSet<String> = req
            .graph
            .tables
            .iter()
            .zip(versions)
            .filter(|(_, v)| v.is_none())
            .map(|(t, _)| t.name.clone())
            .collect();
        let declared = self.declared(&req.graph).await?;
        let names: Vec<&String> = req
            .graph
            .tables
            .iter()
            .map(|t| &t.name)
            .filter(|t| fg_store::sql::project_table(t).is_none())
            .collect();
        let heads: BTreeMap<String, u64> =
            try_join_all(names.iter().map(|t| self.tables.latest_version(t)))
                .await?
                .into_iter()
                .zip(names)
                .filter_map(|(v, t)| Some((t.clone(), v?)))
                .collect();
        let sizes: BTreeMap<String, (u64, u64)> = heads
            .iter()
            .map(|(t, v)| (t.clone(), *v))
            .chain(
                cache_versions
                    .iter()
                    .map(|(op, v)| (format!("cache:{op}"), *v)),
            )
            .filter_map(|(n, v)| {
                let size = self.tables.manifest_size(&n, v)?;
                Some((n, (v, size)))
            })
            .collect();
        // The caches' manifests and index files a node opens first: no GET for them.
        let cache_heads: Vec<(String, u64)> = cache_versions
            .iter()
            .map(|(op, v)| (format!("cache:{op}"), *v))
            .collect();
        let files: BTreeMap<String, Vec<u8>> = self
            .tables
            .version_files(&cache_heads, PLAN_FILES)
            .into_iter()
            .map(|(k, b)| (k, b.to_vec()))
            .collect();
        let manifests: BTreeMap<String, (u64, Vec<u8>)> = heads
            .iter()
            .filter_map(|(t, v)| Some((t.clone(), (*v, self.tables.held_manifest(t, *v)?))))
            .collect();
        let coverage: BTreeMap<String, Vec<(String, u64, String, String)>> =
            try_join_all(heads.keys().map(|t| self.catalog.coverage(t)))
                .await?
                .into_iter()
                .zip(heads.keys())
                // A node queries a table with many fragments itself: the plan stays small.
                .filter(|(rows, _)| !rows.is_empty() && rows.len() <= 10_000)
                .map(|(rows, t)| {
                    let rows = rows
                        .into_iter()
                        .map(|((c, f), (b, d))| (c, f, b, d))
                        .collect();
                    (t.clone(), rows)
                })
                .collect();
        // Slices are evaluated now, at job start (rule 8); refreshing an op whole wins.
        let mut slices = BTreeMap::new();
        for (op, s) in &req.slices {
            if !req.graph.ops.iter().any(|o| &o.name == op) {
                return Err(Error::Planning(format!(
                    "refresh={{{op}: ...}}: no op named {op} runs in this job"
                )));
            }
            if !req.refresh.contains(op) {
                slices.insert(op.clone(), self.slice_ids(s).await?);
            }
        }
        let plan = JobPlan {
            job_id,
            new_tables,
            slices,
            sizes,
            manifests,
            files,
            blobs: Default::default(),
            coverage,
            graph: req.graph,
            listed,
            live_tables,
            fixed,
            recipes: pinned,
            refresh: req.refresh.into_iter().collect(),
            limit: req.limit,
            codes,
            follow: req.follow,
            calls: streaming.calls,
            loops: streaming.loops,
            bundle: req.bundle,
            code: Some(req.code),
            declared,
            partition: None,
            split_rows: false,
            cache_versions,
            heads,
            partitions: self.catalog.partitions(None).await?,
            split: None,
            idle_ms: req.idle_ms,
            stores: Default::default(),
        };
        self.check_noop(&plan).await?;
        Ok(plan)
    }

    /// The `_id`s of the rows of a slice view.
    async fn slice_ids(&self, s: &fg_protocol::SliceSpec) -> Result<Vec<String>> {
        let params = fg_store::sql::Params::from_json(Some(&s.params.to_string()))?;
        let sql = format!("SELECT _id FROM ({}) AS __slice", s.sql);
        let df = self
            .sql
            .dataframe(&sql, &params, &fg_store::sql::Snapshot::default())
            .await?;
        let batches = df.collect().await.map_err(Error::storage)?;
        let mut ids = Vec::new();
        for b in &batches {
            let col = datafusion::arrow::compute::cast(
                b.column(0),
                &datafusion::arrow::datatypes::DataType::Utf8,
            )
            .map_err(Error::storage)?;
            let col = col
                .as_any()
                .downcast_ref::<datafusion::arrow::array::StringArray>()
                .ok_or_else(|| Error::Sql("a slice's _id is not text".into()))?;
            ids.extend(col.iter().flatten().map(str::to_string));
        }
        Ok(ids)
    }

    /// The fingerprint of a plan whose nodes do nothing but cells of stored columns (no
    /// loops, follow, limit, refresh, Value or stream arguments, new tables): what its table
    /// stages build from it is a function of it alone.
    fn noop_key(plan: &JobPlan) -> Result<Option<Key>> {
        if !plan.loops.is_empty()
            || plan.follow
            || plan.limit.is_some()
            || !plan.refresh.is_empty()
            || !plan.slices.is_empty()
            || plan.split.is_some()
            || plan.partition.is_some()
            || !plan.new_tables.is_empty()
            || !plan.live_tables.is_empty()
            || !plan.calls.is_empty()
            || plan.listed.is_empty()
        {
            return Ok(None);
        }
        let index = GraphIndex::new(&plan.graph)?;
        for id in &plan.listed {
            let NodeKind::Call { op, args, .. } = &index.node(id)?.kind else {
                return Ok(None);
            };
            let plain = args.iter().all(|a| {
                !matches!(
                    a.value,
                    fg_protocol::ArgValue::Value { .. } | fg_protocol::ArgValue::Stream { .. }
                )
            });
            if index.column_of(id).is_none() || !plain || !index.op(op)?.init_values.is_empty() {
                return Ok(None);
            }
        }
        let mut h = fg_core::Hasher::new("fg-noop-plan");
        for part in [
            serde_json::to_string(&plan.graph),
            serde_json::to_string(&plan.listed),
            serde_json::to_string(&plan.recipes),
            serde_json::to_string(&plan.codes),
            // The code versions workers in other languages declare join the op keys.
            serde_json::to_string(&plan.declared),
        ] {
            h.field(part.map_err(Error::protocol)?.as_bytes());
        }
        Ok(Some(h.finish()))
    }

    /// Whether every listed cell is a hit at the planned heads, by the consumers the
    /// tables' stages sent for a job of the same plan: then the job ends here (`end_noop`).
    async fn check_noop(&self, plan: &JobPlan) -> Result<()> {
        let Some(key) = Self::noop_key(plan)? else {
            return Ok(());
        };
        let Some(r) = self.running.lock().unwrap().get(&plan.job_id).cloned() else {
            return Ok(());
        };
        *r.fingerprint.lock().unwrap() = Some(key);
        let index = GraphIndex::new(&plan.graph)?;
        let tables: BTreeSet<String> = plan
            .listed
            .iter()
            .filter_map(|id| Some(index.column_of(id)?.0.to_string()))
            .collect();
        let mut hits = Vec::new();
        for t in &tables {
            let memo = self.memo.lock().unwrap().get(&(t.clone(), key)).cloned();
            let (Some(memo), Some(v)) = (memo, plan.heads.get(t)) else {
                return Ok(());
            };
            let consumers: Vec<fg_store::coverage::Consumer> =
                serde_json::from_value(memo.consumers).map_err(Error::protocol)?;
            let ds = self.tables.at(t, *v).await?;
            let rows = self.catalog.coverage(t).await?;
            if !fg_store::coverage::uncovered(&ds, &consumers, &rows).is_empty() {
                return Ok(());
            }
            let n: u64 = ds
                .manifest()
                .fragments
                .iter()
                .map(|f| f.num_rows().unwrap_or(0) as u64)
                .sum();
            hits.extend(memo.hits.into_iter().map(|h| (h, n)));
        }
        *r.noop.lock().unwrap() = Some(hits);
        Ok(())
    }

    /// End a job `check_noop` found has nothing to compute: its hit rows in `fg.calls`, its
    /// progress, and the tags of what it would have written, at the planned versions.
    /// Returns false for any other job. `finish` records its end.
    pub async fn end_noop(&self, job_id: &str) -> Result<bool> {
        let Some(r) = self.running.lock().unwrap().get(job_id).cloned() else {
            return Ok(false);
        };
        let Some(hits) = r.noop.lock().unwrap().take() else {
            return Ok(false);
        };
        let system = fg_store::system::SystemWriter::new(self.tables.clone(), None);
        let now = fg_store::catalog::now_micros();
        for (h, rows) in hits {
            let op = h["op"].as_str().unwrap_or_default().to_string();
            let args: fg_store::system::CallArgs =
                serde_json::from_value(h["args"].clone()).map_err(Error::protocol)?;
            self.progress(
                job_id,
                &op,
                Progress {
                    cached: rows,
                    ..Default::default()
                },
            );
            system.call(fg_store::system::CallEvent {
                id: fg_core::new_call_id(),
                job: job_id.to_string(),
                op,
                op_key: h["op_key"].as_str().unwrap_or_default().to_string(),
                call_key: None,
                partition: 0,
                worker: String::new(),
                attempt: 1,
                started: now,
                finished: Some(now),
                status: "succeeded".into(),
                rows_in: rows,
                rows_out: rows,
                rows_cached: rows,
                cursor: None,
                gpu_seconds: 0.0,
                times: None,
                args: Some(Arc::new(args)),
            });
        }
        // Nothing is written: the deferred tags go now, beside the calls' commit.
        let deferred = std::mem::take(&mut *r.deferred_tags.lock().unwrap());
        let tags = try_join_all(deferred.iter().map(|(t, v)| self.tables.tag(t, job_id, *v)));
        futures::try_join!(system.settle(), tags)?;
        Ok(true)
    }

    /// The code version each op of `graph` is keyed by: the one the processes of its workers
    /// declared last. Two versions for one op are a planning error.
    async fn declared(&self, graph: &GraphSpec) -> Result<BTreeMap<String, String>> {
        let mut by_op: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
        for (worker, op, code) in self.catalog.declared_code().await? {
            if graph
                .workers
                .iter()
                .any(|w| w.name == worker && w.ops.contains(&op))
            {
                by_op.entry(op).or_default().insert(code);
            }
        }
        by_op
            .into_iter()
            .map(|(op, versions)| match versions.len() {
                1 => Ok((op, versions.into_iter().next().unwrap())),
                _ => Err(Error::Planning(format!(
                    "op {op:?}: its workers declare different code versions {versions:?}; its key would depend on routing"
                ))),
            })
            .collect()
    }

    /// Rule 2 of design §3.4: listed nodes read the steps they do not list as stored, so
    /// planning fails when such a step, upstream through any chain, holds rows its definition
    /// here no longer computes, or a sample of a run with `limit=` (unless this run has a
    /// limit too). The error names each step, the rows it reads (an upper bound of the rows
    /// to redo) and the run that brings them and the steps between up to date. A step the
    /// script does not define is checked against its current definition. Exempt: reads
    /// pinned with `FOR VERSION AS OF`, steps reading no table (sources), feedback loops and
    /// actors.
    async fn check_upstream(
        &self,
        index: &GraphIndex<'_>,
        req: &RunRequest,
        listed: &BTreeSet<String>,
        live_tables: &BTreeSet<String>,
    ) -> Result<()> {
        let in_loops: BTreeSet<String> = index.loops().into_iter().flatten().collect();
        // The current recipe of each column: table → column → recipe version.
        let mut current: BTreeMap<String, BTreeMap<String, String>> = BTreeMap::new();
        for r in self.catalog.current_recipes().await? {
            current
                .entry(r.table_name)
                .or_default()
                .insert(r.column, r.version);
        }
        // A step's name → the names of the unlisted steps that read it.
        let mut readers: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
        // A step's name → why it is not current, and its node when the script defines it.
        let mut behind: BTreeMap<String, (String, Option<&NodeSpec>)> = BTreeMap::new();
        let mut seen: BTreeSet<String> = BTreeSet::new();
        let mut visited: BTreeSet<&str> = listed.iter().map(String::as_str).collect();
        let mut todo: Vec<&NodeSpec> = listed
            .iter()
            .map(|id| index.node(id))
            .collect::<Result<_>>()?;
        while let Some(node) = todo.pop() {
            let reader = (!listed.contains(&node.id)).then(|| step_name(index, &node.id));
            // A view's inputs leave out the tables it reads only `FOR VERSION AS OF`.
            for (table, columns) in index.reads(node) {
                if table.starts_with("fg.") || fg_store::sql::project_table(table).is_some() {
                    continue;
                }
                let mut parts: Vec<(&str, Option<&NodeSpec>)> = Vec::new();
                if !live_tables.contains(table) {
                    match index.table(table).map(|s| &s.source) {
                        // Each writer reads its own input; its rows are not one definition,
                        // so only a `limit=` sample in them is checked.
                        Ok(TableSource::Writers { .. }) => {
                            if !index
                                .producers(table)
                                .iter()
                                .any(|p| listed.contains(&p.id))
                            {
                                parts.push(("", None));
                            }
                            for p in index.producers(table) {
                                if !listed.contains(&p.id)
                                    && index.stores(p)
                                    && visited.insert(p.id.as_str())
                                {
                                    todo.push(p);
                                }
                            }
                        }
                        _ => parts.push(("", index.producers(table).first().copied())),
                    }
                }
                let reads = |c: &str| {
                    !c.starts_with('~') && columns.as_ref().is_none_or(|cs| cs.contains(&c))
                };
                let spec = index.table(table).ok();
                for c in spec.map_or(&[][..], |s| s.columns.as_slice()) {
                    if reads(&c.name) {
                        parts.push((c.name.as_str(), Some(index.node(&c.node)?)));
                    }
                }
                // A table the script reopens or only names in SQL: its current columns the
                // script does not define.
                if spec.is_none_or(|s| matches!(s.source, TableSource::Existing)) {
                    for c in current.get(table).into_iter().flat_map(|cs| cs.keys()) {
                        if !c.starts_with('~')
                            && index.reads_column(node, table, c)
                            && !spec.is_some_and(|s| s.columns.iter().any(|d| d.name == *c))
                        {
                            parts.push((c.as_str(), None));
                        }
                    }
                }
                let mut unseen = Vec::new();
                for (part, n) in parts {
                    let name = match part {
                        "" => table.to_string(),
                        c => format!("{table}.{c}"),
                    };
                    if let Some(n) = n
                        && (listed.contains(&n.id) || !index.stores(n))
                    {
                        continue;
                    }
                    if let Some(r) = &reader {
                        readers.entry(name.clone()).or_default().insert(r.clone());
                    }
                    if let Some(n) = n
                        && visited.insert(n.id.as_str())
                    {
                        todo.push(n);
                    }
                    if seen.insert(name.clone()) {
                        unseen.push((part, n, name));
                    }
                }
                if unseen.is_empty() {
                    continue;
                }
                let wanted: Vec<&str> = unseen.iter().map(|(p, _, _)| *p).collect();
                let writers = self.catalog.writers(table, &wanted).await?;
                for (part, n, name) in unseen {
                    let Some(list) = writers.get(part) else {
                        // A named table's rows no writer computed are empty, and a column
                        // defined here that no job computed reads as NULL. Unnamed steps run
                        // inside the listed ones that read them.
                        let named = spec.is_some_and(|s| s.named);
                        let n = n.or_else(|| {
                            (part.is_empty() && named)
                                .then(|| index.producers(table).first().copied())
                                .flatten()
                        });
                        if let Some(n) = n
                            && !in_loops.contains(&n.id)
                            && (part.is_empty() && named
                                || !part.is_empty()
                                    && match self.tables.latest(table).await? {
                                        Some(ds) => {
                                            ds.count_rows(None).await.map_err(Error::storage)? > 0
                                        }
                                        None => false,
                                    })
                        {
                            behind.insert(name, ("no job has computed it".to_string(), Some(n)));
                        }
                        continue;
                    };
                    let writers_rows = part.is_empty()
                        && matches!(
                            index.table(table).map(|s| &s.source),
                            Ok(TableSource::Writers { .. })
                        );
                    if list[0].limited && req.limit.is_none() {
                        let mut why = format!("holds the sample of job {} (limit=)", list[0].job);
                        if n.is_none() && !writers_rows {
                            why.push_str("; this script does not define it: define it here");
                        }
                        behind.insert(name, (why, None));
                        continue;
                    }
                    if writers_rows {
                        continue;
                    }
                    let stored = Self::stored_code(list);
                    let (current, what) = match n {
                        Some(n) => {
                            let exempt = in_loops.contains(&n.id)
                                || (index.reads(n).is_empty() && index.deps(n).is_empty())
                                || matches!(
                                    &n.kind,
                                    NodeKind::Call {
                                        shape: Shape::Actor,
                                        ..
                                    }
                                );
                            if exempt {
                                continue;
                            }
                            (crate::streaming::code_key(index, n).to_hex(), kind_of(n))
                        }
                        None => match self.current_code(table, part, &current).await? {
                            Some(c) => (c, "its current definition".to_string()),
                            None => continue,
                        },
                    };
                    let mut why = match stored {
                        Stored::Exempt => continue,
                        Stored::Current(c, _) if c == current => continue,
                        Stored::Current(_, job) => {
                            format!("{what} changed since job {job} computed it")
                        }
                        Stored::Mixed { newest, older } => format!(
                            "job {newest}, which did not complete, computed part of it with other code \
                             than job {older}"
                        ),
                        Stored::Unknown(job) => format!(
                            "job {job} recorded no code for it (a catalog rebuilt from commit \
                             logs without it): run it again"
                        ),
                    };
                    if n.is_none() {
                        why.push_str(
                            "; this script does not define it: list it to run its current \
                             definition, or define it here",
                        );
                    }
                    behind.insert(name, (why, n));
                }
            }
        }
        if behind.is_empty() {
            return Ok(());
        }
        let mut lines = Vec::new();
        for (name, (why, node)) in &behind {
            let bound = match node {
                Some(n) => {
                    let mut rows = 0;
                    for (t, _) in index.reads(n) {
                        if t.starts_with("fg.") || fg_store::sql::project_table(t).is_some() {
                            continue;
                        }
                        if let Some(ds) = self.tables.latest(t).await? {
                            rows += ds.count_rows(None).await.map_err(Error::storage)?;
                        }
                    }
                    format!(" (up to {rows} row{})", if rows == 1 { "" } else { "s" })
                }
                None => String::new(),
            };
            lines.push(format!("- {name}: {why}{bound}"));
        }
        // The steps behind, and the unlisted ones reading them, then the targets.
        let mut fix: BTreeSet<String> = behind.keys().cloned().collect();
        let mut todo: Vec<String> = fix.iter().cloned().collect();
        while let Some(name) = todo.pop() {
            for r in readers.get(&name).into_iter().flatten() {
                if fix.insert(r.clone()) {
                    todo.push(r.clone());
                }
            }
        }
        let tables: BTreeSet<String> = fix.iter().filter(|n| !n.contains('.')).cloned().collect();
        let mut run: Vec<String> = fix
            .into_iter()
            .filter(|n| n.split_once('.').is_none_or(|(t, _)| !tables.contains(t)))
            .collect();
        for t in &req.targets {
            let name = match t {
                Target::Node { node } => step_name(index, node),
                t => target_name(t),
            };
            if !run.contains(&name) {
                run.push(name);
            }
        }
        Err(Error::Planning(format!(
            "this run would read steps as stored that are not current:\n{}\nrun them first with \
             the steps between, or add them to this run: p.run({})",
            lines.join("\n"),
            run.join(", ")
        )))
    }

    /// Tag a job's outputs with the job id at their final version (`FOR VERSION AS OF
    /// '<job>'`) and record its last progress, which it returns. Its end is recorded by
    /// `finish`, whatever this returns.
    /// A log built for `job` appended to op cache `table`.
    /// The tables a running job committed to.
    pub fn outputs_of(&self, job: &str) -> Vec<String> {
        match self.running.lock().unwrap().get(job) {
            Some(r) => r.outputs.lock().unwrap().iter().cloned().collect(),
            None => Vec::new(),
        }
    }

    pub fn wrote_cache(&self, job: &str, table: &str) {
        if let Some(r) = self.running.lock().unwrap().get(job) {
            r.caches.lock().unwrap().insert(table.to_string());
        }
    }

    pub async fn record_outputs(&self, job_id: &str) -> Result<BTreeMap<String, Progress>> {
        let running = self.running.lock().unwrap().remove(job_id);
        let Some(r) = running else {
            let mut progress = self.saved_progress(job_id).await?;
            self.count_failed(job_id, &mut progress).await?;
            return Ok(progress);
        };
        let tagging = r.tagging.lock().unwrap().take();
        if let Some(t) = tagging {
            t.await
                .map_err(|e| Error::Storage(format!("tagging the job's inputs: {e}")))??;
        }
        let outputs = r.outputs.lock().unwrap().clone();
        // The caches it appended to are indexed beside the end, never on its path: the next
        // job probes the index instead of scanning their new entries.
        for table in std::mem::take(&mut *r.caches.lock().unwrap()) {
            let tables = self.tables.clone();
            tokio::spawn(async move {
                if let Err(e) = fg_store::cache::index_cache(&tables, &table).await {
                    tracing::warn!(%table, "indexing an op cache: {e}");
                }
            });
        }
        let deferred = std::mem::take(&mut *r.deferred_tags.lock().unwrap());
        let unwritten = deferred
            .iter()
            .filter(|(t, _)| !outputs.contains(t))
            .map(|(t, v)| self.tables.tag(t, job_id, *v));
        let mut early = std::mem::take(&mut *r.early_tags.lock().unwrap());
        let last = std::mem::take(&mut *r.last_commits.lock().unwrap());
        let written = outputs.iter().map(|t| {
            let started = early.remove(t);
            let committed = last.get(t).copied();
            async move {
                // The tag names the job's own last commit of the table: a later version
                // (another job's, an index update) is not the job's.
                let latest = match committed {
                    Some(v) => Some(v),
                    None => self.tables.latest_version(t).await?,
                };
                // The tag a commit started: done at the final version, or moved from it.
                if let Some((v, task)) = started {
                    let r = task
                        .await
                        .map_err(|e| Error::Storage(format!("tagging {t}: {e}")))?;
                    if latest == Some(v) {
                        return r;
                    }
                }
                match latest {
                    Some(v) => self.tables.tag(t, job_id, v).await,
                    None => Ok(()),
                }
            }
        });
        futures::try_join!(try_join_all(written), try_join_all(unwritten))?;
        let mut saved = r.saved.lock().await;
        *saved = None;
        let mut progress = r.progress.lock().unwrap().clone();
        if let Counters::SinceAdopted = r.counters {
            self.count_failed(job_id, &mut progress).await?;
        }
        let json = serde_json::to_string(&progress).map_err(Error::storage)?;
        self.catalog.set_job_progress(job_id, &json).await?;
        Ok(progress)
    }

    /// The counters a job's last commit wrote to the catalog.
    async fn saved_progress(&self, job_id: &str) -> Result<BTreeMap<String, Progress>> {
        match self.catalog.job_progress(job_id).await? {
            Some(json) => serde_json::from_str(&json).map_err(Error::storage),
            None => Ok(BTreeMap::new()),
        }
    }

    /// The code a part's stored cells were computed with, from the jobs that committed it
    /// (`Catalog::writers`, newest first).
    fn stored_code(writers: &[fg_store::catalog::Writer]) -> Stored {
        let mut codes: Vec<(&str, String)> = Vec::new();
        for w in writers {
            let code = match &w.code {
                WriterCode::Recorded(c) => c.clone(),
                WriterCode::NotComputed => continue,
                WriterCode::Unrecorded => return Stored::Unknown(w.job.clone()),
            };
            codes.push((&w.job, code));
        }
        let Some((newest, code)) = codes.first().cloned() else {
            return Stored::Exempt;
        };
        match codes.iter().find(|(_, c)| *c != code) {
            Some((older, _)) => Stored::Mixed {
                newest: newest.to_string(),
                older: older.to_string(),
            },
            None => Stored::Current(code, newest.to_string()),
        }
    }

    /// The code key of the current definition of a part the script does not define: a
    /// column's current recipe, a stored view's SQL, or what the latest job planning an op
    /// output's rows recorded. `None` when the catalog has none.
    async fn current_code(
        &self,
        table: &str,
        part: &str,
        recipes: &BTreeMap<String, BTreeMap<String, String>>,
    ) -> Result<Option<String>> {
        if !part.is_empty() {
            let base = recipes
                .get(table)
                .and_then(|cs| cs.get(part))
                .and_then(|v| Key::from_hex(v));
            return Ok(base.map(|k| {
                let mut h = Hasher::new("fg-code");
                h.raw(&k.0);
                h.finish().to_hex()
            }));
        }
        if let Some(v) = self.catalog.view(table).await?.filter(|v| v.stored) {
            let mut h = Hasher::new("fg-code");
            h.field(fg_store::sql::normalized_sql(&v.sql).as_bytes());
            h.field(v.params.as_bytes());
            return Ok(Some(h.finish().to_hex()));
        }
        Ok(self.catalog.latest_code(table, "").await?.map(|(_, c)| c))
    }

    /// The editable tables listed nodes read that the client sent as existing tables (a
    /// stored recipe's arguments, a table's other sources): roots like any editable table.
    async fn reopened_editable_reads(
        &self,
        index: &GraphIndex<'_>,
        listed: &BTreeSet<String>,
    ) -> Result<BTreeSet<String>> {
        let mut out = BTreeSet::new();
        for id in listed {
            for (t, _) in index.reads(index.node(id)?) {
                if out.contains(t)
                    || !index
                        .table(t)
                        .is_ok_and(|s| matches!(s.source, TableSource::Existing))
                {
                    continue;
                }
                if self
                    .catalog
                    .table(t)
                    .await?
                    .is_some_and(|r| r.kind == "editable")
                {
                    out.insert(t.to_string());
                }
            }
        }
        Ok(out)
    }

    /// Raise the `failed` of each op in `progress` to its failed rows and calls in
    /// `fg.errors`, which outlive the counters of a coordinator that restarted while the job
    /// ran.
    async fn count_failed(
        &self,
        job_id: &str,
        progress: &mut BTreeMap<String, Progress>,
    ) -> Result<()> {
        let query = "SELECT op, count(DISTINCT coalesce(_id, call)) AS n FROM fg.errors \
                     WHERE job = ? AND op <> '' GROUP BY op";
        let params = fg_store::sql::Params::Positional(vec![job_id.into()]);
        let batches: Vec<_> = self
            .sql
            .query(query, &params, &fg_store::sql::Snapshot::default())
            .await?
            .try_collect()
            .await
            .map_err(Error::storage)?;
        for b in &batches {
            let ops = b.column(0).as_string_opt::<i32>();
            let counts = b
                .column(1)
                .as_primitive_opt::<arrow_array::types::Int64Type>();
            let (Some(ops), Some(counts)) = (ops, counts) else {
                return Err(Error::Storage("fg.errors counts of a job".into()));
            };
            for (op, n) in ops.iter().zip(counts.iter()) {
                if let (Some(op), Some(n)) = (op, n)
                    && let Some(e) = progress.get_mut(op)
                {
                    e.failed = e.failed.max(n as u64);
                }
            }
        }
        Ok(())
    }

    /// The first row failure of a job in `fg.errors`: its op, row and message.
    pub async fn first_error(&self, job_id: &str) -> Result<Option<String>> {
        let query = "SELECT op, coalesce(_id, call) AS row, error_type, message FROM fg.errors \
                     WHERE job = ? AND op <> '' ORDER BY time LIMIT 1";
        let params = fg_store::sql::Params::Positional(vec![job_id.into()]);
        let batches: Vec<_> = self
            .sql
            .query(query, &params, &fg_store::sql::Snapshot::default())
            .await?
            .try_collect()
            .await
            .map_err(Error::storage)?;
        let Some(b) = batches.iter().find(|b| b.num_rows() > 0) else {
            return Ok(None);
        };
        let text = |i: usize| {
            datafusion::arrow::util::display::array_value_to_string(b.column(i), 0)
                .map_err(Error::storage)
        };
        Ok(Some(format!(
            "first: {} row {}: {}: {}",
            text(0)?,
            text(1)?,
            text(2)?,
            text(3)?
        )))
    }

    /// Write a running job's counters to the catalog when they changed since the last
    /// write, so processes other than this one (`fg ui` on a local store) see them live.
    async fn save_progress(&self, job_id: &str, r: &Running) -> Result<()> {
        let mut saved = r.saved.lock().await;
        let Some(last) = saved.as_mut() else {
            return Ok(());
        };
        let now = r.progress.lock().unwrap().clone();
        if *last == now {
            return Ok(());
        }
        let json = serde_json::to_string(&now).map_err(Error::storage)?;
        self.catalog.set_job_progress(job_id, &json).await?;
        *last = now;
        Ok(())
    }

    /// The version a job reads of `table` (its latest, 0 for no table; the job tags it); a
    /// table of another project (`project.table`, `org.project.table`) is read at its latest
    /// version, untagged: its project keeps it.
    async fn read_version(&self, table: &str) -> Result<u64> {
        if let Some((project, local)) = fg_store::sql::project_table(table) {
            let other = self.sql.sibling(project, local).await?;
            return Ok(other.tables().latest_version(local).await?.unwrap_or(0));
        }
        Ok(self.tables.latest_version(table).await?.unwrap_or(0))
    }

    /// Record the end of a job.
    pub async fn finish(&self, job_id: &str, outcome: &JobOutcome) -> Result<()> {
        let (status, err) = match outcome {
            JobOutcome::Succeeded => ("succeeded", None),
            JobOutcome::Partial(e) => ("partial", Some(e.as_str())),
            JobOutcome::Failed(e) => ("failed", Some(e.as_str())),
            JobOutcome::Cancelled => ("cancelled", None),
        };
        self.catalog.set_job_status(job_id, status, err).await?;
        self.catalog.checkpoint().await
    }

    pub fn cancel(&self, job_id: &str) {
        if let Some(r) = self.running.lock().unwrap().get(job_id) {
            r.cancelled.store(true, Ordering::SeqCst);
        }
    }

    /// Per-op counters of a job: live while this coordinator runs it, else as recorded when
    /// it ended.
    pub async fn progress_of(&self, job_id: &str) -> Result<BTreeMap<String, Progress>> {
        if let Some(r) = self.running.lock().unwrap().get(job_id) {
            return Ok(r.progress.lock().unwrap().clone());
        }
        self.saved_progress(job_id).await
    }

    /// Per-op counters of every job this coordinator runs.
    pub fn running(&self) -> fg_store::system::Running {
        self.running
            .lock()
            .unwrap()
            .iter()
            .map(|(id, r)| (id.clone(), r.progress.lock().unwrap().clone()))
            .collect()
    }

    pub async fn pin(&self, job_id: &str) -> Result<()> {
        self.catalog.pin_job(job_id).await
    }
}

impl ControlPlane for Coordinator {
    fn cover(
        &self,
        job: &str,
        table: &str,
        read: u64,
        fragments: Vec<u64>,
        sent: serde_json::Value,
    ) -> BoxFuture<'_, Result<()>> {
        let (job, table) = (job.to_string(), table.to_string());
        Box::pin(async move {
            let memo = Memo {
                consumers: sent["consumers"].clone(),
                hits: sent["hits"].as_array().cloned().unwrap_or_default(),
            };
            let key = self
                .running
                .lock()
                .unwrap()
                .get(&job)
                .and_then(|r| *r.fingerprint.lock().unwrap());
            if let Some(key) = key.filter(|_| !memo.hits.is_empty()) {
                self.memo
                    .lock()
                    .unwrap()
                    .insert((table.clone(), key), memo.clone());
            }
            let consumers: Vec<fg_store::coverage::Consumer> =
                serde_json::from_value(memo.consumers).map_err(Error::protocol)?;
            fg_store::coverage::record(
                &self.tables,
                &self.catalog,
                &job,
                &table,
                read,
                &fragments,
                &consumers,
            )
            .await
        })
    }

    fn committed(&self, record: CommitRecord) -> BoxFuture<'_, Result<u64>> {
        Box::pin(async move {
            let running = self.running.lock().unwrap().get(&record.job_id).cloned();
            if let Some(r) = &running {
                r.outputs.lock().unwrap().insert(record.table.clone());
                let mut last = r.last_commits.lock().unwrap();
                let v = last.entry(record.table.clone()).or_default();
                *v = (*v).max(record.lance_version);
                drop(last);
                // Tag the job's first commit of the table now: a job of one commit is
                // tagged by its end; a later commit has its end move the tag.
                let mut early = r.early_tags.lock().unwrap();
                if !early.contains_key(&record.table) {
                    let (tables, table, job, v) = (
                        self.tables.clone(),
                        record.table.clone(),
                        record.job_id.clone(),
                        record.lance_version,
                    );
                    let task = tokio::spawn(async move { tables.tag(&table, &job, v).await });
                    early.insert(record.table.clone(), (record.lance_version, task));
                }
            }
            let seq = self
                .catalog
                .record_commit(
                    &record.table,
                    record.lance_version,
                    Some(&record.job_id),
                    record.rows,
                    record.columns.as_deref(),
                )
                .await?;
            if let Some(r) = running {
                self.save_progress(&record.job_id, &r).await?;
            }
            Ok(seq as u64)
        })
    }

    fn find_call(&self, call_key: Key) -> BoxFuture<'_, Result<Option<CallRecord>>> {
        Box::pin(async move {
            Ok(self
                .catalog
                .call_by_key(&call_key.to_hex())
                .await?
                .map(|c| CallRecord {
                    id: c.id,
                    job_id: c.job,
                    op: c.op,
                    call_key,
                    table: c.table,
                    status: CallStatus::parse(&c.status),
                    rows_out: c.rows_out as u64,
                    result_blob: c.result_blob,
                    cursor: c.cursor,
                    base: c.base.as_deref().and_then(Key::from_hex),
                }))
        })
    }

    fn latest_call(&self, base: Key) -> BoxFuture<'_, Result<Option<CallRecord>>> {
        Box::pin(async move {
            Ok(self
                .catalog
                .latest_call(&base.to_hex())
                .await?
                .and_then(|c| {
                    Some(CallRecord {
                        call_key: Key::from_hex(&c.call_key)?,
                        id: c.id,
                        job_id: c.job,
                        op: c.op,
                        table: c.table,
                        status: CallStatus::parse(&c.status),
                        rows_out: c.rows_out as u64,
                        result_blob: c.result_blob,
                        cursor: c.cursor,
                        base: Some(base),
                    })
                }))
        })
    }

    fn record_call(&self, r: CallRecord) -> BoxFuture<'_, Result<()>> {
        Box::pin(async move {
            let finished = (r.status != CallStatus::Running).then(now_micros);
            // An update keeps the call's `started`.
            let started = now_micros();
            self.catalog
                .upsert_call(&CallRow {
                    id: r.id,
                    job: r.job_id,
                    op: r.op,
                    call_key: r.call_key.to_hex(),
                    table: r.table,
                    status: r.status.as_str().into(),
                    rows_out: r.rows_out as i64,
                    result_blob: r.result_blob,
                    cursor: r.cursor,
                    started,
                    finished,
                    base: r.base.map(|b| b.to_hex()),
                })
                .await
        })
    }

    fn progress(&self, job_id: &str, op: &str, d: Progress) {
        if let Some(r) = self.running.lock().unwrap().get(job_id) {
            let mut p = r.progress.lock().unwrap();
            let e = p.entry(op.to_string()).or_default();
            *e += d;
        }
    }

    fn is_cancelled(&self, job_id: &str) -> bool {
        self.running
            .lock()
            .unwrap()
            .get(job_id)
            .is_some_and(|r| r.cancelled.load(Ordering::SeqCst))
    }

    fn index_cache(&self, op: &str) -> BoxFuture<'_, Result<()>> {
        let table = format!("cache:{op}");
        Box::pin(async move {
            // Folded here, in the job (one process): its end folds it no second time.
            for r in self.running.lock().unwrap().values() {
                r.caches.lock().unwrap().remove(&table);
            }
            fg_store::cache::index_cache(&self.tables, &table).await
        })
    }

    fn report_produced(&self, _table: &str, _version: u64) -> BoxFuture<'_, Result<()>> {
        Box::pin(async {
            Err(Error::Planning(
                "only a split job on a cluster tails a table".into(),
            ))
        })
    }

    fn produced(&self, _table: &str) -> BoxFuture<'_, Result<Option<u64>>> {
        Box::pin(async {
            Err(Error::Planning(
                "only a split job on a cluster tails a table".into(),
            ))
        })
    }
}
