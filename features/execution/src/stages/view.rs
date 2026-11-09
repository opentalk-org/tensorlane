//! A SQL node (`p.view`, design §3.7).
//!
//! - Row-local SQL over live inputs streams: each input batch runs through the query in
//!   memory, joined with fixed inputs (lookups) and, for `_parent` joins between two live
//!   inputs, with the parent's committed rows.
//! - Set-based SQL, and views whose inputs are all fixed, run once their inputs are complete.
//!   In a continuous job, a stored set-based view over editable tables read live runs again
//!   each time those tables settle at newer versions, and sends downstream only the rows
//!   that changed (`run_followed`).
//! - A stored view records, per run, its definition and the input versions it read. A later
//!   run over changed inputs diffs those versions and re-joins only the changed `_id`s when
//!   the query is monotone (no negation, no outer join, no union); otherwise it recomputes.
//!
//! Positions (§3.3): a row-local view inherits its driving input's `_pos`; `UNION ALL` and
//! unordered set-based views number rows in commit order; `ORDER BY` numbers them in order.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::Arc;

use arrow::array::{AsArray, RecordBatch};
use arrow::compute::concat_batches;
use fg_cache::hash_row_values;
use fg_core::{Error, Hasher, Key, Result, new_call_id};
use fg_graph::GraphIndex;
use fg_protocol::{CallRecord, CallStatus, JobPlan, NodeKind, NodeSpec, Progress};
use fg_sql::{
    Arm, POS_CARRY, Params, RefShape, Snapshot, ViewShape, bind, classify, ref_shape,
    rewrite_versions,
};
use fg_system::ErrorEvent;
use fg_tables::{
    DIFF_ROWS, Diff, HASH_COLUMN, RefTarget, RunBuilder, SystemColumns, VersionDiff, diff_versions,
    internal_recipe_column, key_array, pos_array, with_system_columns,
};
use futures::{StreamExt, TryStreamExt};

use super::fg_catalog_now;
use crate::commit::Write;
use crate::edge::{Msg, Receiver, Sender};
use crate::runtime::Ctx;
use crate::util::{is_user_column, positions, quote, set_column, strings};

/// A stored filter view is kept as position references when its rows form runs of at least
/// this many input rows on average; shorter runs read too slowly and are materialized
/// (`benches/benches/views.rs`).
const MIN_RUN_ROWS: u64 = 4096;

/// What a computation of the view sends downstream.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Emit {
    /// Every committed row, those that changed marked fresh: a job's first computation.
    All,
    /// Rows gone or changed since the view's last version as deletes (the rows that version
    /// held), then the changed rows: a followed view's later computations.
    Changes,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Positions {
    Inherit,
    Sequence,
    Ordered,
}

/// What a stored view's run recorded, for the next run to diff against.
#[derive(serde::Serialize, serde::Deserialize)]
struct Record {
    def: String,
    inputs: BTreeMap<String, u64>,
    /// The version of the view the run left, when it holds rows (not references).
    written: Option<u64>,
}

pub struct ViewStage {
    name: String,
    /// The query with parameters bound: the SQL text stays fixed, values enter the key.
    sql: String,
    def: Key,
    store: bool,
    inputs: Vec<String>,
    shape: ViewShape,
    positions: Positions,
    reads_system: bool,
    /// Set when the view may be kept as position references (design §8): stored, every input
    /// fixed in the job, one input filtered with plain columns, and nothing in the graph reads
    /// it. Whether its rows form long enough runs is decided when it is written.
    refs: Option<RefShape>,
    /// Columns ops compute on the view's rows: not part of its result.
    computed: Vec<String>,
    /// The live inputs a stored set-based view follows in a continuous job (`followed`).
    followed: Vec<String>,
}

/// Inputs of a view that are live in this job (listed producers, listed editable tables,
/// and in a continuous job the growing system tables).
fn live_inputs(index: &GraphIndex<'_>, plan: &JobPlan, inputs: &[String]) -> BTreeSet<String> {
    inputs
        .iter()
        .filter(|t| {
            plan.live_tables.contains(*t)
                || (plan.follow && fg_system::APPENDED_TABLES.contains(&t.as_str()))
                || index
                    .producer(t)
                    .is_some_and(|p| plan.listed.contains(&p.id))
        })
        .cloned()
        .collect()
}

fn bound_sql(node: &NodeSpec) -> Result<(String, bool, Vec<String>)> {
    let NodeKind::View {
        sql,
        params,
        store,
        inputs,
    } = &node.kind
    else {
        return Err(Error::Planning(format!("{} is not a view", node.id)));
    };
    let params = if params.is_empty() {
        Params::None
    } else {
        Params::Named(params.clone().into_iter().collect())
    };
    Ok((bind(sql, &params)?, *store, inputs.clone()))
}

/// The live inputs of a stored set-based view in a continuous job: it runs again each time
/// they settle at newer versions (`ViewStage::run_followed`). Empty for every other view.
pub fn followed(index: &GraphIndex<'_>, plan: &JobPlan, node: &NodeSpec) -> Result<Vec<String>> {
    let (sql, store, inputs) = bound_sql(node)?;
    let live = live_inputs(index, plan, &inputs);
    if !plan.follow || !store || live.is_empty() {
        return Ok(Vec::new());
    }
    let (rewritten, _) = rewrite_versions(&sql)?;
    let shape = classify(&rewritten, &live, &|a, b| index.derives_from(a, b))?;
    Ok(match shape.is_set_based() {
        true => live.into_iter().collect(),
        false => Vec::new(),
    })
}

/// The live inputs a view reads row by row in this job: each gets an edge.
pub fn streams(index: &GraphIndex<'_>, plan: &JobPlan, node: &NodeSpec) -> Result<Vec<String>> {
    let (sql, _, inputs) = bound_sql(node)?;
    let (rewritten, _) = rewrite_versions(&sql)?;
    let shape = classify(&rewritten, &live_inputs(index, plan, &inputs), &|a, b| {
        index.derives_from(a, b)
    })?;
    let mut out: Vec<String> = Vec::new();
    if let ViewShape::RowLocal { arms, .. } = &shape {
        for s in arms.iter().filter_map(|a| a.stream.clone()) {
            if !out.contains(&s) {
                out.push(s);
            }
        }
    }
    Ok(out)
}

/// Plan a view's query over its inputs as they are, so a query naming a column or table
/// that is not there fails the job before any op runs. A view over an input that is live,
/// not written yet or gaining a column in the job is planned when it runs instead.
pub async fn check(ctx: &Arc<Ctx>, index: &GraphIndex<'_>, node: &NodeSpec) -> Result<()> {
    let stage = ViewStage::new(ctx, index, node)?;
    let computed = |t: &String| {
        ctx.plan
            .listed
            .iter()
            .any(|n| index.column_of(n).is_some_and(|(table, _)| table == t))
    };
    if !live_inputs(index, &ctx.plan, &stage.inputs).is_empty() || stage.inputs.iter().any(computed)
    {
        return Ok(());
    }
    for t in stage.inputs.iter().filter(|t| !t.contains('.')) {
        if ctx.tables.latest(t).await?.is_none() {
            return Ok(());
        }
    }
    let snap = stage.snapshot(ctx, &BTreeMap::new());
    ctx.sql.dataframe(&stage.sql, &Params::None, &snap).await?;
    Ok(())
}

impl ViewStage {
    pub fn new(ctx: &Arc<Ctx>, index: &GraphIndex<'_>, node: &NodeSpec) -> Result<ViewStage> {
        let (sql, store, inputs) = bound_sql(node)?;
        let name = index
            .table_of(&node.id)
            .ok_or_else(|| Error::Planning(format!("view {} has no name", node.id)))?;
        let (rewritten, _) = rewrite_versions(&sql)?;
        let shape = classify(
            &rewritten,
            &live_inputs(index, &ctx.plan, &inputs),
            &|a, b| index.derives_from(a, b),
        )?;
        let positions = match &shape {
            ViewShape::RowLocal { union: false, .. } => Positions::Inherit,
            ViewShape::RowLocal { union: true, .. } => Positions::Sequence,
            ViewShape::SetBased { reason } if reason == "ORDER BY" => Positions::Ordered,
            ViewShape::SetBased { .. } => Positions::Sequence,
        };
        let mut def = Hasher::new("fg-view-def");
        def.field(sql.as_bytes());
        let read_in_graph = index
            .spec
            .nodes
            .iter()
            .any(|n| n.id != node.id && index.inputs(n).iter().any(|i| i.table == name));
        let live = live_inputs(index, &ctx.plan, &inputs);
        // References hold no rows of their own to index.
        let indexed = index
            .spec
            .tables
            .iter()
            .any(|t| t.name == name && !t.index.is_empty());
        let refs = match (
            &shape,
            store && live.is_empty() && !read_in_graph && !indexed,
        ) {
            (
                ViewShape::RowLocal {
                    arms, union: false, ..
                },
                true,
            ) if arms.len() == 1 && arms[0].parents.is_empty() && inputs.len() == 1 => {
                ref_shape(&rewritten).filter(|r| {
                    r.table == inputs[0]
                        && !r.table.starts_with("fg.")
                        && fg_sql::parse_external(&r.table).is_none()
                })
            }
            _ => None,
        };
        let computed = index
            .table(name)
            .map(|t| t.columns.iter().map(|c| c.name.clone()).collect())
            .unwrap_or_default();
        let followed = match ctx.plan.follow && store && shape.is_set_based() {
            true => live.into_iter().collect(),
            false => Vec::new(),
        };
        Ok(ViewStage {
            refs,
            computed,
            followed,
            name: name.to_string(),
            def: def.finish(),
            sql,
            store,
            reads_system: inputs.iter().any(|t| t.starts_with("fg.")),
            inputs: inputs
                .into_iter()
                .filter(|t| !t.starts_with("fg."))
                .collect(),
            shape,
            positions,
        })
    }

    pub async fn run(
        self,
        ctx: Arc<Ctx>,
        edges: Vec<(String, Receiver)>,
        out: Option<Sender>,
    ) -> Result<()> {
        let r = match (edges.is_empty(), self.followed.is_empty()) {
            (false, _) => self.run_streaming(&ctx, edges, out).await,
            (true, true) => self.run_whole(&ctx, out).await,
            (true, false) => self.run_followed(&ctx, out).await,
        };
        if let Err(Error::Sql(msg)) = &r {
            ctx.system.error(ErrorEvent {
                job: ctx.job_id.clone(),
                op: self.name.clone(),
                call: None,
                row_id: None,
                attempt: 1,
                error_type: "SqlError".into(),
                message: msg.clone(),
                traceback: String::new(),
                time: fg_catalog_now(),
            });
            ctx.system.flush().await?;
        }
        r
    }

    fn arms(&self) -> Vec<Arm> {
        match &self.shape {
            ViewShape::RowLocal { arms, .. } => arms.clone(),
            ViewShape::SetBased { .. } => vec![],
        }
    }

    /// Versions of the inputs as they are now: fixed ones from the plan, live ones latest.
    async fn input_versions(&self, ctx: &Ctx) -> Result<BTreeMap<String, u64>> {
        let mut v = BTreeMap::new();
        for t in &self.inputs {
            // A fixed input whose columns this job computed: its rows with those cells.
            let version = match ctx.plan.fixed.get(t) {
                Some(f) => ctx.finished_version(t).unwrap_or(*f),
                None => ctx.tables.latest_version(t).await?.unwrap_or(0),
            };
            v.insert(t.clone(), version);
        }
        Ok(v)
    }

    fn snapshot(&self, ctx: &Ctx, versions: &BTreeMap<String, u64>) -> Snapshot {
        Snapshot {
            versions: versions
                .iter()
                .filter(|(_, v)| **v > 0)
                .map(|(t, v)| (t.clone(), *v))
                .collect(),
            recipes: Some(
                ctx.plan
                    .recipes
                    .iter()
                    .map(|(k, v)| (k.clone(), v.clone()))
                    .collect(),
            ),
            ..Default::default()
        }
    }

    fn key(&self, versions: &BTreeMap<String, u64>) -> Key {
        let mut key = Hasher::new("fg-view");
        key.field(&self.def.0);
        for (t, v) in versions {
            key.field(t.as_bytes()).field(&v.to_le_bytes());
        }
        if self.reads_system {
            // System tables have no versions: such a view never hits.
            key.field(new_call_id().as_bytes());
        }
        key.finish()
    }

    async fn previous(&self, ctx: &Ctx) -> Result<Option<Record>> {
        if !self.store {
            return Ok(None);
        }
        let Some(call) = ctx.sql.catalog().last_succeeded_call(&self.name).await? else {
            return Ok(None);
        };
        Ok(call
            .cursor
            .and_then(|c| serde_json::from_str::<Record>(&c).ok())
            .filter(|r| r.def == self.def.to_hex()))
    }

    /// The whole result: callers query one input batch (`run_streaming`) or one diff
    /// (`maintain`, `deleted_ids`); a full computation streams (`run_whole`).
    async fn query(&self, ctx: &Ctx, sql: &str, snap: &Snapshot) -> Result<Vec<RecordBatch>> {
        ctx.sql
            .query(sql, &Params::None, snap)
            .await?
            .try_collect()
            .await
            .map_err(Error::sql)
    }

    /// Query results → view rows: `_id` checked, system columns, positions and row hash.
    async fn finish_rows(
        &self,
        ctx: &Ctx,
        out: Vec<RecordBatch>,
        next: &mut u64,
    ) -> Result<Vec<RecordBatch>> {
        let mut rows = Vec::new();
        for b in out {
            if b.num_rows() == 0 {
                continue;
            }
            if b.column_by_name("_id").is_none() {
                return Err(Error::Sql(format!(
                    "view {} must select a unique _id",
                    self.name
                )));
            }
            let ids: Vec<String> = strings(&b, "_id")
                .into_iter()
                .map(|s| s.ok_or_else(|| Error::Sql(format!("view {}: _id is NULL", self.name))))
                .collect::<Result<_>>()?;
            let mut seen = HashSet::with_capacity(ids.len());
            for id in &ids {
                if !seen.insert(id.as_str()) {
                    return Err(Error::Sql(format!(
                        "view {}: duplicate _id {id:?}",
                        self.name
                    )));
                }
            }
            let carried = b.column_by_name(POS_CARRY).map(|_| {
                positions(
                    &RecordBatch::try_from_iter([(
                        "_pos",
                        b.column_by_name(POS_CARRY).unwrap().clone(),
                    )])
                    .expect("one column"),
                )
            });
            let pos: Vec<Vec<u64>> = match (self.positions, carried) {
                (Positions::Inherit, Some(p)) => p,
                (Positions::Ordered, _) => {
                    let p = (0..ids.len() as u64).map(|i| vec![*next + i]).collect();
                    *next += ids.len() as u64;
                    p
                }
                _ => {
                    let start = ctx
                        .sql
                        .catalog()
                        .reserve_positions(&self.name, ids.len() as i64)
                        .await? as u64;
                    (0..ids.len() as u64).map(|i| vec![start + i]).collect()
                }
            };
            let keep: Vec<usize> = (0..b.num_columns())
                .filter(|i| is_user_column(b.schema().field(*i).name()))
                .collect();
            let user = b.project(&keep).map_err(Error::storage)?;
            let mut hashed = user.columns().to_vec();
            // A row whose position moved is a changed row (numbered positions are new each run).
            if self.positions != Positions::Sequence {
                hashed.push(pos_array(pos.clone()));
            }
            let hashes = hash_row_values(&hashed, user.num_rows());
            let r = with_system_columns(
                SystemColumns {
                    ids,
                    positions: pos,
                    job: Some(ctx.job_id.clone()),
                    parents: None,
                    call: None,
                },
                &user,
            )?;
            rows.push(set_column(
                &r,
                HASH_COLUMN,
                key_array(hashes.iter().copied().map(Some)),
                Default::default(),
            )?);
        }
        Ok(rows)
    }

    async fn record(&self, ctx: &Ctx, versions: BTreeMap<String, u64>, rows: u64) -> Result<()> {
        if !self.store {
            return Ok(());
        }
        let written = match ctx.tables.latest(&self.name).await? {
            Some(ds) if RefTarget::of(&ds).is_none() => Some(ds.version().version),
            _ => None,
        };
        let cursor = serde_json::to_string(&Record {
            def: self.def.to_hex(),
            inputs: versions.clone(),
            written,
        })
        .map_err(Error::storage)?;
        ctx.control
            .record_call(CallRecord {
                id: new_call_id(),
                job_id: ctx.job_id.clone(),
                op: self.name.clone(),
                call_key: self.key(&versions),
                table: Some(self.name.clone()),
                status: CallStatus::Succeeded,
                rows_out: rows,
                result_blob: None,
                cursor: Some(cursor),
                base: None,
            })
            .await
    }

    /// Send the committed rows downstream in `_pos` order; batches holding a changed row are
    /// fresh (`None`: every row changed).
    async fn emit_committed(
        &self,
        ctx: &Ctx,
        out: &Option<Sender>,
        changed: Option<&HashSet<String>>,
    ) -> Result<u64> {
        let Some(ds) = ctx.tables.latest(&self.name).await? else {
            return Ok(0);
        };
        if RefTarget::of(&ds).is_some() {
            // Nothing in the graph reads a reference view: only its rows are counted.
            return ref_rows(&ds).await;
        }
        let mut n = 0u64;
        let mut s = ctx.sql.ordered(&ds).await?;
        while let Some(b) = s.next().await {
            let b = b.map_err(Error::sql)?;
            n += b.num_rows() as u64;
            if let Some(o) = out {
                let fresh = match changed {
                    None => true,
                    Some(c) => strings(&b, "_id")
                        .iter()
                        .any(|id| id.as_ref().is_some_and(|id| c.contains(id))),
                };
                o.send(Msg::rows(b, fresh)).await?;
            }
        }
        Ok(n)
    }

    fn progress(&self, ctx: &Ctx, rows_in: u64, done: u64, cached: u64) {
        ctx.control.progress(
            &ctx.job_id,
            &self.name,
            Progress {
                rows_in,
                done,
                cached,
                failed: 0,
                ..Default::default()
            },
        );
    }

    async fn run_whole(&self, ctx: &Arc<Ctx>, out: Option<Sender>) -> Result<()> {
        for t in &self.inputs {
            ctx.wait_done(t).await?;
        }
        let versions = self.input_versions(ctx).await?;
        self.compute(ctx, &out, versions, Emit::All).await
    }

    /// A followed view (`followed`): computed once every input it follows has settled, then
    /// again at each newer set of settled versions. Versions that settle while it computes
    /// are taken together by the next computation. Each one commits a whole version of the
    /// view.
    async fn run_followed(&self, ctx: &Arc<Ctx>, out: Option<Sender>) -> Result<()> {
        let mut settled = Vec::new();
        for t in &self.inputs {
            match self.followed.contains(t) {
                true => settled.push((t.clone(), ctx.settled(t)?)),
                false => ctx.wait_done(t).await?,
            }
        }
        let (mut emit, mut last) = (Emit::All, None);
        loop {
            ctx.check_cancelled()?;
            let mut versions = self.input_versions(ctx).await?;
            let mut ready = true;
            for (t, rx) in &mut settled {
                match *rx.borrow_and_update() {
                    Some(v) => {
                        versions.insert(t.clone(), v);
                    }
                    None => ready = false,
                }
            }
            if ready && last.as_ref() != Some(&versions) {
                self.compute(ctx, &out, versions.clone(), emit).await?;
                (emit, last) = (Emit::Changes, Some(versions));
            }
            let changed = futures::future::select_all(
                settled.iter_mut().map(|(_, rx)| Box::pin(rx.changed())),
            );
            tokio::select! {
                (r, _, _) = changed => r.map_err(|_| {
                    Error::Planning(format!("an input of view {} stopped settling", self.name))
                })?,
                _ = ctx.cancelled() => return Err(Error::Cancelled),
            }
        }
    }

    /// The view at `versions` of its inputs: a hit, an earlier result, references, a
    /// maintained or a full computation, committed and sent downstream as `emit` says.
    async fn compute(
        &self,
        ctx: &Arc<Ctx>,
        out: &Option<Sender>,
        versions: BTreeMap<String, u64>,
        emit: Emit,
    ) -> Result<()> {
        let key = self.key(&versions);
        let refresh = ctx.refresh(&self.name);
        // A hit only when the committed rows are this key's: the last call wrote them.
        if self.store
            && !refresh
            && let Some(prev) = ctx.sql.catalog().last_succeeded_call(&self.name).await?
            && prev.call_key == key.to_hex()
            && ctx.tables.latest(&self.name).await?.is_some()
        {
            if emit == Emit::All {
                let n = self.emit_committed(ctx, out, Some(&HashSet::new())).await?;
                self.progress(ctx, n, 0, n);
            }
            return Ok(());
        }
        let as_refs = match ctx.tables.latest(&self.name).await? {
            Some(ds) => RefTarget::of(&ds).is_some(),
            None => false,
        };
        // An earlier run with this key (its parameters switched back): its rows, no query.
        if !refresh && let Some(staged) = self.earlier(ctx, key).await? {
            let n = self.commit(ctx, out, &staged, as_refs, true, emit).await?;
            return self.record(ctx, versions, n).await;
        }
        let snap = self.snapshot(ctx, &versions);
        if let Some(shape) = &self.refs
            && let Some(n) = self.write_refs(ctx, shape, &versions).await?
        {
            self.progress(ctx, n, n, 0);
            return self.record(ctx, versions, n).await;
        }
        // References are recomputed in full, never maintained from diffs.
        let previous = if refresh || as_refs {
            None
        } else {
            self.previous(ctx).await?
        };
        if let Some(prev) = previous
            && let Some(changed) = self.maintain(ctx, &prev, &versions).await?
        {
            let n = self.emit_committed(ctx, out, Some(&changed)).await?;
            self.progress(
                ctx,
                changed.len() as u64,
                changed.len() as u64,
                n.saturating_sub(changed.len() as u64),
            );
            return self.record(ctx, versions, n).await;
        }

        // Full computation.
        let mut next = 0u64;
        let snap = Snapshot {
            driving: match (&self.shape, self.positions) {
                (ViewShape::RowLocal { arms, .. }, Positions::Inherit) => {
                    arms.first().and_then(|a| a.driving.clone())
                }
                _ => None,
            },
            ..snap
        };
        let mut result = ctx.sql.query(&self.sql, &Params::None, &snap).await?;
        let stager = Stager::new()?;
        let fed = async {
            while let Some(b) = result.next().await {
                let b = b.map_err(Error::sql)?;
                for r in self.finish_rows(ctx, vec![b], &mut next).await? {
                    stager.push(r).await;
                }
            }
            Ok(())
        }
        .await;
        let staged = stager.finish(fed).await?;
        if let Some(ds) = &staged.rows
            && let Some(id) = ctx.sql.duplicate_id(ds).await?
        {
            return Err(Error::Sql(format!(
                "view {}: duplicate _id {id:?}",
                self.name
            )));
        }
        if !self.store {
            let mut total = 0u64;
            if let Some(ds) = &staged.rows {
                let mut s = ds.scan().try_into_stream().await.map_err(Error::storage)?;
                while let Some(b) = s.next().await {
                    let b = b.map_err(Error::storage)?;
                    total += b.num_rows() as u64;
                    if let Some(o) = out {
                        o.send(Msg::rows(b, true)).await?;
                    }
                }
            }
            self.progress(ctx, total, total, 0);
            return Ok(());
        }
        let total = self.commit(ctx, out, &staged, as_refs, false, emit).await?;
        self.record(ctx, versions, total).await
    }

    /// The rows the run with `key` wrote, when it is a succeeded run of this view whose
    /// version is still stored: the view's own columns, committed again by this job.
    async fn earlier(&self, ctx: &Ctx, key: Key) -> Result<Option<Staged>> {
        if !self.store || self.reads_system {
            return Ok(None);
        }
        let Some(call) = ctx.control.find_call(key).await? else {
            return Ok(None);
        };
        let written = call
            .cursor
            .as_deref()
            .and_then(|c| serde_json::from_str::<Record>(c).ok())
            .and_then(|r| r.written);
        let (CallStatus::Succeeded, true, Some(version)) =
            (call.status, call.op == self.name, written)
        else {
            return Ok(None);
        };
        let Ok(old) = ctx.tables.at(&self.name, version).await else {
            return Ok(None);
        };
        if RefTarget::of(&old).is_some() {
            return Ok(None);
        }
        let columns: Vec<String> = old
            .schema()
            .fields
            .iter()
            .map(|f| f.name.clone())
            .filter(|n| {
                n == HASH_COLUMN || (!fg_tables::is_internal(n) && !self.computed.contains(n))
            })
            .collect();
        let mut scan = old.scan();
        scan.project(&columns).map_err(Error::storage)?;
        let mut batches = scan.try_into_stream().await.map_err(Error::storage)?;
        let job = Arc::new(arrow::array::StringArray::from(vec![ctx.job_id.as_str()]));
        let stager = Stager::new()?;
        let fed = async {
            while let Some(b) = batches.next().await {
                let b = b.map_err(Error::storage)?;
                let jobs = arrow::compute::take(
                    job.as_ref(),
                    &arrow::array::UInt32Array::from(vec![0u32; b.num_rows()]),
                    None,
                )
                .map_err(Error::storage)?;
                stager
                    .push(set_column(&b, "_job", jobs, Default::default())?)
                    .await;
            }
            Ok(())
        }
        .await;
        stager.finish(fed).await.map(Some)
    }

    /// Make the view hold exactly the staged rows and send them downstream as `emit` says.
    /// Returns the rows written; `hit`: they are an earlier result, not computed now.
    async fn commit(
        &self,
        ctx: &Arc<Ctx>,
        out: &Option<Sender>,
        staged: &Staged,
        as_refs: bool,
        hit: bool,
        emit: Emit,
    ) -> Result<u64> {
        let before = ctx.tables.latest(&self.name).await?.filter(|_| !as_refs);
        let sink = ctx.sink(&self.name);
        sink.flush().await?;
        let total = match &staged.rows {
            Some(ds) => {
                // Rows that replace references overwrite them (`Tables::prepare_replace`).
                let prepared = ctx.tables.prepare_replace(&self.name, ds).await?;
                let total = prepared.rows();
                sink.write(Write::Prepared(Box::new(prepared))).await?;
                total
            }
            None => {
                sink.write(Write::Delete("true".into())).await?;
                0
            }
        };
        sink.flush().await?;
        let diff = match (&before, ctx.tables.latest(&self.name).await?) {
            (Some(old), Some(new)) => {
                match diff_versions(old, &new, hash_row_values, DIFF_ROWS).await? {
                    Diff::Rows(d) => Some(d),
                    Diff::TooLarge => None,
                }
            }
            _ => None,
        };
        let n_changed = diff
            .as_ref()
            .map(|d| d.ids().count() as u64)
            .unwrap_or(total);
        match emit {
            Emit::All => {
                let changed = diff.map(|d| d.ids().cloned().collect::<HashSet<String>>());
                self.emit_committed(ctx, out, changed.as_ref()).await?;
            }
            Emit::Changes => self.emit_changes(ctx, out, before.as_ref(), diff).await?,
        }
        match hit {
            true => self.progress(ctx, total, 0, total),
            false => self.progress(ctx, total, n_changed, total.saturating_sub(n_changed)),
        }
        Ok(total)
    }

    /// Send what `diff` found between the view's version `before` and its latest one: the
    /// rows gone or changed, as `before` held them, as deletes, then the changed rows. Without
    /// a diff (none, or too large) every row of `before` goes and every row is sent again.
    async fn emit_changes(
        &self,
        ctx: &Ctx,
        out: &Option<Sender>,
        before: Option<&lance::Dataset>,
        diff: Option<VersionDiff>,
    ) -> Result<()> {
        let Some(o) = out else {
            return Ok(());
        };
        let Some(diff) = diff else {
            if let Some(old) = before {
                let mut s = old.scan().try_into_stream().await.map_err(Error::storage)?;
                while let Some(b) = s.try_next().await.map_err(Error::storage)? {
                    o.send(Msg::deleted_rows(b)).await?;
                }
            }
            self.emit_committed(ctx, out, None).await?;
            return Ok(());
        };
        let in_list = |chunk: &[String]| {
            let list: Vec<String> = chunk.iter().map(|i| quote(i)).collect();
            format!("_id IN ({})", list.join(","))
        };
        if let Some(old) = before {
            let gone: Vec<String> = diff.ids().cloned().collect();
            for chunk in gone.chunks(1000) {
                let filter = in_list(chunk);
                for b in ctx
                    .tables
                    .scan(old, None, Some(&filter), ctx.config.batch_rows)
                    .await?
                {
                    o.send(Msg::deleted_rows(b)).await?;
                }
            }
        }
        if let Some(new) = ctx.tables.latest(&self.name).await? {
            for chunk in diff.changed.chunks(1000) {
                let filter = in_list(chunk);
                for b in ctx
                    .tables
                    .scan(&new, None, Some(&filter), ctx.config.batch_rows)
                    .await?
                {
                    o.send(Msg::rows(b, true)).await?;
                }
            }
        }
        Ok(())
    }

    /// Keep the view as references into its input when the rows it selects form runs of at
    /// least `MIN_RUN_ROWS` on average; `None` when it must be materialized.
    async fn write_refs(
        &self,
        ctx: &Arc<Ctx>,
        shape: &RefShape,
        versions: &BTreeMap<String, u64>,
    ) -> Result<Option<u64>> {
        let Some(&version) = versions.get(&shape.table).filter(|v| **v > 0) else {
            return Ok(None);
        };
        let input = ctx.tables.at(&shape.table, version).await?;
        if RefTarget::of(&input).is_some() {
            return Ok(None);
        }
        let columns: Vec<(String, String)> = match &shape.columns {
            Some(c) => c.clone(),
            None => input
                .schema()
                .fields
                .iter()
                .filter(|f| is_user_column(&f.name) && !fg_tables::is_internal(&f.name))
                .map(|f| (f.name.clone(), f.name.clone()))
                .collect(),
        };
        // Computed cells read as NULL under another recipe: those columns are materialized.
        if columns.iter().any(|(c, _)| {
            input.schema().field(c).is_none()
                || input.schema().field(&internal_recipe_column(c)).is_some()
        }) {
            return Ok(None);
        }
        let mut runs = RunBuilder::new(input.clone());
        let mut addrs = ctx
            .sql
            .addresses(&shape.table, version, shape.filter.as_deref())
            .await?;
        while let Some(b) = addrs.next().await {
            let b = b.map_err(Error::sql)?;
            let a = b.column(0).as_primitive::<arrow::datatypes::UInt64Type>();
            for addr in a.values() {
                runs.push(*addr).await?;
            }
            if runs.runs() > 1024 && runs.runs() as u64 * MIN_RUN_ROWS > 2 * runs.rows() {
                return Ok(None);
            }
        }
        if runs.runs() > 0 && runs.rows() / (runs.runs() as u64) < MIN_RUN_ROWS {
            return Ok(None);
        }
        let rows = runs.rows();
        let target = RefTarget {
            table: shape.table.clone(),
            version,
            columns,
            job: ctx.job_id.clone(),
        };
        // Through the commit sink, fenced like every write: a stale lease writes no refs.
        let sink = ctx.sink(&self.name);
        sink.flush().await?;
        sink.write(Write::Refs {
            runs: runs.finish()?,
            target,
        })
        .await?;
        sink.flush().await?;
        Ok(Some(rows))
    }

    /// Bring a stored view up to date from the diffs of its inputs since the last run.
    /// Returns the `_id`s of view rows that changed, or `None` when the query cannot be
    /// maintained this way (then it is recomputed).
    async fn maintain(
        &self,
        ctx: &Arc<Ctx>,
        prev: &Record,
        versions: &BTreeMap<String, u64>,
    ) -> Result<Option<HashSet<String>>> {
        let ViewShape::RowLocal {
            arms,
            union: false,
            monotone: true,
        } = &self.shape
        else {
            return Ok(None);
        };
        if self.reads_system
            || ctx.tables.latest(&self.name).await?.is_none()
            || self.inputs.iter().any(|t| !prev.inputs.contains_key(t))
        {
            return Ok(None);
        }
        let driving = arms.first().and_then(|a| a.driving.clone());
        let new_snap = Snapshot {
            driving: driving.clone(),
            ..self.snapshot(ctx, versions)
        };
        let old_snap = self.snapshot(ctx, &prev.inputs);
        let sink = ctx.sink(&self.name);
        let mut produced: HashSet<String> = HashSet::new();
        let mut before: HashSet<String> = HashSet::new();
        let mut next = 0u64;
        for t in &self.inputs {
            let (old_v, new_v) = (prev.inputs[t], versions[t]);
            if old_v == new_v {
                continue;
            }
            if old_v == 0 || new_v == 0 {
                return Ok(None);
            }
            let (Ok(old), Ok(new)) = (ctx.tables.at(t, old_v).await, ctx.tables.at(t, new_v).await)
            else {
                return Ok(None);
            };
            let diff = match diff_versions(&old, &new, hash_row_values, DIFF_ROWS).await? {
                Diff::Rows(d) if d.is_empty() => continue,
                Diff::Rows(d) => d,
                Diff::TooLarge => return Ok(None),
            };
            let ids: Vec<String> = diff.ids().cloned().collect();
            let mut snap = new_snap.clone();
            snap.only.insert(t.clone(), ids.clone());
            // The snapshots pin the inputs, so rows written here change neither query.
            let mut out = ctx.sql.query(&self.sql, &Params::None, &snap).await?;
            while let Some(b) = out.try_next().await.map_err(Error::sql)? {
                for r in self.finish_rows(ctx, vec![b], &mut next).await? {
                    produced.extend(strings(&r, "_id").into_iter().flatten());
                    sink.write(Write::Sync(r)).await?;
                }
            }
            let mut snap = old_snap.clone();
            snap.only.insert(t.clone(), ids);
            let mut out = ctx.sql.query(&self.sql, &Params::None, &snap).await?;
            while let Some(b) = out.try_next().await.map_err(Error::sql)? {
                before.extend(strings(&b, "_id").into_iter().flatten());
            }
        }
        let gone: Vec<String> = before.difference(&produced).cloned().collect();
        for chunk in gone.chunks(1000) {
            let list: Vec<String> = chunk.iter().map(|i| quote(i)).collect();
            sink.write(Write::Delete(format!("_id IN ({})", list.join(", "))))
                .await?;
        }
        sink.flush().await?;
        produced.extend(gone);
        Ok(Some(produced))
    }

    async fn run_streaming(
        &self,
        ctx: &Arc<Ctx>,
        edges: Vec<(String, Receiver)>,
        out: Option<Sender>,
    ) -> Result<()> {
        let arms = self.arms();
        let streamed: HashSet<&str> = edges.iter().map(|(t, _)| t.as_str()).collect();
        let mut fixed: BTreeMap<String, u64> = ctx
            .plan
            .fixed
            .iter()
            .map(|(t, v)| (t.clone(), *v))
            .collect();
        // A lookup whose columns this job computes is read once they are.
        for t in self
            .inputs
            .iter()
            .filter(|t| !streamed.contains(t.as_str()))
        {
            if let Some(v) = fixed.get_mut(t) {
                ctx.wait_done(t).await?;
                *v = ctx.finished_version(t).unwrap_or(*v);
            }
        }
        let base = self.snapshot(ctx, &fixed);
        let changed_def = !self.store
            || ctx.refresh(&self.name)
            || self.previous(ctx).await?.is_none()
            || ctx.tables.latest(&self.name).await?.is_none();
        let sink = self.store.then(|| ctx.sink(&self.name));
        let mut next = 0u64;
        // Progress counts input rows of streamed arms and output rows of fixed ones.
        let (mut rows_in, mut done, mut total) = (0u64, 0u64, 0u64);

        // Arms over fixed inputs only run once.
        for arm in arms.iter().filter(|a| a.stream.is_none()) {
            let snap = Snapshot {
                driving: arm.driving.clone(),
                ..base.clone()
            };
            let out_rows = self.query(ctx, &arm.sql, &snap).await?;
            for r in self.finish_rows(ctx, out_rows, &mut next).await? {
                total += r.num_rows() as u64;
                rows_in += r.num_rows() as u64;
                if changed_def {
                    done += r.num_rows() as u64;
                }
                if let Some(s) = &sink
                    && changed_def
                {
                    s.write(Write::Sync(r.clone())).await?;
                }
                if let Some(o) = &out {
                    o.send(Msg::rows(r, changed_def)).await?;
                }
            }
        }

        let streams = edges.into_iter().map(|(name, rx)| {
            futures::stream::unfold((name, rx), |(name, mut rx)| async move {
                match rx.recv().await {
                    Ok(Some(m)) => Some((Ok((name.clone(), m)), (name, rx))),
                    Ok(None) => None,
                    Err(e) => Some((Err(e), (name, rx))),
                }
            })
            .boxed()
        });
        let mut merged = futures::stream::select_all(streams);
        while let Some(item) = merged.next().await {
            let (input, msg) = item?;
            ctx.check_cancelled()?;
            if msg.kind.is_deleted() {
                let ids = self
                    .deleted_ids(ctx, &arms, &base, &input, &msg.batch)
                    .await?;
                let quoted: Vec<String> = ids.iter().map(|s| quote(s)).collect();
                if let Some(s) = &sink {
                    for chunk in quoted.chunks(1000) {
                        s.write(Write::Delete(format!("_id IN ({})", chunk.join(", "))))
                            .await?;
                    }
                }
                if let Some(o) = &out
                    && !ids.is_empty()
                {
                    o.send(Msg::deleted(ids)).await?;
                }
                continue;
            }
            rows_in += msg.batch.num_rows() as u64;
            if msg.kind.is_fresh() || changed_def {
                done += msg.batch.num_rows() as u64;
            }
            for arm in arms
                .iter()
                .filter(|a| a.stream.as_deref() == Some(input.as_str()))
            {
                for p in &arm.parents {
                    if ctx.has_sink(p) {
                        ctx.sink(p).flush().await?;
                    }
                }
                let mut snap = Snapshot {
                    driving: Some(input.clone()),
                    ..base.clone()
                };
                for p in &arm.parents {
                    snap.versions.remove(p);
                }
                snap.memory.insert(input.clone(), vec![msg.batch.clone()]);
                let out_rows = self.query(ctx, &arm.sql, &snap).await?;
                let fresh = msg.kind.is_fresh() || changed_def;
                for r in self.finish_rows(ctx, out_rows, &mut next).await? {
                    total += r.num_rows() as u64;
                    let (written, kept) = match &sink {
                        Some(_) if !fresh => {
                            let (changed, kept) = self.against_committed(ctx, &r).await?;
                            done += changed.num_rows() as u64;
                            (changed, Some(kept))
                        }
                        _ => (r, None),
                    };
                    if let Some(s) = &sink
                        && written.num_rows() > 0
                    {
                        s.write(Write::Sync(written.clone())).await?;
                    }
                    if let Some(o) = &out {
                        if written.num_rows() > 0 {
                            o.send(Msg::rows(written, fresh || sink.is_some())).await?;
                        }
                        if let Some(kept) = kept.filter(|k| k.num_rows() > 0) {
                            o.send(Msg::rows(kept, false)).await?;
                        }
                    }
                }
            }
        }
        if let Some(s) = &sink {
            s.flush().await?;
            self.reconcile(ctx).await?;
        }
        self.progress(ctx, rows_in, done, rows_in - done);
        let versions = self.input_versions(ctx).await?;
        self.record(ctx, versions, total).await
    }

    /// `_id`s of the view rows that came from rows deleted from `input`. With the deleted
    /// rows in full, each arm over `input` runs over them; with only their `_id`s, a view
    /// row with the same `_id` goes.
    async fn deleted_ids(
        &self,
        ctx: &Ctx,
        arms: &[Arm],
        base: &Snapshot,
        input: &str,
        batch: &RecordBatch,
    ) -> Result<Vec<String>> {
        if batch.num_columns() == 1 {
            return Ok(strings(batch, "_id").into_iter().flatten().collect());
        }
        let mut ids = Vec::new();
        for arm in arms.iter().filter(|a| a.stream.as_deref() == Some(input)) {
            let mut snap = Snapshot {
                driving: Some(input.to_string()),
                ..base.clone()
            };
            for p in &arm.parents {
                snap.versions.remove(p);
            }
            snap.memory.insert(input.to_string(), vec![batch.clone()]);
            for b in self.query(ctx, &arm.sql, &snap).await? {
                ids.extend(strings(&b, "_id").into_iter().flatten());
            }
        }
        Ok(ids)
    }

    /// Rows a replayed batch produced, split against the view's committed rows: those it
    /// does not hold as they are (edited or added since the view last read its input), and
    /// the committed rows of the others (with the view's own computed columns and their
    /// keys), so downstream columns probe their stored cells.
    async fn against_committed(
        &self,
        ctx: &Ctx,
        rows: &RecordBatch,
    ) -> Result<(RecordBatch, RecordBatch)> {
        let ids: Vec<Option<String>> = strings(rows, "_id");
        let Some(ds) = ctx.tables.latest(&self.name).await? else {
            return Ok((rows.clone(), rows.slice(0, 0)));
        };
        let quoted: Vec<String> = ids.iter().flatten().map(|i| quote(i)).collect();
        let found = ctx
            .tables
            .scan(
                &ds,
                None,
                Some(&format!("_id IN ({})", quoted.join(", "))),
                ctx.config.batch_rows,
            )
            .await?;
        if found.is_empty() {
            return Ok((rows.clone(), rows.slice(0, 0)));
        }
        let all = concat_batches(&found[0].schema(), &found).map_err(Error::storage)?;
        let hash = |b: &RecordBatch, i: usize| {
            b.column_by_name(HASH_COLUMN)
                .map(|c| c.as_fixed_size_binary().value(i).to_vec())
        };
        let (all_pos, rows_pos) = (positions(&all), positions(rows));
        let at: HashMap<String, usize> = strings(&all, "_id")
            .into_iter()
            .enumerate()
            .filter_map(|(i, id)| id.map(|id| (id, i)))
            .collect();
        let (mut changed, mut kept, mut committed) = (vec![], vec![], vec![]);
        for (i, id) in ids.iter().enumerate() {
            match id.as_ref().and_then(|id| at.get(id)) {
                Some(&j) if hash(&all, j) == hash(rows, i) && all_pos[j] == rows_pos[i] => {
                    kept.push(i as u32);
                    committed.push(j as u32);
                }
                _ => changed.push(i as u32),
            }
        }
        let has_columns = all
            .schema()
            .fields()
            .iter()
            .any(|f| f.name().starts_with("__fg_key_"));
        let kept = match has_columns {
            true => crate::util::take_rows(&all, &committed)?,
            false => crate::util::take_rows(rows, &kept)?,
        };
        Ok((crate::util::take_rows(rows, &changed)?, kept))
    }

    /// After a streaming run: drop view rows whose source rows are gone, and reject duplicate
    /// `_id`s, by comparing the view with its query over the inputs as they are now.
    async fn reconcile(&self, ctx: &Arc<Ctx>) -> Result<()> {
        let snap = self.snapshot(ctx, &self.input_versions(ctx).await?);
        let counts = self
            .query(
                ctx,
                &format!("SELECT count(*) AS n FROM ({}) AS __fg_q", self.sql),
                &snap,
            )
            .await?;
        let d = counts
            .first()
            .ok_or_else(|| Error::Sql("count query returned nothing".into()))?
            .column(0)
            .as_primitive::<arrow::datatypes::Int64Type>()
            .value(0);
        // Grouped, not `count(DISTINCT)`: the aggregate spills instead of holding every `_id`.
        let dup: Vec<RecordBatch> = ctx
            .sql
            .query(
                &format!(
                    "SELECT _id FROM ({}) AS __fg_q GROUP BY _id HAVING count(*) > 1 LIMIT 1",
                    self.sql
                ),
                &Params::None,
                &snap,
            )
            .await?
            .try_collect()
            .await
            .map_err(Error::sql)?;
        if let Some(id) = dup.iter().flat_map(|b| strings(b, "_id")).flatten().next() {
            return Err(Error::Sql(format!(
                "view {}: duplicate _id {id:?}",
                self.name
            )));
        }
        let have = match ctx.tables.latest(&self.name).await? {
            Some(ds) => ds.count_rows(None).await.map_err(Error::storage)? as i64,
            None => 0,
        };
        if have <= d {
            return Ok(());
        }
        let stale = self
            .query(
                ctx,
                &format!(
                    "SELECT _id FROM {} WHERE _id NOT IN (SELECT _id FROM ({}) AS __fg_q)",
                    quote_ident(&self.name),
                    self.sql
                ),
                &snap,
            )
            .await?;
        let ids: Vec<String> = stale
            .iter()
            .flat_map(|b| strings(b, "_id"))
            .flatten()
            .collect();
        let sink = ctx.sink(&self.name);
        for chunk in ids.chunks(1000) {
            let list: Vec<String> = chunk.iter().map(|i| quote(i)).collect();
            sink.write(Write::Delete(format!("_id IN ({})", list.join(", "))))
                .await?;
        }
        sink.flush().await
    }
}

/// Rows written to a scratch directory as they come, so a whole result is never held in
/// memory: checked there, then committed or sent on.
struct Stager {
    tx: tokio::sync::mpsc::Sender<RecordBatch>,
    writer: tokio::task::JoinHandle<Result<Option<lance::Dataset>>>,
    dir: tempfile::TempDir,
}

/// Staged rows (`None`: there were none); the directory goes when this drops.
struct Staged {
    rows: Option<lance::Dataset>,
    _dir: tempfile::TempDir,
}

impl Stager {
    fn new() -> Result<Stager> {
        let dir = tempfile::tempdir().map_err(Error::storage)?;
        let uri = dir.path().join("rows.lance").to_string_lossy().into_owned();
        let (tx, rx) = tokio::sync::mpsc::channel(2);
        let rows =
            futures::stream::unfold(rx, |mut rx| async move { rx.recv().await.map(|b| (b, rx)) });
        let writer = tokio::spawn(fg_tables::Tables::stage(uri, Box::pin(rows)));
        Ok(Stager { tx, writer, dir })
    }

    /// A writer that failed takes no more rows; `finish` returns why.
    async fn push(&self, rows: RecordBatch) {
        let _ = self.tx.send(rows).await;
    }

    /// Waits for the writer even when feeding it failed (`fed`), so nothing writes into the
    /// directory once it is removed.
    async fn finish(self, fed: Result<()>) -> Result<Staged> {
        drop(self.tx);
        let rows = self
            .writer
            .await
            .map_err(|e| Error::Storage(format!("staging a view's rows: {e}")));
        fed?;
        let rows = rows??;
        Ok(Staged {
            rows,
            _dir: self.dir,
        })
    }
}

fn quote_ident(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// Rows of a reference view version: the sum of its runs.
async fn ref_rows(ds: &lance::Dataset) -> Result<u64> {
    let mut n = 0;
    let mut s = ds
        .scan()
        .try_into_stream()
        .await
        .map_err(|e| Error::Storage(e.to_string()))?;
    while let Some(b) = s
        .try_next()
        .await
        .map_err(|e| Error::Storage(e.to_string()))?
    {
        if let Some(r) = b.column_by_name("rows") {
            n += r
                .as_primitive::<arrow::datatypes::UInt64Type>()
                .values()
                .iter()
                .sum::<u64>();
        }
    }
    Ok(n)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn records_round_trip() {
        let r = Record {
            def: "d".into(),
            inputs: [("t".to_string(), 3)].into_iter().collect(),
            written: Some(4),
        };
        let back: Record = serde_json::from_str(&serde_json::to_string(&r).unwrap()).unwrap();
        assert_eq!(back.inputs["t"], 3);
    }
}
