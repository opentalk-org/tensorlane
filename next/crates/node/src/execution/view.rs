//! A SQL node (`p.view`, design §3.7): row-local views stream, set-based ones compute at the end.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use arrow::array::{Array, AsArray, RecordBatch, StringArray};
use arrow::datatypes::SchemaRef;
use async_trait::async_trait;
use datafusion::datasource::{MemTable, TableProvider};
use fg_core::{Error, Hasher, Key, Result, StoredKey, new_call_id};
use fg_graph::streaming::LiveLog;
use fg_graph::{GraphIndex, Identities, Inputs, ViewFacts};
use fg_protocol::{
    CallRecord, CallStatus, JobPlan, NodeKind, NodeSpec, Params, Part, PartKind, PosRange, Shape,
    VersionRef,
};
use fg_store::cache::keys::hash_row_values;
use fg_store::sql::classify::{Arm, ViewShape, classify_with, reads_unversioned};
use fg_store::sql::refs::{RefShape, ref_shape};
use fg_store::sql::{
    external::parse_external, external::resolve, rewrite::bind_params, rewrite::normalized_sql,
    rewrite::referenced_tables,
};
use fg_store::tables::columns::{
    KEY_COLUMN, SystemColumns, internal_recipe_column, is_internal, key_array, key_at, key_type,
    pos_array, system_fields, with_system_columns,
};
use fg_store::tables::read::{self, Changes, Order};
use fg_store::tables::refs::{RefTarget, RunBuilder, write_refs};
use futures::TryStreamExt;
use parking_lot::Mutex;

use crate::execution::edge::{Kind, Msg, MsgExt};
use crate::execution::stage::{
    Outlets, Produced, StageSpec, Unit, UnitKind, Variant, new_part, output_schema, report_errors,
};
use crate::execution::util::{
    is_user_column, pos_after, positions, quote, set_column, strings, take_rows, unify,
};
use crate::execution::worker::RowError;
use crate::execution::{follow::FollowedView, follow::Settles, publish::PartBody, runtime::Ctx};

const INPUT: &str = "__fg_input";
const MIN_RUN_ROWS: u64 = 4096;

type Rows = (SchemaRef, Vec<RecordBatch>);

pub struct ViewOp {
    node_id: String,
    name: String,
    sql: String,
    identity_key: Key,
    store: bool,
    shape: ViewShape,
    refs: Option<RefShape>,
    inputs: Vec<String>,
    live: BTreeSet<String>,
    set_based: bool,
    logs: BTreeMap<String, Arc<LiveLog>>,
    parents: Option<Mutex<ParentIndex>>,
    follow: Option<tokio::sync::Mutex<FollowedView>>,
    next_pos: AtomicU64,
    rows_out: AtomicU64,
    out: Option<Outlets>,
    // plan gap: the settle markers `take` marks for `follow`.
    settles: Option<Settles>,
    /// Leased fixed Lance datasets (streamed lazily via `TableProvider` instead of `MemTable`).
    fixed_ds: tokio::sync::OnceCell<BTreeMap<String, Arc<lance::Dataset>>>,
    /// Fallback in-memory fixed tables (externals / non-leased SQL inputs).
    fixed: tokio::sync::OnceCell<BTreeMap<String, Rows>>,
    /// Query output schema observed from DataFusion (used when a stored view computes 0 rows).
    inferred_schema: Mutex<Option<SchemaRef>>,
    /// Seen `_id`s across streamed batches for row-local views that may repeat `_id`s.
    seen_ids: Mutex<HashSet<String>>,
    /// Last non-empty schema seen per live log table (used if all rows are later deleted).
    log_schemas: Mutex<HashMap<String, SchemaRef>>,
    // plan gap: `finish` takes no ctx: the job id for `_job`.
    job: String,
}

#[derive(Default)]
struct ParentIndex {
    parent_table: String,
    parents: HashMap<String, RecordBatch>,
    waiting: HashMap<String, Vec<RecordBatch>>,
    with_children: HashSet<String>,
    /// Parents whose `ParentEnded` arrived before the parent row arrived on the parent edge.
    ended_early: HashSet<String>,
    left: bool,
}

fn concat(rows: &[RecordBatch]) -> Result<Option<RecordBatch>> {
    let Some(first) = rows.first() else {
        return Ok(None);
    };
    arrow::compute::concat_batches(&first.schema(), rows)
        .map(Some)
        .map_err(Error::storage)
}

fn ids_of(b: &RecordBatch) -> Option<&StringArray> {
    b.column_by_name("_id")?
        .as_any()
        .downcast_ref::<StringArray>()
}

impl ParentIndex {
    fn new(parent_table: String, left: bool) -> ParentIndex {
        ParentIndex {
            parent_table,
            left,
            ..ParentIndex::default()
        }
    }

    fn add_parents(
        &mut self,
        rows: &RecordBatch,
    ) -> Result<(Vec<(RecordBatch, RecordBatch)>, Option<RecordBatch>)> {
        let mut pairs = Vec::new();
        let mut childless = Vec::new();
        for (i, id) in strings(rows, "_id").into_iter().enumerate() {
            let Some(id) = id else { continue };
            let row = rows.slice(i, 1);
            let ready = self.waiting.remove(&id).unwrap_or_default();
            let ended = self.ended_early.remove(&id);
            if !ready.is_empty() {
                if let Some(children) = concat(&ready)? {
                    pairs.push((children, row.clone()));
                }
                if !ended {
                    self.with_children.insert(id.clone());
                    self.parents.insert(id, row);
                }
            } else if ended {
                if self.left {
                    childless.push(row);
                }
            } else {
                self.parents.insert(id, row);
            }
        }
        Ok((pairs, concat(&childless)?))
    }

    fn children(&mut self, rows: &RecordBatch) -> Result<Option<(RecordBatch, RecordBatch)>> {
        let mut joinable = Vec::new();
        let mut parent_rows = Vec::new();
        let mut taken = HashSet::new();
        for (i, p) in strings(rows, "_parent").into_iter().enumerate() {
            let Some(p) = p else { continue };
            let Some(row) = self.parents.get(&p) else {
                self.waiting.entry(p).or_default().push(rows.slice(i, 1));
                continue;
            };
            joinable.push(i as u32);
            if taken.insert(p.clone()) {
                parent_rows.push(row.clone());
            }
            self.with_children.insert(p);
        }
        let Some(parents) = concat(&parent_rows)? else {
            return Ok(None);
        };
        Ok(Some((take_rows(rows, &joinable)?, parents)))
    }

    /// Under a LEFT JOIN the childless parents go out with NULL child columns (UA057, US070).
    fn ended(&mut self, parent_ids: &StringArray) -> Option<RecordBatch> {
        let mut out = Vec::new();
        for id in parent_ids.iter().flatten() {
            if let Some(row) = self.parents.remove(id) {
                self.waiting.remove(id);
                if !self.with_children.remove(id) && self.left {
                    out.push(row);
                }
            } else {
                self.ended_early.insert(id.to_string());
            }
        }
        concat(&out).ok().flatten()
    }

    fn delete(&mut self, ids: &StringArray) {
        for id in ids.iter().flatten() {
            self.waiting.remove(id);
            self.parents.remove(id);
            self.with_children.remove(id);
            self.ended_early.remove(id);
        }
    }
}

fn arms_of(shape: &ViewShape) -> &[Arm] {
    match shape {
        ViewShape::RowLocal { arms, .. } => arms,
        ViewShape::SetBased { .. } => &[],
    }
}

/// Sets (`Some`) or takes (`None`) the batch's `__fg_input`.
fn tagged(batch: &RecordBatch, input: Option<&str>) -> Result<(String, RecordBatch)> {
    let mut meta = batch.schema().metadata().clone();
    let old = match input {
        Some(t) => meta.insert(INPUT.into(), t.into()),
        None => meta.remove(INPUT),
    };
    let schema = Arc::new(batch.schema().as_ref().clone().with_metadata(meta));
    let b = crate::execution::util::replace_schema(batch.clone(), schema)?;
    Ok((old.unwrap_or_default(), b))
}

impl ViewOp {
    // plan gap: `classify_with` (live inputs known) as today; `classify` counts every table as live.
    pub fn new(
        ctx: &Ctx,
        spec: &StageSpec,
        index: &GraphIndex<'_>,
        out: Outlets,
    ) -> Result<ViewOp> {
        let node = index.try_node(&spec.node)?;
        let (sql, _, _) = Self::bound_sql(node)?;
        let NodeKind::View { store, inputs, .. } = &node.kind else {
            unreachable!("bound_sql checked")
        };
        let name = index.table_of(&node.id).unwrap_or(&node.id).to_string();
        let bad = |e: Error| Error::Planning(format!("view {name}: {}", e.text()));
        let stmt = fg_store::sql::parse(&sql).map_err(bad)?;
        let plan = &ctx.plan;
        let live = Self::live_inputs(index, plan, inputs);
        let lookup_ok = |t: &str| plan.live_tables.contains(t) && !plan.follow;
        let shape = classify_with(&stmt, &live, &|a, b| index.derives_from(a, b), &lookup_ok)
            .map_err(bad)?;
        let mut set_based = shape.is_set_based() || inputs.iter().any(|t| plan.cap(t).is_some());
        let mut parents = None;
        for a in arms_of(&shape) {
            let (children, parent, left) = match (&a.parent_join, &a.stream, a.parents.first()) {
                (Some(pj), _, _) => (&pj.children, &pj.parent, true),
                (None, Some(s), Some(p)) if live.contains(p) => (s, p, false),
                _ => continue,
            };
            let expands =
                |p: &String| matches!(index.shape(p), Some(Shape::Expand | Shape::ExpandStream));
            let one_to_n = live.contains(parent)
                && index
                    .producers(children)
                    .iter()
                    .any(|p| plan.listed.contains(p) && expands(p));
            set_based |= left && !one_to_n;
            if one_to_n && parents.is_none() {
                // plan gap: one `_parent` index per view: the first arm's join.
                parents = Some(Mutex::new(ParentIndex::new(parent.clone(), left)));
            }
        }
        let logged: Vec<String> = live.iter().filter(|_| set_based).cloned().collect();
        let logs = logged
            .iter()
            .map(|t| (t.clone(), Arc::new(LiveLog::new(t, &ctx.memory))))
            .collect();
        let settles =
            (plan.follow && !logged.is_empty()).then(|| Settles::new(ctx.generation, &logged));
        let follow = settles
            .as_ref()
            .map(|s| FollowedView::new(&name, s, &logged))
            .transpose()?;
        let read_in_graph = index
            .spec
            .nodes
            .iter()
            .any(|n| n.id != node.id && index.inputs(&n.id).iter().any(|i| i.table == name));
        let indexed = index
            .spec
            .tables
            .iter()
            .any(|t| t.name == name && !t.index.is_empty());
        let refs = match (
            &shape,
            *store
                && live.is_empty()
                && !plan.follow
                && !read_in_graph
                && !indexed
                && inputs.len() == 1
                && plan.cap(&inputs[0]).is_none(),
        ) {
            (
                ViewShape::RowLocal {
                    arms, union: false, ..
                },
                true,
            ) if arms.len() == 1 && arms[0].parents.is_empty() => ref_shape(&stmt).filter(|r| {
                r.table == inputs[0]
                    && !r.table.starts_with("fg.")
                    && parse_external(&r.table).is_none()
            }),
            _ => None,
        };
        let identity_key = match ctx.plan.view_keys.get(&node.id) {
            Some(k) => *k,
            None => view_identity(ctx, &node.id)?,
        };
        Ok(ViewOp {
            node_id: node.id.clone(),
            name,
            sql,
            identity_key,
            store: *store,
            shape,
            refs,
            inputs: inputs.clone(),
            live,
            set_based,
            logs,
            parents,
            follow: follow.map(tokio::sync::Mutex::new),
            next_pos: AtomicU64::new(0),
            rows_out: AtomicU64::new(0),
            out: Some(out),
            settles,
            fixed_ds: tokio::sync::OnceCell::new(),
            fixed: tokio::sync::OnceCell::new(),
            inferred_schema: Mutex::new(None),
            seen_ids: Mutex::new(HashSet::new()),
            log_schemas: Mutex::new(HashMap::new()),
            job: ctx.job.clone(),
        })
    }

    fn out(&self) -> Result<&Outlets> {
        self.out
            .as_ref()
            .ok_or_else(|| Error::Planning(format!("view {} has ended", self.name)))
    }

    fn arms(&self) -> &[Arm] {
        arms_of(&self.shape)
    }

    fn inherits(&self) -> bool {
        matches!(&self.shape, ViewShape::RowLocal { union: false, .. }) && !self.set_based
    }

    fn parent_table(&self) -> Option<String> {
        self.parents.as_ref().map(|p| p.lock().parent_table.clone())
    }

    /// The `_parent` join over `children` and `parents`; no children: NULL child columns (leased schema).
    async fn join(
        &self,
        ctx: &Ctx,
        children: Option<RecordBatch>,
        parents: RecordBatch,
    ) -> Result<Option<RecordBatch>> {
        let child_table = self
            .arms()
            .iter()
            .find_map(|a| a.stream.clone())
            .unwrap_or_default();
        let child = match &children {
            Some(c) => (c.schema(), vec![c.clone()]),
            None => (output_schema(ctx, &child_table)?, Vec::new()),
        };
        let parent = (parents.schema(), vec![parents.clone()]);
        let given = BTreeMap::from([
            (child_table.clone(), child),
            (self.parent_table().unwrap_or_default(), parent),
        ]);
        let Some(r) = self.run_arms(ctx, &child_table, given).await? else {
            return Ok(None);
        };
        self.finish(ctx, r, Some(children.as_ref().unwrap_or(&parents)), None)
            .map(Some)
    }

    fn bound_sql(node: &NodeSpec) -> Result<(String, bool, Vec<String>)> {
        let NodeKind::View { sql, params, .. } = &node.kind else {
            return Err(Error::Planning(format!("{} is not a view", node.id)));
        };
        let bad = |e: Error| Error::Planning(format!("view {}: {}", node.id, e.text()));
        let mut stmt = fg_store::sql::parse(sql).map_err(bad)?;
        if !params.is_empty() {
            bind_params(&mut stmt, &Params::Named(params.clone())).map_err(bad)?;
        }
        Ok((
            stmt.to_string(),
            reads_unversioned(&stmt),
            referenced_tables(&stmt),
        ))
    }

    fn live_inputs(index: &GraphIndex<'_>, plan: &JobPlan, inputs: &[String]) -> BTreeSet<String> {
        let live = |t: &String| {
            plan.live_tables.contains(t)
                || (plan.follow && fg_graph::APPENDED_TABLES.contains(&t.as_str()))
                || index.producers(t).iter().any(|p| plan.listed.contains(p))
                || index
                    .table(t)
                    .is_ok_and(|s| s.columns.iter().any(|c| plan.listed.contains(&c.node)))
        };
        inputs.iter().filter(|t| live(t)).cloned().collect()
    }

    async fn check_externals(&self, _ctx: &Ctx) -> Result<()> {
        let access = fg_store::auth::registry::Access::Local;
        for t in self.inputs.iter().filter_map(|n| parse_external(n)) {
            resolve(&t, None, &access, &[]).await?;
        }
        Ok(())
    }

    async fn fixed_datasets(&self, ctx: &Ctx) -> Result<&BTreeMap<String, Arc<lance::Dataset>>> {
        let open_all = || async {
            self.check_externals(ctx).await?;
            let parent = self.parent_table();
            let mut out = BTreeMap::new();
            for t in &self.inputs {
                let streamed = self.arms().iter().any(|a| a.stream.as_ref() == Some(t));
                if self.logs.contains_key(t) || streamed || parent.as_ref() == Some(t) {
                    continue;
                }
                if ctx
                    .lease
                    .inputs
                    .get(t)
                    .is_some_and(|h| h.version > 0 && h.rows.is_none())
                {
                    out.insert(t.clone(), Arc::new(ctx.open_input(t).await?));
                }
            }
            Ok::<_, Error>(out)
        };
        self.fixed_ds.get_or_try_init(open_all).await
    }

    async fn fixed_tables(&self, ctx: &Ctx) -> Result<&BTreeMap<String, Rows>> {
        let read_all = || async {
            let datasets = self.fixed_datasets(ctx).await?;
            let parent = self.parent_table();
            let mut out = BTreeMap::new();
            for t in &self.inputs {
                let streamed = self.arms().iter().any(|a| a.stream.as_ref() == Some(t));
                if self.logs.contains_key(t)
                    || streamed
                    || parent.as_ref() == Some(t)
                    || datasets.contains_key(t)
                {
                    continue;
                }
                let s = match ctx.lease.inputs.get(t).is_some_and(|h| h.version > 0) {
                    true => read::scan(&ctx.open_input(t).await?, &[], None, Order::Pos)?,
                    false => {
                        ctx.sql
                            .sql(&format!("SELECT * FROM {t}"), &Params::Positional(vec![]))
                            .await?
                    }
                };
                let schema = s.schema();
                out.insert(
                    t.clone(),
                    (schema, s.try_collect().await.map_err(Error::sql)?),
                );
            }
            Ok::<_, Error>(out)
        };
        self.fixed.get_or_try_init(read_all).await
    }

    async fn query_with_schema(
        &self,
        ctx: &Ctx,
        sql: &str,
        mut given: BTreeMap<String, Rows>,
    ) -> Result<(Vec<RecordBatch>, SchemaRef)> {
        let datasets = self.fixed_datasets(ctx).await?;
        for (t, rows) in self.fixed_tables(ctx).await? {
            given.entry(t.clone()).or_insert_with(|| rows.clone());
        }
        let mut providers: BTreeMap<String, Arc<dyn TableProvider>> = BTreeMap::new();
        for (t, ds) in datasets {
            if !given.contains_key(t) {
                providers.insert(
                    t.clone(),
                    Arc::new(LanceViewProvider {
                        dataset: ds.clone(),
                        schema: Arc::new(arrow::datatypes::Schema::from(ds.schema())),
                    }),
                );
            }
        }
        for (t, (schema, batches)) in given {
            providers.insert(
                t,
                Arc::new(MemTable::try_new(schema, vec![batches]).map_err(Error::sql)?),
            );
        }
        let stream = ctx.sql.sql_over_providers(sql, providers).await?;
        let schema = stream.schema();
        {
            let mut slot = self.inferred_schema.lock();
            if slot.is_none() {
                *slot = Some(schema.clone());
            }
        }
        let batches: Vec<RecordBatch> = stream.try_collect().await.map_err(Error::sql)?;
        Ok((
            batches.into_iter().filter(|b| b.num_rows() > 0).collect(),
            schema,
        ))
    }

    async fn query(
        &self,
        ctx: &Ctx,
        sql: &str,
        given: BTreeMap<String, Rows>,
    ) -> Result<Vec<RecordBatch>> {
        self.query_with_schema(ctx, sql, given)
            .await
            .map(|(b, _)| b)
    }

    async fn run_rows(
        &self,
        ctx: &Ctx,
        input: &str,
        rows: &RecordBatch,
    ) -> Result<Option<RecordBatch>> {
        let given = BTreeMap::from([(input.to_string(), (rows.schema(), vec![rows.clone()]))]);
        self.run_arms(ctx, input, given).await
    }

    async fn run_arms(
        &self,
        ctx: &Ctx,
        input: &str,
        given: BTreeMap<String, Rows>,
    ) -> Result<Option<RecordBatch>> {
        let mut out = Vec::new();
        for arm in self
            .arms()
            .iter()
            .filter(|a| a.stream.as_deref() == Some(input))
        {
            out.extend(self.query(ctx, &arm.sql, given.clone()).await?);
        }
        concat(&unify(&out)?)
    }

    // plan gap: `sql_over` carries no `_pos`: it is matched by `_id`; an arm changing `_id` numbers rows.
    fn inherited(
        &self,
        rows: &RecordBatch,
        driving: Option<&RecordBatch>,
    ) -> Vec<Option<Vec<i64>>> {
        let Some(d) = driving.filter(|d| self.inherits() && d.column_by_name("_pos").is_some())
        else {
            return vec![None; rows.num_rows()];
        };
        let at: HashMap<String, Vec<i64>> = strings(d, "_id")
            .into_iter()
            .zip(positions(d))
            .filter_map(|(id, p)| (!p.is_empty()).then(|| Some((id?, p))).flatten())
            .collect();
        strings(rows, "_id")
            .into_iter()
            .map(|id| at.get(&id?).cloned())
            .collect()
    }

    fn duplicate_id(&self, ctx: &Ctx, ids: &[String]) -> Error {
        let first = ids.first().map(String::as_str).unwrap_or("");
        let msg = format!("duplicate _id {first:?} in {}", self.name);
        report_errors(
            ctx,
            &self.name,
            None,
            &[Some(first.to_string())],
            &[RowError {
                row: 0,
                error_type: "DuplicateId".into(),
                message: msg.clone(),
                traceback: String::new(),
                attempt: 1,
                out_of_memory: false,
            }],
        );
        Error::Sql(msg)
    }

    fn finish(
        &self,
        ctx: &Ctx,
        rows: RecordBatch,
        driving: Option<&RecordBatch>,
        seen: Option<&mut HashSet<String>>,
    ) -> Result<RecordBatch> {
        if rows.column_by_name("_id").is_none() {
            return Err(Error::Sql(format!(
                "view {} must select a unique _id",
                self.name
            )));
        }
        let ids: Vec<String> = strings(&rows, "_id")
            .into_iter()
            .map(|s| s.ok_or_else(|| Error::Sql(format!("view {}: _id is NULL", self.name))))
            .collect::<Result<_>>()?;
        if let Some(seen) = seen {
            if let Some(id) = ids.iter().find(|id| !seen.insert((*id).clone())) {
                return Err(self.duplicate_id(ctx, std::slice::from_ref(id)));
            }
        } else {
            let mut local = HashSet::with_capacity(ids.len());
            if let Some(id) = ids.iter().find(|id| !local.insert(id.as_str())) {
                return Err(self.duplicate_id(ctx, std::slice::from_ref(id)));
            }
        }
        let inherited = self.inherited(&rows, driving);
        let numbered = inherited.iter().filter(|p| p.is_none()).count() as u64;
        let mut fresh =
            (self.next_pos.fetch_add(numbered, Ordering::SeqCst) as i64..).map(|p| vec![p]);
        let positions: Vec<Vec<i64>> = inherited
            .into_iter()
            .map(|p| p.or_else(|| fresh.next()).unwrap_or_default())
            .collect();
        let schema = rows.schema();
        let keep: Vec<usize> = (0..rows.num_columns())
            .filter(|i| is_user_column(schema.field(*i).name()))
            .collect();
        let user = rows.project(&keep).map_err(Error::storage)?;
        let parents = rows
            .column_by_name("_parent")
            .map(|_| strings(&rows, "_parent"));
        let mut hashed = user.columns().to_vec();
        if let Some(p) = rows.column_by_name("_parent") {
            hashed.push(p.clone());
        }
        if self.inherits() {
            hashed.push(pos_array(positions.clone()));
        }
        let hashes = hash_row_values(&hashed, user.num_rows());
        let job = Some(self.job.clone());
        let system = SystemColumns {
            ids,
            positions,
            job,
            parents,
            call: None,
            source: None,
        };
        let r = with_system_columns(system, &user)?;
        set_column(
            &r,
            KEY_COLUMN,
            key_array(hashes.into_iter().map(|k| Some(StoredKey::from(k)))),
            Default::default(),
        )
    }

    async fn driving_for(
        &self,
        ctx: &Ctx,
        table: &str,
        rows: &RecordBatch,
    ) -> Result<Option<RecordBatch>> {
        if let Some(ds) = self.fixed_datasets(ctx).await?.get(table) {
            if ds.schema().field("_pos").is_none() {
                return Ok(None);
            }
            let ids = StringArray::from(strings(rows, "_id"));
            let cols = vec!["_id".to_string(), "_pos".to_string()];
            return read::by_ids(ds, &ids, &cols).await.map(Some);
        }
        if let Some((_, batches)) = self.fixed_tables(ctx).await?.get(table) {
            return concat(batches);
        }
        Ok(None)
    }

    async fn logged(&self, ctx: &Ctx) -> Result<BTreeMap<String, Rows>> {
        let mut given = BTreeMap::new();
        for (t, log) in &self.logs {
            let mut batches = Vec::new();
            let mut from = 0u64;
            while let Some(b) = log.read(from, usize::MAX)? {
                from += b.num_rows() as u64;
                batches.push(b);
            }
            if !batches.is_empty() {
                let batches = unify(&batches)?;
                let schema = batches[0].schema();
                self.log_schemas.lock().insert(t.clone(), schema.clone());
                given.insert(t.clone(), (schema, batches));
            } else {
                // Register 0-row live inputs with their schema so DataFusion never fails "table not found".
                let mut schema = self.log_schemas.lock().get(t).cloned();
                if schema.is_none() && ctx.lease.inputs.get(t).is_some_and(|h| h.version > 0) {
                    schema = ctx
                        .open_input(t)
                        .await
                        .ok()
                        .map(|ds| Arc::new(arrow::datatypes::Schema::from(ds.schema())));
                }
                if schema.is_none()
                    && ctx.plan.follow
                    && let Ok((head, body)) = ctx.control.head(t, None).await
                    && head.version > 0
                    && let Ok(ds) = ctx.tables.open(t, &head, &body).await
                {
                    schema = Some(Arc::new(arrow::datatypes::Schema::from(ds.schema())));
                }
                let schema = schema.unwrap_or_else(|| {
                    output_schema(ctx, t)
                        .unwrap_or_else(|_| Arc::new(arrow::datatypes::Schema::empty()))
                });
                given.insert(t.clone(), (schema, Vec::new()));
            }
        }
        Ok(given)
    }

    async fn compute(&self, ctx: &Ctx) -> Result<Vec<RecordBatch>> {
        let (batches, _) = self
            .query_with_schema(ctx, &self.sql, self.logged(ctx).await?)
            .await?;
        let driving_name = self
            .inherits()
            .then(|| self.arms().first().and_then(|a| a.driving.as_deref()))
            .flatten()
            .map(str::to_string);
        let mut seen = HashSet::new();
        let mut out = Vec::with_capacity(batches.len());
        for b in batches {
            let driving = match driving_name.as_deref() {
                Some(d) => self.driving_for(ctx, d, &b).await?,
                None => None,
            };
            out.push(self.finish(ctx, b, driving.as_ref(), Some(&mut seen))?);
        }
        Ok(out)
    }

    async fn emit(&self, rows: RecordBatch) -> Result<()> {
        self.emit_with_ids(rows, true).await
    }

    async fn emit_with_ids(&self, rows: RecordBatch, ids: bool) -> Result<()> {
        self.rows_out
            .fetch_add(rows.num_rows() as u64, Ordering::Relaxed);
        match self.store {
            true => self.out()?.write(rows, ids, vec![]).await,
            false => self.out()?.send(Msg::rows(rows, true, None), None).await,
        }
    }

    fn should_replay_unchanged(&self, ctx: &Ctx) -> Result<bool> {
        if ctx.plan.follow || ctx.plan.replay_views.contains(&self.node_id) {
            return Ok(false);
        }
        let out = self.out()?;
        Ok(!out.readers.is_empty() || out.live.is_some())
    }

    async fn replay_batch(
        &self,
        batch: RecordBatch,
        fragment: Option<fg_protocol::FragmentRef>,
    ) -> Result<()> {
        if batch.num_rows() == 0 {
            return Ok(());
        }
        let schema = batch.schema();
        let keep: Vec<usize> = (0..batch.num_columns())
            .filter(|i| {
                let name = schema.field(*i).name();
                name != KEY_COLUMN
                    && !name.starts_with("__fg_key_")
                    && !name.starts_with("__fg_recipe_")
            })
            .collect();
        let batch = if keep.len() == batch.num_columns() {
            batch
        } else {
            batch.project(&keep).map_err(Error::storage)?
        };
        self.out()?.emit(Msg::rows(batch, false, fragment)).await
    }

    async fn replay_dataset(
        &self,
        ds: &lance::Dataset,
        exclude_ids: &HashSet<String>,
    ) -> Result<()> {
        let out = self.out()?;
        if out.readers.is_empty() && out.live.is_none() {
            return Ok(());
        }
        let cols: Vec<String> = ds
            .schema()
            .fields
            .iter()
            .map(|f| f.name.clone())
            .filter(|name| {
                name != KEY_COLUMN
                    && !name.starts_with("__fg_key_")
                    && !name.starts_with("__fg_recipe_")
            })
            .collect();
        for f in ds.manifest().fragments.iter() {
            let fid = fg_protocol::FragmentRef::Id(f.id);
            let mut sc = ds.scan();
            sc.with_fragments(vec![f.clone()]);
            sc.project(&cols).map_err(Error::storage)?;
            let mut stream = sc.try_into_stream().await.map_err(Error::storage)?;
            let mut f_rows: u64 = 0;
            let mut dropped_any = false;
            while let Some(b) = stream.try_next().await.map_err(Error::storage)? {
                if b.num_rows() == 0 {
                    continue;
                }
                if exclude_ids.is_empty() {
                    f_rows += b.num_rows() as u64;
                    out.emit(Msg::rows(b, false, Some(fid))).await?;
                    continue;
                }
                let keep: Vec<u32> = strings(&b, "_id")
                    .into_iter()
                    .enumerate()
                    .filter_map(|(i, id)| {
                        id.as_deref()
                            .is_none_or(|s| !exclude_ids.contains(s))
                            .then_some(i as u32)
                    })
                    .collect();
                if keep.len() == b.num_rows() {
                    f_rows += b.num_rows() as u64;
                    out.emit(Msg::rows(b, false, Some(fid))).await?;
                } else {
                    dropped_any = true;
                    if !keep.is_empty() {
                        out.emit(Msg::rows(take_rows(&b, &keep)?, false, Some(fid)))
                            .await?;
                    }
                }
            }
            if f_rows > 0 && !dropped_any {
                out.emit(Msg::marker(
                    Kind::FragmentEnd {
                        fragment: fid,
                        rows: f_rows,
                    },
                    Some(fid),
                ))
                .await?;
            }
        }
        Ok(())
    }

    /// Whether this view's output table already has a committed version before this job
    /// (zero-RPC fast path via `lease.inputs` / `lease.outputs`).
    fn output_exists(&self, ctx: &Ctx) -> bool {
        if let Some(h) = ctx.lease.inputs.get(&self.name) {
            return h.version > 0;
        }
        ctx.lease
            .outputs
            .get(&self.name)
            .is_some_and(|h| ctx.body.get(h.schema).is_ok_and(|b| !b.is_empty()))
    }

    /// Opens this view's own committed table when it exists (checking `lease.inputs` first,
    /// skipping RPCs for a brand-new non-follow view, else asking `ctx.control.head`).
    async fn open_self(&self, ctx: &Ctx) -> Result<Option<lance::Dataset>> {
        if !ctx.plan.follow
            && let Some(h) = ctx.lease.inputs.get(&self.name)
        {
            return if h.version == 0 {
                Ok(None)
            } else {
                ctx.open_input(&self.name).await.map(Some)
            };
        }
        if !self.output_exists(ctx) && !ctx.plan.follow {
            return Ok(None);
        }
        match ctx.control.head(&self.name, None).await {
            Ok((head, body)) if head.version > 0 => {
                ctx.tables.open(&self.name, &head, &body).await.map(Some)
            }
            Ok(_) | Err(Error::NotFound(_)) => Ok(None),
            Err(e) => Err(e),
        }
    }

    async fn replace(&self, ctx: &Ctx, rows: Vec<RecordBatch>) -> Result<u64> {
        let total: u64 = rows.iter().map(|r| r.num_rows() as u64).sum();
        let ds = if self.store {
            self.open_self(ctx).await?
        } else {
            None
        };
        let emit_ids = self.follow.is_none();
        let Some(ds) = ds else {
            for r in rows {
                self.emit_with_ids(r, emit_ids).await?;
            }
            return Ok(total);
        };
        let mut cols = vec!["_id".to_string(), "_pos".to_string()];
        let has_key = ds.schema().field(KEY_COLUMN).is_some();
        if has_key {
            cols.push(KEY_COLUMN.to_string());
        }
        let existing: Vec<RecordBatch> = read::scan(&ds, &cols, None, Order::Any)?
            .try_collect()
            .await
            .map_err(Error::storage)?;
        let mut old: HashMap<String, (Vec<i64>, Option<StoredKey>)> = HashMap::new();
        let mut max_pos: i64 = -1;
        for b in &existing {
            let pos = positions(b);
            let key_col = has_key.then(|| b.column_by_name(KEY_COLUMN)).flatten();
            for (i, id) in strings(b, "_id").into_iter().enumerate() {
                let Some(id) = id else { continue };
                let p = pos.get(i).cloned().unwrap_or_default();
                if let Some(&first) = p.first() {
                    max_pos = max_pos.max(first);
                }
                let h = key_col.and_then(|c| key_at(c.as_ref(), i));
                old.insert(id, (p, h));
            }
        }
        if old.is_empty() {
            for r in rows {
                self.emit_with_ids(r, emit_ids).await?;
            }
            return Ok(total);
        }
        let total_old = old.len();
        let check_pos = self.inherits()
            || matches!(&self.shape, ViewShape::SetBased { reason } if reason == "ORDER BY");
        let replay_unchanged = self.should_replay_unchanged(ctx)?;
        let mut to_emit = Vec::new();
        let mut changed_old_pos: Vec<Vec<i64>> = Vec::new();
        let mut changed_ids: Vec<String> = Vec::new();
        for r in rows {
            let pos = positions(&r);
            let key_col = r.column_by_name(KEY_COLUMN);
            let mut keep = Vec::new();
            for (i, id) in strings(&r, "_id").into_iter().enumerate() {
                let Some(id) = id else { continue };
                let h = key_col.and_then(|c| key_at(c.as_ref(), i));
                match old.remove(&id) {
                    Some((old_pos, old_hash))
                        if old_hash.is_some()
                            && old_hash == h
                            && (!check_pos || pos.get(i) == Some(&old_pos)) => {}
                    Some((old_pos, _)) => {
                        if self.follow.is_some() {
                            changed_old_pos.push(old_pos);
                            changed_ids.push(id);
                        }
                        keep.push(i as u32);
                    }
                    None => keep.push(i as u32),
                }
            }
            if keep.len() == r.num_rows() {
                to_emit.push(r);
            } else if !keep.is_empty() {
                to_emit.push(take_rows(&r, &keep)?);
            }
        }
        let gone_ids: Vec<String> = old.keys().cloned().collect();
        let mut del_pos: Vec<Vec<i64>> = old.into_values().map(|(p, _)| p).collect();
        let all_gone = del_pos.len() == total_old && changed_old_pos.is_empty();
        del_pos.extend(changed_old_pos);
        if all_gone && !del_pos.is_empty() {
            ctx.publisher.add(self.replace_old(ctx), None, None);
        } else if !del_pos.is_empty() {
            let ranges: Vec<PosRange> = del_pos
                .into_iter()
                .map(|p| PosRange {
                    hi: pos_after(&p),
                    lo: p,
                    call: None,
                })
                .collect();
            ctx.publisher.add(
                new_part(&self.name, PartKind::Delete, Vec::new(), ranges, Vec::new()),
                None,
                None,
            );
        }
        let mut del_ids = gone_ids;
        del_ids.extend(changed_ids);
        if !del_ids.is_empty() {
            let out = self.out()?;
            if !out.readers.is_empty() || out.live.is_some() {
                let all_cols: Vec<String> = ds
                    .schema()
                    .fields
                    .iter()
                    .map(|f| f.name.clone())
                    .collect();
                let old_batches =
                    read::by_ids_batches(&ds, &StringArray::from(del_ids.clone()), &all_cols)
                        .await?;
                let mut sent_any = false;
                for (old_rows, _) in old_batches {
                    if old_rows.num_rows() > 0 {
                        out.send(Msg::deleted_rows(old_rows), None).await?;
                        sent_any = true;
                    }
                }
                if !sent_any {
                    out.send(Msg::deleted(del_ids.clone()), None).await?;
                }
            }
        }
        if replay_unchanged {
            let mut exclude_ids: HashSet<String> = del_ids.into_iter().collect();
            for r in &to_emit {
                exclude_ids.extend(strings(r, "_id").into_iter().flatten());
            }
            self.replay_dataset(&ds, &exclude_ids).await?;
        }
        if !check_pos && max_pos >= 0 && !to_emit.is_empty() {
            let floor = (max_pos + 1) as u64;
            let mut next = self.next_pos.fetch_max(floor, Ordering::SeqCst).max(floor);
            for r in to_emit {
                let n = r.num_rows() as u64;
                let fresh: Vec<Vec<i64>> = (next..next + n).map(|p| vec![p as i64]).collect();
                next += n;
                let r = set_column(&r, "_pos", pos_array(fresh), Default::default())?;
                self.emit_with_ids(r, emit_ids).await?;
            }
            self.next_pos.fetch_max(next, Ordering::SeqCst);
        } else {
            for r in to_emit {
                self.emit_with_ids(r, emit_ids).await?;
            }
        }
        Ok(total)
    }

    async fn write_refs(&self, ctx: &Ctx, shape: &RefShape) -> Result<Option<u64>> {
        if self.output_exists(ctx) {
            return Ok(None);
        }
        let Some(head_in) = ctx.lease.inputs.get(&shape.table).filter(|h| h.version > 0) else {
            return Ok(None);
        };
        let input = ctx.open_input(&shape.table).await?;
        if RefTarget::of(&input).is_some() {
            return Ok(None);
        }
        let columns: Vec<(String, String)> = match &shape.columns {
            Some(c) => c.clone(),
            None => input
                .schema()
                .fields
                .iter()
                .filter(|f| is_user_column(&f.name) && !is_internal(&f.name))
                .map(|f| (f.name.clone(), f.name.clone()))
                .collect(),
        };
        if columns.iter().any(|(c, _)| {
            input.schema().field(c).is_none()
                || input.schema().field(&internal_recipe_column(c)).is_some()
        }) {
            return Ok(None);
        }
        let mut scan = input.scan();
        if let Some(f) = &shape.filter
            && scan.filter(f).is_err()
        {
            return Ok(None);
        }
        scan.project(&["_id"]).map_err(Error::storage)?;
        scan.with_row_address();
        scan.scan_in_order(true);
        let mut addrs = match scan.try_into_stream().await {
            Ok(s) => s,
            Err(_) => return Ok(None),
        };
        let mut runs = RunBuilder::new(input.clone());
        while let Some(b) = addrs.try_next().await.map_err(Error::storage)? {
            let Some(a) = b
                .column_by_name("_rowaddr")
                .and_then(|c| c.as_primitive_opt::<arrow::datatypes::UInt64Type>())
            else {
                return Ok(None);
            };
            for &addr in a.values() {
                runs.push(addr).await?;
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
            version: head_in.version,
            columns,
            job: ctx.job.clone(),
        };
        let batch = runs.finish()?;
        let store = ctx
            .tables
            .store_of(&self.name)?
            .unwrap_or_else(|| ctx.tables.store().clone());
        let (file_ref, ref_schema) = write_refs(&store, &self.name, batch, &target).await?;
        let part = new_part(
            &self.name,
            PartKind::Append,
            vec![file_ref],
            Vec::new(),
            Vec::new(),
        );
        let body = PartBody {
            inline: None,
            ids: None,
            schema: ref_schema,
            known: Vec::new(),
            yielded: None,
        };
        ctx.publisher.add_with(part, body)?;
        self.rows_out.fetch_add(rows, Ordering::Relaxed);
        Ok(Some(rows))
    }

    fn sql_key(&self) -> Key {
        Hasher::new("fg-view").field(self.sql.as_bytes()).finish()
    }

    async fn prev_inputs(&self, ctx: &Ctx) -> Result<Option<BTreeMap<String, u64>>> {
        let my_sql_key = self.sql_key().to_hex();
        let mut best: Option<(i64, BTreeMap<String, u64>)> = None;
        let scan_batch = |b: &RecordBatch, best: &mut Option<(i64, BTreeMap<String, u64>)>| {
            let ops = strings(b, "op");
            let statuses = strings(b, "status");
            let keys = strings(b, "call_key");
            let cursors = strings(b, "cursor");
            let finished = b
                .column_by_name("finished")
                .and_then(|c| c.as_any().downcast_ref::<arrow::array::TimestampMicrosecondArray>());
            let started = b
                .column_by_name("started")
                .and_then(|c| c.as_any().downcast_ref::<arrow::array::TimestampMicrosecondArray>());
            for i in 0..b.num_rows() {
                if ops[i].as_deref() != Some(self.name.as_str())
                    || statuses[i].as_deref() != Some("succeeded")
                {
                    continue;
                }
                let Some(cur) = cursors[i].as_deref() else {
                    continue;
                };
                let Ok(v) = serde_json::from_str::<serde_json::Value>(cur) else {
                    continue;
                };
                let key_ok = match v.get("sql_key").and_then(|x| x.as_str()) {
                    Some(k) => k == my_sql_key,
                    None => keys[i].as_deref() == Some(my_sql_key.as_str()),
                };
                if !key_ok {
                    continue;
                }
                let Some(inputs) = v
                    .get("inputs")
                    .and_then(|x| serde_json::from_value::<BTreeMap<String, u64>>(x.clone()).ok())
                else {
                    continue;
                };
                let ts = finished
                    .and_then(|c| (!c.is_null(i)).then(|| c.value(i)))
                    .or_else(|| started.and_then(|c| (!c.is_null(i)).then(|| c.value(i))))
                    .unwrap_or(0);
                if best.as_ref().is_none_or(|(t, _)| ts >= *t) {
                    *best = Some((ts, inputs));
                }
            }
        };
        let filter = format!("op = {}", quote(&self.name));
        for tbl in ["calls_recent", "fg.calls"] {
            let Ok((head, body)) = ctx.control.head(tbl, None).await else {
                continue;
            };
            if tbl == "calls_recent" {
                if let Some(idx) = head.rows {
                    if let Ok(raw) = body.get(idx)
                        && let Ok(b) = fg_protocol::ipc_decode(arrow::buffer::Buffer::from(
                            raw.to_vec(),
                        ))
                    {
                        scan_batch(&b, &mut best);
                    }
                } else if let Some(h) = ctx.tables.held("calls_recent")
                    && let Ok(b) = ctx.tables.pending_records(&h).await
                {
                    scan_batch(&b, &mut best);
                }
            }
            if head.version == 0 {
                continue;
            }
            let Ok(ds) = ctx.tables.open(tbl, &head, &body).await else {
                continue;
            };
            if ds.schema().field("op").is_none() {
                continue;
            }
            let cols: Vec<String> = ["op", "status", "call_key", "cursor", "started", "finished"]
                .into_iter()
                .filter(|c| ds.schema().field(c).is_some())
                .map(str::to_string)
                .collect();
            if let Ok(mut s) = read::scan(&ds, &cols, Some(&filter), Order::Any) {
                while let Ok(Some(b)) = s.try_next().await {
                    scan_batch(&b, &mut best);
                }
            }
        }
        Ok(best.map(|(_, m)| m))
    }

    async fn open_version(&self, ctx: &Ctx, table: &str, version: u64) -> Result<lance::Dataset> {
        if ctx
            .lease
            .inputs
            .get(table)
            .is_some_and(|h| h.version == version)
        {
            return ctx.open_input(table).await;
        }
        let (head, body) = ctx
            .control
            .head(table, Some(&VersionRef::Version(version)))
            .await?;
        ctx.tables.open(table, &head, &body).await
    }

    async fn scan_key_in(
        ds: &lance::Dataset,
        key_col: &str,
        ids: &[String],
    ) -> Result<Rows> {
        let schema = Arc::new(arrow::datatypes::Schema::from(ds.schema()));
        let mut batches = Vec::new();
        for chunk in ids.chunks(1000) {
            let list: Vec<String> = chunk.iter().map(|s| quote(s)).collect();
            let filter = format!("{key_col} IN ({})", list.join(", "));
            let mut s = read::scan(ds, &[], Some(&filter), Order::Pos)?;
            while let Some(b) = s.try_next().await.map_err(Error::sql)? {
                if b.num_rows() > 0 {
                    batches.push(b);
                }
            }
        }
        Ok((schema, batches))
    }

    /// Incremental view maintenance for stored row-local views over fixed inputs (spec 5.61).
    /// Returns `Some(emitted_rows)` when handled incrementally, `None` to fall back to full compute.
    async fn try_maintain(&self, ctx: &Ctx) -> Result<Option<u64>> {
        let ViewShape::RowLocal { arms, monotone, .. } = &self.shape else {
            return Ok(None);
        };
        if !self.store
            || self.set_based
            || self.follow.is_some()
            || !self.live.is_empty()
            || ctx.refresh(&self.name)
            || self.inputs.is_empty()
            || self.inputs.iter().any(|t| {
                t.starts_with("fg.")
                    || ctx.plan.cap(t).is_some()
                    || parse_external(t).is_some()
            })
        {
            return Ok(None);
        }
        let Some(self_ds) = self.open_self(ctx).await? else {
            return Ok(None);
        };
        if self_ds.manifest().fragments.is_empty() || RefTarget::of(&self_ds).is_some() {
            return Ok(None);
        }
        let Some(prev) = self.prev_inputs(ctx).await? else {
            return Ok(None);
        };
        let mut curr: BTreeMap<String, u64> = BTreeMap::new();
        for t in &self.inputs {
            if prev.get(t).is_none_or(|v| *v == 0) {
                return Ok(None);
            }
            let Some(new_v) = ctx
                .lease
                .inputs
                .get(t)
                .map(|h| h.version)
                .filter(|v| *v > 0)
            else {
                return Ok(None);
            };
            curr.insert(t.clone(), new_v);
        }
        let changed_tables: Vec<(String, u64, u64)> = self
            .inputs
            .iter()
            .filter_map(|t| {
                let (old_v, new_v) = (prev[t], curr[t]);
                (old_v != new_v).then(|| (t.clone(), old_v, new_v))
            })
            .collect();
        if changed_tables.is_empty() {
            if self.should_replay_unchanged(ctx)? {
                self.replay_dataset(&self_ds, &HashSet::new()).await?;
            }
            return Ok(Some(0));
        }
        // Validate every affected arm and collect per-table changed ids before running any SQL.
        let mut diffs: Vec<(String, Vec<String>)> = Vec::new();
        let mut old_datasets: HashMap<String, Arc<lance::Dataset>> = HashMap::new();
        let mut new_datasets: HashMap<String, Arc<lance::Dataset>> = HashMap::new();
        for (t, old_v, new_v) in &changed_tables {
            for arm in arms.iter().filter(|a| a.inputs.contains(t)) {
                let keyed = arm.driving.is_some() && arm.key_columns.contains_key(t);
                if !keyed && !*monotone {
                    return Ok(None);
                }
            }
            let Ok(old_ds) = self.open_version(ctx, t, *old_v).await else {
                return Ok(None);
            };
            let new_ds = self.open_version(ctx, t, *new_v).await?;
            let ids: Vec<String> = match read::changed_ids(&old_ds, &new_ds).await? {
                Changes::Rows { changed, deleted } => {
                    changed.into_iter().chain(deleted).collect()
                }
                Changes::TooMany => return Ok(None),
            };
            old_datasets.insert(t.clone(), Arc::new(old_ds));
            new_datasets.insert(t.clone(), Arc::new(new_ds));
            if !ids.is_empty() {
                diffs.push((t.clone(), ids));
            }
        }
        if diffs.is_empty() {
            if self.should_replay_unchanged(ctx)? {
                self.replay_dataset(&self_ds, &HashSet::new()).await?;
            }
            return Ok(Some(0));
        }
        // Open any unchanged tables needed by affected arms.
        for t in &self.inputs {
            if !new_datasets.contains_key(t) {
                let ds = Arc::new(self.open_version(ctx, t, curr[t]).await?);
                old_datasets.insert(t.clone(), ds.clone());
                new_datasets.insert(t.clone(), ds);
            }
        }
        let mut produced_ids: HashSet<String> = HashSet::new();
        let mut before_ids: HashSet<String> = HashSet::new();
        let mut to_emit: Vec<RecordBatch> = Vec::new();
        let mut seen: HashSet<String> = HashSet::new();
        let lance_provider = |ds: &Arc<lance::Dataset>| -> Arc<dyn TableProvider> {
            Arc::new(LanceViewProvider {
                dataset: ds.clone(),
                schema: Arc::new(arrow::datatypes::Schema::from(ds.schema())),
            })
        };
        for (t, ids) in &diffs {
            for arm in arms.iter().filter(|a| a.inputs.contains(t)) {
                let (restrict_tbl, key_col) =
                    match (&arm.driving, arm.key_columns.get(t).map(String::as_str)) {
                        (Some(d), Some(kc)) => (d.as_str(), kc),
                        _ => (t.as_str(), "_id"),
                    };
                let (new_schema, new_batches) =
                    Self::scan_key_in(&new_datasets[restrict_tbl], key_col, ids).await?;
                let (old_schema, old_batches) = if prev[restrict_tbl] == curr[restrict_tbl] {
                    (new_schema.clone(), new_batches.clone())
                } else {
                    Self::scan_key_in(&old_datasets[restrict_tbl], key_col, ids).await?
                };
                let new_driving = concat(&new_batches)?;
                let mut new_providers: BTreeMap<String, Arc<dyn TableProvider>> = BTreeMap::new();
                let mut old_providers: BTreeMap<String, Arc<dyn TableProvider>> = BTreeMap::new();
                for inp in &arm.inputs {
                    if inp == restrict_tbl {
                        new_providers.insert(
                            inp.clone(),
                            Arc::new(
                                MemTable::try_new(new_schema.clone(), vec![new_batches.clone()])
                                    .map_err(Error::sql)?,
                            ),
                        );
                        old_providers.insert(
                            inp.clone(),
                            Arc::new(
                                MemTable::try_new(old_schema.clone(), vec![old_batches.clone()])
                                    .map_err(Error::sql)?,
                            ),
                        );
                    } else {
                        new_providers.insert(inp.clone(), lance_provider(&new_datasets[inp]));
                        old_providers.insert(inp.clone(), lance_provider(&old_datasets[inp]));
                    }
                }
                let new_out: Vec<RecordBatch> = ctx
                    .sql
                    .sql_over_providers(&arm.sql, new_providers)
                    .await?
                    .try_collect()
                    .await
                    .map_err(Error::sql)?;
                for b in new_out.into_iter().filter(|b| b.num_rows() > 0) {
                    let r = self.finish(ctx, b, new_driving.as_ref(), Some(&mut seen))?;
                    produced_ids.extend(strings(&r, "_id").into_iter().flatten());
                    let (r, _) = self.against_committed(ctx, r).await?;
                    if r.num_rows() > 0 {
                        to_emit.push(r);
                    }
                }
                let old_out: Vec<RecordBatch> = ctx
                    .sql
                    .sql_over_providers(&arm.sql, old_providers)
                    .await?
                    .try_collect()
                    .await
                    .map_err(Error::sql)?;
                for b in old_out.into_iter().filter(|b| b.num_rows() > 0) {
                    before_ids.extend(strings(&b, "_id").into_iter().flatten());
                }
            }
        }
        let gone: Vec<String> = before_ids.difference(&produced_ids).cloned().collect();
        let replay_unchanged = self.should_replay_unchanged(ctx)?;
        let mut exclude_ids: HashSet<String> = if replay_unchanged {
            gone.iter().cloned().collect()
        } else {
            HashSet::new()
        };
        if !gone.is_empty() {
            let refs: Vec<&str> = gone.iter().map(String::as_str).collect();
            let found = read::existing_rows(&self_ds, &refs).await?;
            let ranges: Vec<PosRange> = found
                .into_values()
                .map(|(_, o)| PosRange {
                    hi: pos_after(&o.pos),
                    lo: o.pos,
                    call: None,
                })
                .collect();
            if !ranges.is_empty() {
                self.out()?.deletes(ranges, None).await?;
            }
            self.out()?.send(Msg::deleted(gone), None).await?;
        }
        if replay_unchanged {
            for r in &to_emit {
                exclude_ids.extend(strings(r, "_id").into_iter().flatten());
            }
            self.replay_dataset(&self_ds, &exclude_ids).await?;
        }
        let mut emitted = 0u64;
        for r in to_emit {
            emitted += r.num_rows() as u64;
            self.emit(r).await?;
        }
        Ok(Some(emitted))
    }

    async fn run_set(&mut self, ctx: &Ctx) -> Result<u64> {
        if let Some(shape) = &self.refs
            && let Some(n) = self.write_refs(ctx, shape).await?
        {
            return Ok(n);
        }
        if let Some(n) = self.try_maintain(ctx).await? {
            return Ok(n);
        }
        let rows = self.compute(ctx).await?;
        let n = self.replace(ctx, rows).await?;
        if n == 0 {
            self.create_empty(ctx).await?;
        }
        Ok(n)
    }

    async fn run_fixed_arms(&self, ctx: &Ctx) -> Result<()> {
        let fixed_arms: Vec<(String, Option<String>)> = self
            .arms()
            .iter()
            .filter(|a| a.stream.is_none())
            .map(|a| (a.sql.clone(), a.driving.clone()))
            .collect();
        if fixed_arms.is_empty() {
            return Ok(());
        }
        let mut seen = self.seen_ids.lock().clone();
        for (sql, driving_name) in fixed_arms {
            let (batches, _) = self.query_with_schema(ctx, &sql, BTreeMap::new()).await?;
            for b in batches {
                let driving = match driving_name.as_deref().filter(|_| self.inherits()) {
                    Some(d) => self.driving_for(ctx, d, &b).await?,
                    None => None,
                };
                let r = self.finish(ctx, b, driving.as_ref(), Some(&mut seen))?;
                let (changed, unchanged) = if self.store {
                    self.against_committed(ctx, r).await?
                } else {
                    (r, Vec::new())
                };
                if !unchanged.is_empty() && self.should_replay_unchanged(ctx)? {
                    for (frag_id, u) in unchanged {
                        self.replay_batch(u, Some(fg_protocol::FragmentRef::Id(frag_id)))
                            .await?;
                    }
                }
                if changed.num_rows() > 0 {
                    self.emit(changed).await?;
                }
            }
        }
        *self.seen_ids.lock() = seen;
        Ok(())
    }

    fn replace_old(&self, _ctx: &Ctx) -> Part {
        let all = PosRange {
            lo: Vec::new(),
            hi: vec![i64::MAX],
            call: None,
        };
        new_part(
            &self.name,
            PartKind::Delete,
            Vec::new(),
            vec![all],
            Vec::new(),
        )
    }

    async fn against_committed(
        &self,
        ctx: &Ctx,
        rows: RecordBatch,
    ) -> Result<(RecordBatch, Vec<(u64, RecordBatch)>)> {
        let Some(ds) = self.open_self(ctx).await? else {
            return Ok((rows, Vec::new()));
        };
        let mut columns = vec!["_id".to_string(), "_pos".to_string()];
        if ds.schema().field(KEY_COLUMN).is_some() {
            columns.push(KEY_COLUMN.to_string());
        }
        let (found, addrs) =
            read::by_ids_with_addrs(&ds, &StringArray::from(strings(&rows, "_id")), &columns)
                .await?;
        let hash = |b: &RecordBatch, i| {
            b.column_by_name(KEY_COLUMN)
                .and_then(|c| key_at(c.as_ref(), i))
        };
        let found_pos = positions(&found);
        let rows_pos = positions(&rows);
        let at: HashMap<String, (usize, u64)> = strings(&found, "_id")
            .into_iter()
            .enumerate()
            .filter_map(|(i, id)| Some((id?, (i, addrs.get(i).copied().unwrap_or(0) >> 32))))
            .collect();
        let mut changed = Vec::new();
        let mut unchanged_by_frag: BTreeMap<u64, Vec<u32>> = BTreeMap::new();
        for (i, id) in strings(&rows, "_id").into_iter().enumerate() {
            match id.and_then(|id| at.get(&id).copied()) {
                Some((j, frag_id))
                    if hash(&found, j) == hash(&rows, i) && found_pos.get(j) == rows_pos.get(i) =>
                {
                    unchanged_by_frag.entry(frag_id).or_default().push(i as u32);
                }
                _ => changed.push(i as u32),
            }
        }
        let mut unchanged = Vec::with_capacity(unchanged_by_frag.len());
        for (frag_id, idxs) in unchanged_by_frag {
            unchanged.push((frag_id, take_rows(&rows, &idxs)?));
        }
        Ok((take_rows(&rows, &changed)?, unchanged))
    }

    async fn rerun_keyed(
        &self,
        ctx: &Ctx,
        arm: usize,
        ids: &StringArray,
    ) -> Result<Option<RecordBatch>> {
        let a = &self.arms()[arm];
        let Some(driving) = a
            .driving
            .clone()
            .filter(|d| ctx.lease.inputs.contains_key(d))
        else {
            return Ok(None);
        };
        let list: Vec<String> = ids.iter().flatten().map(quote).collect();
        if list.is_empty() {
            return Ok(None);
        }
        let key = a.key_columns.values().next().map_or("_id", String::as_str);
        let filter = format!("{key} IN ({})", list.join(", "));
        let s = read::scan(
            &ctx.open_input(&driving).await?,
            &[],
            Some(&filter),
            Order::Pos,
        )?;
        let schema = s.schema();
        let batches: Vec<RecordBatch> = s.try_collect().await.map_err(Error::sql)?;
        let d = concat(&batches)?;
        let out = self
            .query(ctx, &a.sql, BTreeMap::from([(driving, (schema, batches))]))
            .await?;
        concat(&out)?
            .map(|r| self.finish(ctx, r, d.as_ref(), None))
            .transpose()
    }

    async fn deletes(&self, ctx: &Ctx, input: &str, rows: &RecordBatch) -> Result<()> {
        let out = self.out()?;
        if let (Some(p), Some(ids)) = (&self.parents, ids_of(rows))
            && self.parent_table().as_deref() == Some(input)
        {
            p.lock().delete(ids);
        }
        let range = |p: Vec<i64>| PosRange {
            hi: pos_after(&p),
            lo: p,
            call: None,
        };
        // `_id`s only: the view rows' `_pos` comes from the view's leased rows.
        if rows.num_columns() == 1 {
            let ids: Vec<String> = strings(rows, "_id").into_iter().flatten().collect();
            if ids.is_empty() {
                return Ok(());
            }
            {
                let mut seen = self.seen_ids.lock();
                for id in &ids {
                    seen.remove(id);
                }
            }
            if self.store {
                out.drop_ids(&self.name, &ids).await;
                if ctx.plan.follow {
                    let _ = ctx.publisher.flush().await;
                }
                if let Some(ds) = self.open_self(ctx).await? {
                    let refs: Vec<&str> = ids.iter().map(String::as_str).collect();
                    let found = read::existing_rows(&ds, &refs).await?;
                    let ranges: Vec<PosRange> = found
                        .into_values()
                        .map(|(_, o)| range(o.pos))
                        .collect();
                    if !ranges.is_empty() {
                        ctx.publisher.add(
                            new_part(&self.name, PartKind::Delete, Vec::new(), ranges, Vec::new()),
                            None,
                            None,
                        );
                        if ctx.plan.follow {
                            ctx.publisher.flush().await?;
                        }
                    }
                }
            }
            return out.send(Msg::deleted(ids), None).await;
        }
        let Some(gave) = self.run_rows(ctx, input, rows).await? else {
            return Ok(());
        };
        let gave_ids: Vec<String> = strings(&gave, "_id").into_iter().flatten().collect();
        if !gave_ids.is_empty() {
            let mut seen = self.seen_ids.lock();
            for id in &gave_ids {
                seen.remove(id);
            }
        }
        let mut ranges: Vec<PosRange> = self
            .inherited(&gave, Some(rows))
            .into_iter()
            .flatten()
            .map(range)
            .collect();
        if self.store && !gave_ids.is_empty() {
            out.drop_ids(&self.name, &gave_ids).await;
            if ranges.is_empty() {
                if ctx.plan.follow {
                    let _ = ctx.publisher.flush().await;
                }
                if let Some(ds) = self.open_self(ctx).await? {
                    let refs: Vec<&str> = gave_ids.iter().map(String::as_str).collect();
                    let found = read::existing_rows(&ds, &refs).await?;
                    ranges.extend(found.into_values().map(|(_, o)| range(o.pos)));
                }
            }
        }
        if self.store && !ranges.is_empty() {
            out.deletes(ranges, Some(gave)).await?;
            if ctx.plan.follow {
                ctx.publisher.flush().await?;
            }
            Ok(())
        } else {
            out.send(Msg::deleted_rows(gave), None).await
        }
    }

    fn may_repeat_ids(&self) -> bool {
        self.shape.is_set_based()
            || self.arms().len() > 1
            || self.arms().iter().any(|a| !a.keeps_id)
    }

    async fn check_unique(&self, ctx: &Ctx) -> Result<()> {
        let sql = format!(
            "SELECT _id FROM ({}) AS __fg_q GROUP BY _id HAVING count(*) > 1 LIMIT 10",
            self.sql
        );
        let mut providers: BTreeMap<String, Arc<dyn TableProvider>> = BTreeMap::new();
        for (t, ds) in self.fixed_datasets(ctx).await? {
            providers.insert(
                t.clone(),
                Arc::new(LanceViewProvider {
                    dataset: ds.clone(),
                    schema: Arc::new(arrow::datatypes::Schema::from(ds.schema())),
                }),
            );
        }
        for (t, (schema, batches)) in self.fixed_tables(ctx).await? {
            if !providers.contains_key(t) {
                providers.insert(
                    t.clone(),
                    Arc::new(
                        MemTable::try_new(schema.clone(), vec![batches.clone()])
                            .map_err(Error::sql)?,
                    ),
                );
            }
        }
        for (t, (schema, batches)) in self.logged(ctx).await? {
            providers.insert(
                t,
                Arc::new(MemTable::try_new(schema, vec![batches]).map_err(Error::sql)?),
            );
        }
        for t in &self.inputs {
            if !providers.contains_key(t)
                && ctx.lease.inputs.get(t).is_some_and(|h| h.version > 0)
            {
                let ds = Arc::new(ctx.open_input(t).await?);
                providers.insert(
                    t.clone(),
                    Arc::new(LanceViewProvider {
                        schema: Arc::new(arrow::datatypes::Schema::from(ds.schema())),
                        dataset: ds,
                    }),
                );
            }
        }
        let dup: Vec<RecordBatch> = ctx
            .sql
            .sql_over_providers(&sql, providers)
            .await?
            .try_collect()
            .await
            .map_err(Error::sql)?;
        let ids: Vec<String> = dup
            .iter()
            .flat_map(|b| strings(b, "_id"))
            .flatten()
            .collect();
        match ids.is_empty() {
            true => Ok(()),
            false => Err(self.duplicate_id(ctx, &ids)),
        }
    }

    /// Commits an empty table with system columns + the view's output schema when a new stored
    /// view produces 0 rows so `fg.versions` records the job and later runs read it as computed.
    async fn create_empty(&self, ctx: &Ctx) -> Result<()> {
        if !self.store || self.output_exists(ctx) {
            return Ok(());
        }
        let mut schema = output_schema(ctx, &self.name)?;
        if schema.fields().is_empty() {
            let cached = self.inferred_schema.lock().clone();
            let query_schema = match cached {
                Some(s) => Some(s),
                None => self
                    .query_with_schema(ctx, &self.sql, self.logged(ctx).await?)
                    .await
                    .ok()
                    .map(|(_, s)| s),
            };
            if let Some(qs) = query_schema {
                schema = table_schema_of(&qs);
            }
        }
        if schema.fields().is_empty() {
            return Ok(());
        }
        let part = new_part(
            &self.name,
            PartKind::Append,
            Vec::new(),
            Vec::new(),
            Vec::new(),
        );
        let body = PartBody {
            inline: Some(RecordBatch::new_empty(schema.clone())),
            ids: None,
            schema: Some(schema),
            known: Vec::new(),
            yielded: None,
        };
        ctx.publisher.add_with(part, body)
    }

    async fn recorded_versions(&self, ctx: &Ctx) -> BTreeMap<String, u64> {
        let mut versions = BTreeMap::new();
        for t in &self.inputs {
            if self.live.contains(t) {
                if let Ok((h, _)) = ctx.control.head(t, None).await
                    && h.version > 0
                {
                    versions.insert(t.clone(), h.version);
                } else if let Some(v) = ctx.versions.borrow().get(t).copied().filter(|&v| v > 0) {
                    versions.insert(t.clone(), v);
                }
            } else if let Some(h) = ctx.lease.inputs.get(t) {
                versions.insert(t.clone(), h.version);
            }
        }
        versions
    }

    fn call_record(
        &self,
        ctx: &Ctx,
        status: CallStatus,
        version: Option<u64>,
        versions: BTreeMap<String, u64>,
    ) -> CallRecord {
        let mut cursor = serde_json::json!({
            "inputs": versions,
            "sql_key": self.sql_key().to_hex(),
        });
        if let Some(v) = version {
            cursor["version"] = serde_json::json!(v);
        }
        CallRecord {
            id: new_call_id(),
            job_id: ctx.job.clone(),
            op: self.name.clone(),
            call_key: self.identity_key,
            table: Some(self.name.clone()),
            status,
            rows_out: self.rows_out.load(Ordering::Relaxed),
            result_blob: None,
            cursor: Some(cursor.to_string()),
            base: None,
            rows_cached: 0,
            gpu_seconds: 0.0,
        }
    }

    async fn emit_streamed(&self, ctx: &Ctx, input: &str, r: RecordBatch) -> Result<()> {
        if r.num_rows() == 0 {
            return Ok(());
        }
        if self.may_repeat_ids() {
            let dup = {
                let mut seen = self.seen_ids.lock();
                strings(&r, "_id")
                    .into_iter()
                    .flatten()
                    .find(|id| !seen.insert(id.clone()))
            };
            if let Some(id) = dup {
                return Err(self.duplicate_id(ctx, &[id]));
            }
        }
        let edited = self.store && ctx.plan.live_tables.contains(input);
        let (changed, unchanged) = if edited {
            self.against_committed(ctx, r).await?
        } else {
            (r, Vec::new())
        };
        if !unchanged.is_empty() && self.should_replay_unchanged(ctx)? {
            for (frag_id, u) in unchanged {
                self.replay_batch(u, Some(fg_protocol::FragmentRef::Id(frag_id)))
                    .await?;
            }
        }
        if changed.num_rows() > 0 {
            self.emit(changed).await?;
        }
        Ok(())
    }

    async fn run_followed_round(&self, ctx: &Ctx) -> Result<()> {
        let Some(follow_mtx) = &self.follow else {
            return Ok(());
        };
        let mut follow = follow_mtx.lock().await;
        while let Some(versions) = follow.try_next() {
            let rows = self.compute(ctx).await?;
            if self.store {
                let n = self.replace(ctx, rows).await?;
                if n == 0 && self.open_self(ctx).await?.is_none() {
                    self.create_empty(ctx).await?;
                }
                self.out()?
                    .close_base(&self.name, crate::execution::publish::Trigger::Interval)
                    .await?;
                ctx.publisher.flush().await?;
            } else {
                let n = follow.emit_diff(ctx, self.out()?, &rows, None).await?;
                self.rows_out.fetch_add(n, Ordering::Relaxed);
            }
            let v = versions.values().copied().max().unwrap_or(0);
            self.out()?
                .send(Msg::marker(Kind::Settled(v), None), None)
                .await?;
        }
        Ok(())
    }
}

#[derive(Debug)]
struct LanceViewProvider {
    dataset: Arc<lance::Dataset>,
    schema: SchemaRef,
}

#[async_trait]
impl datafusion::datasource::TableProvider for LanceViewProvider {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn table_type(&self) -> datafusion::datasource::TableType {
        datafusion::datasource::TableType::Base
    }

    async fn scan(
        &self,
        _state: &dyn datafusion::catalog::Session,
        projection: Option<&Vec<usize>>,
        filters: &[datafusion::logical_expr::Expr],
        limit: Option<usize>,
    ) -> datafusion::common::Result<Arc<dyn datafusion::physical_plan::ExecutionPlan>> {
        let mut scan = self.dataset.scan();
        if let Some(p) = projection {
            let columns: Vec<&str> = p
                .iter()
                .map(|i| self.schema.field(*i).name().as_str())
                .collect();
            scan.project(&columns)?;
        }
        if let Some(filter) = filters
            .iter()
            .cloned()
            .reduce(datafusion::logical_expr::Expr::and)
        {
            scan.filter_expr(filter);
            scan.materialization_style(lance::dataset::scanner::MaterializationStyle::AllLate);
        }
        if let Some(n) = limit {
            scan.limit(Some(n as i64), None)?;
        }
        scan.create_plan().await.map_err(|e| {
            datafusion::error::DataFusionError::External(Box::new(Error::storage(e)))
        })
    }
}

fn table_schema_of(query_schema: &arrow::datatypes::Schema) -> SchemaRef {
    let mut fields = system_fields();
    for f in query_schema.fields() {
        if is_user_column(f.name()) && !fields.iter().any(|s| s.name() == f.name()) {
            fields.push(f.as_ref().clone().with_nullable(true));
        }
    }
    fields.push(arrow::datatypes::Field::new(KEY_COLUMN, key_type(), true));
    Arc::new(arrow::datatypes::Schema::new(fields))
}

#[async_trait]
impl Variant for ViewOp {
    async fn prepare(&self, ctx: &Ctx) -> Result<()> {
        if !ctx.plan.incremental_views.contains(&self.node_id) {
            return Ok(());
        }
        let Some(ds) = self.open_self(ctx).await? else {
            return Ok(());
        };
        if !self.inherits() && ds.schema().field("_pos").is_some() {
            let mut max_pos: i64 = -1;
            let mut s = read::scan(&ds, &["_pos".to_string()], None, Order::Any)?;
            while let Some(b) = s.try_next().await.map_err(Error::storage)? {
                for p in positions(&b) {
                    if let Some(&first) = p.first() {
                        max_pos = max_pos.max(first);
                    }
                }
            }
            if max_pos >= 0 {
                self.next_pos
                    .fetch_max((max_pos + 1) as u64, Ordering::SeqCst);
            }
        }
        if !ctx.plan.replay_views.contains(&self.node_id) {
            return Ok(());
        }
        self.replay_dataset(&ds, &HashSet::new()).await
    }

    async fn misses(
        &self,
        _ctx: &Ctx,
        rows: &RecordBatch,
        keys: &[StoredKey],
    ) -> Result<Vec<Unit>> {
        if rows.num_rows() == 0 {
            return Ok(Vec::new());
        }
        let (_, rows) = tagged(rows, self.inputs.first().map(String::as_str))?;
        Ok(vec![Unit {
            rows,
            keys: keys.to_vec(),
            kind: UnitKind::Rows,
        }])
    }

    async fn call(&self, ctx: &Ctx, unit: Unit) -> Result<Produced> {
        let started = std::time::Instant::now();
        let (input, rows) = tagged(&unit.rows, None)?;
        let mut results = Vec::new();
        if let Some(p) = &self.parents {
            let parent_table = self.parent_table().unwrap_or_default();
            let (pairs, childless) = {
                let mut idx = p.lock();
                if input == parent_table {
                    idx.add_parents(&rows)?
                } else {
                    (idx.children(&rows)?.into_iter().collect(), None)
                }
            };
            for (children, parents) in pairs {
                results.extend(self.join(ctx, Some(children), parents).await.transpose());
            }
            if let Some(parents) = childless {
                results.extend(self.join(ctx, None, parents).await.transpose());
            }
        } else if let Some(r) = self.run_rows(ctx, &input, &rows).await? {
            results.push(self.finish(ctx, r, Some(&rows), None));
        }
        // C1: edited rows of a listed editable table are checked against the committed view.
        let edited = self.store && ctx.plan.live_tables.contains(&input);
        let replay_unchanged = edited && self.should_replay_unchanged(ctx)?;
        let mut out = Vec::new();
        let mut unchanged_out = Vec::new();
        for r in results {
            let r = r?;
            if self.may_repeat_ids() {
                let dup = {
                    let mut seen = self.seen_ids.lock();
                    strings(&r, "_id")
                        .into_iter()
                        .flatten()
                        .find(|id| !seen.insert(id.clone()))
                };
                if let Some(id) = dup {
                    return Err(self.duplicate_id(ctx, &[id]));
                }
            }
            let (changed, unchanged) = if edited {
                self.against_committed(ctx, r).await?
            } else {
                (r, Vec::new())
            };
            if replay_unchanged && !unchanged.is_empty() {
                unchanged_out.extend(unchanged);
            }
            out.extend((changed.num_rows() > 0).then_some(changed));
        }
        for (frag_id, u) in unchanged_out {
            self.replay_batch(u, Some(fg_protocol::FragmentRef::Id(frag_id)))
                .await?;
        }
        let rows = match concat(&out)? {
            Some(r) if self.store => {
                let mut meta = r.schema().metadata().clone();
                meta.insert(crate::execution::stage::META_GIVEN_IDS.into(), "1".into());
                let fields = r.schema().fields().clone();
                Some(crate::execution::util::replace_schema(
                    r,
                    Arc::new(arrow::datatypes::Schema::new_with_metadata(fields, meta)),
                )?)
            }
            other => other,
        };
        self.rows_out.fetch_add(
            rows.as_ref().map_or(0, |r| r.num_rows() as u64),
            Ordering::Relaxed,
        );
        Ok(Produced {
            rows,
            seconds: started.elapsed().as_secs_f64(),
            ..Produced::empty()
        })
    }

    async fn take(&self, ctx: &Ctx, input: &str, msg: &Msg) -> Result<Option<Vec<Unit>>> {
        let streamed = self
            .arms()
            .iter()
            .any(|a| a.stream.as_deref() == Some(input))
            || self.parent_table().as_deref() == Some(input);
        match &msg.kind {
            Kind::Fresh | Kind::Replayed | Kind::Deleted if self.logs.contains_key(input) => {
                self.logs[input].push(msg)?
            }
            Kind::Fresh | Kind::Replayed if streamed => {
                if let Some(p) = &self.parents {
                    let parent_table = self.parent_table().unwrap_or_default();
                    let (pairs, childless) = {
                        let mut idx = p.lock();
                        if input == parent_table {
                            idx.add_parents(&msg.batch)?
                        } else {
                            (idx.children(&msg.batch)?.into_iter().collect(), None)
                        }
                    };
                    for (children, parents) in pairs {
                        if let Some(r) = self.join(ctx, Some(children), parents).await? {
                            self.emit_streamed(ctx, input, r).await?;
                        }
                    }
                    if let Some(parents) = childless
                        && let Some(r) = self.join(ctx, None, parents).await?
                    {
                        self.emit_streamed(ctx, input, r).await?;
                    }
                    return Ok(Some(Vec::new()));
                }
                if ctx.plan.follow {
                    if let Some(r) = self.run_rows(ctx, input, &msg.batch).await? {
                        let r = self.finish(ctx, r, Some(&msg.batch), None)?;
                        self.emit_streamed(ctx, input, r).await?;
                    }
                    return Ok(Some(Vec::new()));
                }
                let (_, rows) = tagged(&msg.batch, Some(input))?;
                return Ok(Some(vec![Unit {
                    rows,
                    keys: Vec::new(),
                    kind: UnitKind::Rows,
                }]));
            }
            Kind::Fresh | Kind::Replayed => {
                if ctx.plan.follow {
                    let ids = StringArray::from(strings(&msg.batch, "_id"));
                    for (i, a) in self.arms().iter().enumerate() {
                        if a.keyed.iter().any(|k| k == input)
                            && let Some(r) = self.rerun_keyed(ctx, i, &ids).await?
                        {
                            self.emit(r).await?;
                        }
                    }
                }
            }
            Kind::Deleted => self.deletes(ctx, input, &msg.batch).await?,
            Kind::ParentEnded { .. } => {
                let ended = match (&self.parents, ids_of(&msg.batch)) {
                    (Some(p), Some(ids)) => p.lock().ended(ids),
                    _ => None,
                };
                if let Some(parents) = ended
                    && let Some(r) = self.join(ctx, None, parents).await?
                {
                    self.emit(r).await?;
                }
            }
            Kind::Settled(v) => match &self.settles {
                Some(s) => {
                    s.mark(ctx.generation, input, *v);
                    self.run_followed_round(ctx).await?;
                }
                // Let `run_stage` queue `Settled` in order behind in-flight `Queued::Batch`es.
                None => return Ok(None),
            },
            Kind::Blobs => self.out()?.send(msg.clone(), None).await?,
            Kind::FragmentEnd { .. } | Kind::Cells { .. } => {}
        }
        Ok(Some(Vec::new()))
    }

    async fn end(&mut self, ctx: &Ctx, out: &Outlets) -> Result<()> {
        let mut result = if self.follow.is_some() {
            self.run_followed_round(ctx).await
        } else if self.set_based
            || self.live.is_empty()
            || self.arms().iter().all(|a| a.stream.is_none())
        {
            self.logs.values().for_each(|l| l.close());
            self.run_set(ctx).await.map(|_| ())
        } else {
            let mut r = self.run_fixed_arms(ctx).await;
            if r.is_ok()
                && self.may_repeat_ids()
                && self.rows_out.load(Ordering::Relaxed) > 0
                && self
                    .inputs
                    .iter()
                    .all(|t| ctx.lease.inputs.get(t).is_some_and(|h| h.version > 0))
            {
                r = self.check_unique(ctx).await;
            }
            if r.is_ok()
                && self.rows_out.load(Ordering::Relaxed) == 0
                && !ctx.plan.incremental_views.contains(&self.node_id)
            {
                r = self.create_empty(ctx).await;
            }
            r
        };
        if result.is_ok()
            && self.store
            && let Err(e) = out.close_base_quiet(&self.name).await
        {
            result = Err(e);
        }
        let status = match &result {
            Ok(()) => CallStatus::Succeeded,
            Err(Error::Cancelled) => CallStatus::Cancelled,
            Err(_) => CallStatus::Failed,
        };
        if self.store {
            let view_version = if matches!(status, CallStatus::Succeeded) {
                let _ = ctx.publisher.flush().await;
                match ctx.control.head(&self.name, None).await {
                    Ok((h, _)) if h.version > 0 => Some(h.version),
                    _ => ctx
                        .versions
                        .borrow()
                        .get(&self.name)
                        .copied()
                        .filter(|&v| v > 0),
                }
            } else {
                None
            };
            let versions = self.recorded_versions(ctx).await;
            let rec = self.call_record(ctx, status, view_version, versions);
            let now = fg_store::catalog::db::now_micros();
            let event = fg_store::system::CallEvent {
                id: rec.id.clone(),
                job: rec.job_id.clone(),
                op: rec.op.clone(),
                op_key: String::new(),
                call_key: Some(rec.call_key.to_hex()),
                partition: 0,
                worker: String::new(),
                attempt: 1,
                started: now,
                finished: Some(now),
                status: rec.status.as_str().to_string(),
                rows_in: 0,
                rows_out: rec.rows_out,
                rows_cached: 0,
                cursor: rec.cursor.clone(),
                gpu_seconds: 0.0,
                times: None,
                args: None,
            };
            if let Ok(rows) = fg_store::system::calls_rows(std::slice::from_ref(&event)) {
                ctx.publisher.record("calls_recent", rows);
            }
            ctx.publisher.call_end(rec);
        }
        self.out.take();
        result
    }
}

fn view_identity(ctx: &Ctx, node_id: &str) -> Result<Key> {
    let mut facts = BTreeMap::new();
    for n in &ctx.graph.nodes {
        let NodeKind::View { sql, params, .. } = &n.kind else {
            continue;
        };
        let Ok(mut stmt) = fg_store::sql::parse(sql) else {
            continue;
        };
        if !params.is_empty() && bind_params(&mut stmt, &Params::Named(params.clone())).is_err() {
            continue;
        }
        let shape = ref_shape(&stmt);
        facts.insert(
            n.id.clone(),
            ViewFacts {
                normalized: normalized_sql(&stmt),
                passes_through: params.is_empty()
                    && shape.is_some_and(|r| r.columns.is_none() && r.filter.is_none()),
                ..Default::default()
            },
        );
    }
    let view_index = GraphIndex::new(&ctx.graph)?.with_views(facts);
    let versions = ctx
        .lease
        .inputs
        .iter()
        .map(|(t, h)| (t.clone(), h.version))
        .collect();
    let inputs = Inputs {
        versions,
        limit: ctx.plan.limit,
        listed: ctx.plan.listed.clone(),
        live_tables: ctx.plan.live_tables.clone(),
        ..Default::default()
    };
    Ok(Identities::new(&view_index, &inputs).node(node_id))
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::ArrayRef;

    fn batch(cols: &[(&str, Vec<Option<&str>>)]) -> RecordBatch {
        RecordBatch::try_from_iter(
            cols.iter()
                .map(|(n, v)| (*n, Arc::new(StringArray::from(v.clone())) as ArrayRef)),
        )
        .unwrap()
    }

    #[test]
    fn children_wait_for_their_parent_and_join_once_it_comes() {
        let mut idx = ParentIndex::new("p".into(), true);
        let kids = batch(&[
            ("_id", vec![Some("c1"), Some("c2")]),
            ("_parent", vec![Some("a"), Some("b")]),
        ]);
        assert!(idx.children(&kids).unwrap().is_none());
        let (pairs, childless) = idx.add_parents(&batch(&[("_id", vec![Some("a")])])).unwrap();
        assert!(childless.is_none());
        assert_eq!(pairs.len(), 1);
        let (c, p) = &pairs[0];
        assert_eq!(strings(c, "_id"), vec![Some("c1".to_string())]);
        assert_eq!(strings(p, "_id"), vec![Some("a".to_string())]);
        // `ParentEnded` arriving before the parent row still joins waiting children.
        assert!(idx.ended(&StringArray::from(vec!["b"])).is_none());
        let (pairs, childless) = idx.add_parents(&batch(&[("_id", vec![Some("b")])])).unwrap();
        assert!(childless.is_none());
        assert_eq!(pairs.len(), 1);
        assert_eq!(strings(&pairs[0].0, "_id"), vec![Some("c2".to_string())]);
        assert_eq!(strings(&pairs[0].1, "_id"), vec![Some("b".to_string())]);
    }

    #[test]
    fn a_childless_parent_goes_out_on_parent_ended_under_a_left_join() {
        let mut idx = ParentIndex::new("p".into(), true);
        idx.add_parents(&batch(&[("_id", vec![Some("a"), Some("b")])]))
            .unwrap();
        let kids = batch(&[("_id", vec![Some("c1")]), ("_parent", vec![Some("a")])]);
        idx.children(&kids).unwrap().unwrap();
        let out = idx.ended(&StringArray::from(vec!["a", "b"])).unwrap();
        assert_eq!(strings(&out, "_id"), vec![Some("b".to_string())]);
        assert!(idx.parents.is_empty());
        // `ParentEnded` arriving before a childless parent emits it when the parent arrives.
        assert!(idx.ended(&StringArray::from(vec!["c"])).is_none());
        let (pairs, childless) = idx.add_parents(&batch(&[("_id", vec![Some("c")])])).unwrap();
        assert!(pairs.is_empty());
        assert_eq!(
            strings(&childless.unwrap(), "_id"),
            vec![Some("c".to_string())]
        );
        let mut inner = ParentIndex::new("p".into(), false);
        inner
            .add_parents(&batch(&[("_id", vec![Some("a")])]))
            .unwrap();
        assert!(inner.ended(&StringArray::from(vec!["a"])).is_none());
    }

    #[test]
    fn tags_round_trip() {
        let b = batch(&[("_id", vec![Some("x")])]);
        let (_, tagged_b) = tagged(&b, Some("t")).unwrap();
        let (input, back) = tagged(&tagged_b, None).unwrap();
        assert_eq!(input, "t");
        assert!(back.schema().metadata().is_empty());
    }
}
