//! Fact phases of planning (core-model §5, F1 and F2), from the catalog and the head cache, never
//! row data. The head cache holds each table's head and stored schema; rounds advance it, edits forget
//! it, so a warm rerun costs one catalog transaction (docs/requests.md `run.warm`). A lease is skipped
//! when every live fragment covers its columns under their recipe keys from what they read now.

use crate::jobs::ControlError;
use arrow_schema::{Schema, SchemaRef};
use fg_logic::ir::{GraphSpec, Name, Node, Selection};
use fg_logic::refuse::{self, Facts, Recorded};
use fg_model::fleet::Op;
use fg_model::ids::{FileId, JobId, Key, TableId};
use fg_model::record::{Coverage, File, Job, JobState, Recipe};
use fg_model::rpc::{Submit, WorkerDef};
use fg_model::wire::{Env, Lease, LeaseState, LiveInput, RunRef, Work};
use fg_model::{Error, Result};
use fg_store::catalog::Catalog;
use fg_store::sql::Params;
use fg_store::tables::Change;
use fg_store::{objstore::Store, sql, system};
use lance::deps::datafusion::prelude::SessionContext;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::{Arc, Mutex};

/// A planned job: what runs, what is read, and the fixed input versions.
#[derive(Debug)]
pub struct Plan {
    pub graph: GraphSpec,
    pub selection: Selection,
    /// Each existing table the graph names, with its head at planning.
    pub heads: BTreeMap<String, (TableId, Option<u64>)>,
    /// The user tables each view reads.
    pub views: BTreeMap<String, BTreeSet<String>>,
}

pub async fn plan(
    store: &Store,
    catalog: &Catalog,
    cache: &HeadCache,
    ir: &[u8],
    opts: Option<&fg_model::rpc::RunOptions>, // None: a definition's check, where every node would run
) -> Result<Plan, ControlError> {
    let mut graph = GraphSpec::decode(ir)?;
    let ctx = sql::context(store, catalog).await?;
    let mut facts = Facts::default();
    let mut names = BTreeSet::new();
    for (name, node) in graph.nodes.iter_mut() {
        names.extend(name.table().map(String::from));
        match (name, node) {
            (Name::Writer { source, .. }, _) => drop(names.insert(source.clone())),
            (_, n @ (Node::Value { .. } | Node::Rows { .. } | Node::Actor { .. } | Node::Column { .. })) => {
                names.extend(n.streams().into_iter().map(String::from));
                if let Node::Rows { over: Some(over), .. } = n {
                    names.insert(over.clone());
                }
            }
            (Name::View(v), Node::View { sql, params }) => {
                *sql = sql::canonical(sql, &Params::from_json(params)?)?; // its identity
                let reads = fg_store::classify::view_reads(sql, &Params::None, &ctx)?;
                names.extend(reads.iter().cloned());
                facts.view_reads.insert(v.clone(), reads);
            }
            _ => {}
        }
    }
    let mut heads = BTreeMap::new();
    for name in names {
        // A view's pinned read, `table@v`: that table at version `v`.
        let (table, pin) = name.split_once('@').map_or((&name[..], None), |(t, v)| (t, Some(v)));
        // A system dataset no round has written yet: created now, so a view over it plans.
        let system = [system::ERRORS, system::CALLS, system::LOGS].contains(&table);
        let t = match catalog.table_id(table).await? {
            Some(t) => t,
            None if system => system::system_table(catalog, table).await?,
            None => continue,
        };
        let head = match pin {
            Some(v) => Some(sql::version(catalog, t, table, v).await?),
            None => catalog.head(t).await?,
        };
        heads.insert(name.clone(), (t, head));
        for r in catalog.recipes(t).await? {
            let column = Name::Column { table: name.clone(), column: r.column_name.clone() };
            facts.outputs.insert(column, r.op_key);
            let sampled = crate::options::sampled(catalog, &r, head).await?;
            let recorded = if sampled { Recorded::Sampled(r.op_key) } else { Recorded::Computed(r.op_key) };
            facts.columns.insert((name.clone(), r.column_name), recorded);
        }
    }
    // The schemas in one parallel round: each may read its table's manifest.
    let schemas = heads.iter().map(|(name, &(t, head))| cache.schema(&ctx, t, name, head));
    for ((name, _), schema) in heads.iter().zip(futures::future::try_join_all(schemas).await?) {
        let types = schema.fields().iter().map(|f| (f.name().clone(), f.data_type().to_string()));
        facts.schemas.insert(name.clone(), types.collect());
        for f in schema.fields() {
            facts.columns.entry((name.clone(), f.name().clone())).or_insert(Recorded::Input);
        }
    }
    let Some(opts) = opts else {
        let selection = Selection { run: graph.nodes.keys().cloned().collect(), ..Selection::default() };
        refuse::check(&graph, &selection, &facts)?;
        fg_logic::shape::writers(&graph, &facts)?; // a definition's writers agree with the saved ones
        return Ok(Plan { graph, selection, heads, views: facts.view_reads });
    };
    for (name, node) in graph.nodes.iter_mut() {
        if let (Name::Writer { table, source }, Node::Writer { rank, .. }) = (name, node)
            && let Some((t, _)) = heads.get(table)
        {
            *rank = Some(catalog.rank(*t, source).await?);
        }
    }
    fg_store::classify::check_views(store, catalog, &graph, &|t| heads.get(t).map(|h| h.0)).await?;
    let mut selection =
        graph.select_stored(|t| heads.get(t).is_some_and(|h| h.1.is_some()), &facts.view_reads);
    fg_logic::loops::include(&mut selection, &fg_logic::loops::components(&graph, &facts.view_reads));
    facts.outputs.extend(crate::options::expanded_by(catalog, &graph).await?);
    facts.outputs.extend(crate::resume::streamed_by(catalog, &graph).await?);
    refuse::check(&graph, &selection, &facts)?;
    fg_logic::shape::check(&graph, &selection, opts, &facts)?;
    crate::options::keep(catalog, &graph, &selection, opts, &facts.outputs).await?;
    Ok(Plan { graph, selection, heads, views: facts.view_reads })
}

/// Head and stored schema per table.
#[derive(Default)]
pub struct HeadCache(Mutex<HashMap<TableId, (u64, SchemaRef)>>);

impl HeadCache {
    /// The schema of `name` at `head`: cached, or read once through the SQL provider.
    pub async fn schema(
        &self,
        ctx: &SessionContext,
        t: TableId,
        name: &str,
        head: Option<u64>,
    ) -> Result<SchemaRef> {
        if let Some((_, schema)) = self.0.lock().unwrap().get(&t).filter(|(v, _)| Some(*v) == head) {
            return Ok(schema.clone());
        }
        let table = ctx.table_provider(sql::table_ref(name)).await;
        let schema = table.map_err(|e| Error::Failed(format!("table {name}: {e}")))?.schema();
        if let Some(v) = head {
            self.0.lock().unwrap().insert(t, (v, schema.clone()));
        }
        Ok(schema)
    }

    /// The stored schema of `t` (a table with rows): cached, which rounds and edits keep
    /// current, or read once through the SQL provider.
    pub async fn stored(&self, store: &Store, catalog: &Catalog, t: TableId) -> Result<SchemaRef> {
        if let Some((_, schema)) = self.0.lock().unwrap().get(&t) {
            return Ok(schema.clone());
        }
        let table = catalog.tables().await?.into_iter().find(|x| x.id == t);
        let name = table.ok_or_else(|| Error::NotFound(format!("table {t:?}")))?.name;
        self.schema(&sql::context(store, catalog).await?, t, &name, catalog.head(t).await?).await
    }

    /// A round committed `changes`, moving each table to the head in `heads`.
    pub fn committed(&self, changes: &[Change], heads: &BTreeMap<TableId, u64>) {
        let mut cache = self.0.lock().unwrap();
        for c in changes {
            let Some(head) = heads.get(&c.table) else { continue };
            let Some((v, schema)) = cache.get_mut(&c.table) else { continue };
            let schemas = c.files.iter().map(|f| f.schema.as_ref().clone());
            match Schema::try_merge(std::iter::once(schema.as_ref().clone()).chain(schemas)) {
                Ok(merged) => (*v, *schema) = (*head, Arc::new(merged)),
                Err(_) => _ = cache.remove(&c.table),
            }
        }
    }

    /// An edit or a definition changed `t` outside a round.
    pub fn forget(&self, t: TableId) {
        self.0.lock().unwrap().remove(&t);
    }
}

/// The columns and recipe keys a lease writes, if it writes only computed columns.
pub fn columns_of(graph: &GraphSpec, names: &[Name]) -> Option<Vec<(String, Key)>> {
    let column = |n: &Name| match (n, graph.nodes.get(n)?) {
        (Name::Column { column, .. }, Node::Column { op, constants, params, .. }) => {
            let binding = fg_logic::keys::binding(params.values());
            Some((column.clone(), fg_logic::keys::recipe_key(&op.op_key, &constants.0, &binding)))
        }
        _ => None,
    };
    names.iter().map(column).collect()
}

/// The Lance version under each head (O-D1): a round that writes cells only moves the catalog
/// version, not the Lance one, so a reader opens the dataset at this version, not at the head.
pub async fn lance(
    catalog: &Catalog,
    heads: &[(String, TableId, Option<u64>)],
) -> Result<Vec<(TableId, u64)>> {
    let mut out = vec![];
    for (_, t, v) in heads {
        let Some(v) = *v else { continue };
        let lance = match catalog.head_row(*t).await? {
            Some(h) if h.version == v => Some(h.lance),
            _ => {
                let after = catalog.versions_after(*t, v.saturating_sub(1)).await?;
                after.into_iter().find(|r| r.version == v).map(|r| r.lance)
            }
        };
        out.extend(lance.map(|l| (*t, l)));
    }
    Ok(out)
}

/// The op keys of the columns, rows and values a lease computes: cell runs and chains are found by them.
pub fn op_keys(graph: &GraphSpec, names: &[Name]) -> Vec<Key> {
    names.iter().filter_map(|n| crate::options::op_of(graph, n)).map(|o| o.op_key).collect()
}

/// Whether every live fragment of a table has coverage of each `(column, recipe key)`, computed
/// from what the column reads now (`keep::reads`).
pub fn covered(files: &[File], coverage: &[Coverage], columns: &[(String, Key)], recipes: &[Recipe]) -> bool {
    lacking(files, coverage, columns, recipes).is_empty()
}

/// The live fragments of `fs` lacking `covered`'s coverage of one of `columns`.
pub fn lacking(fs: &[File], cov: &[Coverage], columns: &[(String, Key)], rs: &[Recipe]) -> Vec<FileId> {
    let by: HashMap<(FileId, &str), &Coverage> =
        cov.iter().map(|c| ((c.fragment, c.column_name.as_str()), c)).collect();
    let covers = |f: FileId, (column, key): &(String, Key)| {
        let Some(c) = by.get(&(f, column.as_str())) else { return false };
        c.recipe == *key && c.files_read == fg_store::keep::reads(column, f, rs, fs)
    };
    let fragments = fs.iter().filter(|f| f.column_name.is_none()).map(|f| f.id);
    fragments.filter(|f| !columns.iter().all(|c| covers(*f, c))).collect()
}

/// What the stages of a lease on `table` read at V: the files and recipes of every input, the
/// coverage of the columns it writes, the cache runs of its op keys and the `_id` runs of `table`.
pub async fn lease_state(
    catalog: &Catalog,
    table: TableId,
    heads: &[(String, TableId, Option<u64>)],
    columns: &[(String, Key)],
    op_keys: &[Key],
) -> Result<LeaseState> {
    let (mut state, mut unborn) = (LeaseState::default(), vec![]);
    for (_, t, v) in heads {
        // An input made in this job: a 1→N op over it reads its recipes (`read_recipes`), last.
        let Some(v) = v else {
            unborn.extend(catalog.recipes(*t).await?);
            continue;
        };
        let files = catalog.files(*t, *v).await?;
        if *t == table {
            state.id_runs = files.iter().filter(|f| f.column_name.is_none()).map(RunRef::of).collect();
            let writes: BTreeSet<&str> = columns.iter().map(|c| c.0.as_str()).collect();
            let coverage = catalog.coverage(table).await?.into_iter();
            state.coverage.extend(coverage.filter(|c| writes.contains(c.column_name.as_str())));
        }
        let recipes = catalog.recipes(*t).await?;
        if *t != table {
            // What 1→N ops expanded of an input, under their Rows names (`Part::expanded`): not its columns.
            let column = |c: &Coverage| recipes.iter().any(|r| r.column_name == c.column_name);
            state.coverage.extend(catalog.coverage(*t).await?.into_iter().filter(|c| !column(c)));
        }
        state.files.extend(files);
        let declared = fg_store::keep::declared(catalog, &recipes).await?;
        state.declared.extend(declared.into_iter().map(|(c, f)| (*t, c, f)));
        state.recipes.extend(recipes);
    }
    state.recipes.extend(unborn);
    let mut keys: BTreeSet<Key> = op_keys.iter().copied().collect();
    for &key in op_keys {
        let kept = catalog.keeps(key).await?;
        keys.extend(&kept);
        state.keeps.extend(Some((key, kept)).filter(|k| !k.1.is_empty()));
    }
    for key in keys {
        // Cell runs only: the node reads a hit as a cell run (1→N runs in fragments: N-cell item 10).
        let cells = catalog.cell_runs(&[key]).await?.into_iter().filter(|f| f.column_name.is_some());
        state.cache.push((key, cells.map(|f| RunRef::of(&f)).collect()));
    }
    Ok(state)
}
/// The `fg.ops` rows of the ops `submit` runs, as its client walked them, defined now by `job`.
pub fn ops(submit: &Submit, job: JobId) -> Vec<Op> {
    let row = |o: &Op| Op { defined_in_job: Some(job), defined: crate::jobs::now(), ..o.clone() };
    submit.meta.ops.iter().map(row).collect()
}

/// The `fg.jobs` record of a running job: its code, inputs at their lease versions, targets,
/// options and workers.
pub fn describe(id: JobId, submit: &Submit, plan: &Plan, names: &[&Name]) -> Job {
    let json = |v: serde_json::Value| v.to_string();
    let meta = &submit.meta;
    let named = names.iter().map(|n| match n {
        Name::Column { table, column } => format!("{table}.{column}"),
        n => n.table().unwrap_or_default().to_owned(),
    });
    let wanted = if meta.targets.is_empty() { named.collect() } else { meta.targets.clone() };
    let inputs = plan.heads.iter().map(|(n, (_, v))| serde_json::json!({"table": n, "version": v}));
    Job {
        name: submit.options.name.clone(),
        git_commit: meta.git_commit.clone(),
        git_dirty_hash: meta.git_dirty_hash.clone(),
        bundle: meta.bundle.clone(),
        client_host: meta.client_host.clone(),
        ir: String::from_utf8(submit.ir.clone()).ok(),
        targets: json(wanted.into()),
        inputs: json(inputs.collect()),
        options: json(serde_json::to_value(&submit.options).unwrap_or_default()),
        workers: json(serde_json::to_value(&submit.workers).unwrap_or_default()),
        ..record(id, JobState::Running, crate::jobs::now())
    }
}

/// Tables `names` stream, view, copy or expand that another lease of its job writes: read live (O-D5).
pub fn live_inputs(
    plan: &Plan,
    names: &[Name],
    outputs: &BTreeMap<String, TableId>,
    own: TableId,
) -> Vec<LiveInput> {
    let streams = names.iter().filter_map(|n| plan.graph.nodes.get(n)).flat_map(|n| {
        let over = if let Node::Rows { over, .. } = n { over.as_deref() } else { None }; // an expand's input
        n.streams().into_iter().chain(over)
    });
    // A view reads the tables its SQL names: an output of this job is followed from its writer.
    let views = names.iter().filter_map(|n| if let Name::View(v) = n { plan.views.get(v) } else { None });
    let copied = names.iter().filter_map(|n| match n {
        Name::Writer { source, .. } => Some(source.as_str()),
        _ => None,
    });
    let streamed: BTreeSet<&str> = streams.chain(views.flatten().map(String::as_str)).chain(copied).collect();
    // A loop component's lease writes every member table: its members read each other inside it.
    let mine: BTreeSet<&str> = names.iter().filter_map(Name::table).collect();
    let live = streamed.into_iter().filter(|t| !mine.contains(t)).filter_map(|t| outputs.get(t));
    let live = live.filter(|t| **t != own);
    live.map(|&table| LiveInput { table, ordered: true, producers: vec![] }).collect()
}

/// Folds each loop component's targets into its first member's: one lease writes every member
/// table, so the members read each other in it and its parts commit together (core-model §5).
pub(crate) fn fold_loops(plan: &Plan, targets: &mut Vec<crate::jobs::Target>) {
    for members in fg_logic::loops::components(&plan.graph, &plan.views) {
        let tables: BTreeSet<&str> = members.iter().filter_map(Name::table).collect();
        let at: Vec<usize> =
            (0..targets.len()).filter(|&i| tables.contains(targets[i].table.as_str())).collect();
        // The lease's table is its columns' table: its Cell driver computes on the lease's table.
        let column = |i: &&usize| targets[**i].names.iter().any(|n| matches!(n, Name::Column { .. }));
        at.iter().find(column).into_iter().for_each(|&i| targets.swap(at[0], i));
        for &i in at.iter().skip(1).rev() {
            let mut t = targets.remove(i);
            targets[at[0]].names.append(&mut t.names);
            targets[at[0]].also.push(t);
        }
    }
}

/// The tables `lease` writes: its table, and the other member tables of a loop component's lease.
pub fn writes(lease: &Lease) -> Vec<TableId> {
    let Work::Graph(ir) = &lease.work else { return vec![lease.table] };
    let Ok(ir) = fg_logic::ir::LeaseIr::decode(ir) else { return vec![lease.table] };
    let tables: Vec<&str> =
        ir.run.iter().filter_map(|n| fg_logic::loops::output_table(&ir.graph, n)).collect();
    let named = |h: &&(String, TableId, Option<u64>)| tables.contains(&h.0.as_str());
    let out = lease.heads.iter().filter(named).map(|h| h.1).chain([lease.table]);
    out.collect::<BTreeSet<_>>().into_iter().collect()
}

/// A lease's environment: the job's bundle and lock, and the workers that list one of its ops.
pub fn env(graph: &GraphSpec, names: &[Name], submit: &Submit) -> Env {
    let op = |n: &Name| Some(crate::op_spec(graph.nodes.get(n)?)?.name.as_str());
    let ops: Vec<&str> = names.iter().filter_map(op).collect();
    let runs = |w: &&WorkerDef| w.ops.iter().any(|l| ops.contains(&l.op.as_str()));
    let workers = submit.workers.iter().filter(runs).cloned().collect();
    let own = names.iter().filter_map(Name::table).find_map(|t| submit.meta.bundles.get(t));
    let (bundle, lock) = (own.or(submit.meta.bundle.as_ref()).cloned(), submit.meta.lock);
    Env { bundle, lock, workers, ..Env::default() }
}

/// The `fg.jobs` record of a job.
pub fn record(id: JobId, status: JobState, submitted: fg_model::record::Time) -> Job {
    let (finished, started) = (
        crate::jobs::terminal(status).then(crate::jobs::now),
        (status != JobState::Queued).then_some(submitted),
    );
    let mut job = Job { id, status, submitted, started, finished, project_id: 1, ..Job::default() };
    (job.targets, job.inputs, job.options, job.workers) =
        ("[]".into(), "[]".into(), "{}".into(), "[]".into());
    job
}

/// The catalog edits of job `record` and of its ops not recorded yet (`fg.ops` only adds rows).
pub(crate) async fn job_edits(cx: &Catalog, record: &Job, submit: &Submit) -> Result<crate::blocks::Edits> {
    use fg_store::reconcile::{CatalogEdit as E, PROJECT};
    let new =
        futures::future::try_join_all(ops(submit, record.id).into_iter().map(|o| async {
            Ok::<_, Error>(cx.op(o.op_key).await?.is_none().then_some((PROJECT, E::Op(o))))
        }));
    Ok(std::iter::once((PROJECT, E::Job(record.clone()))).chain(new.await?.into_iter().flatten()).collect())
}
