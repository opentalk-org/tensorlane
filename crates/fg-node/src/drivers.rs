//! Stored-view driver setup, worker slots, rank env, and stored-row voiding.

use crate::cell::ADDR;
use crate::engine::{Driver, Lease, Node, Sink};
use crate::env::{EnvSpec, Held, Launch};
use crate::host::Host;
use crate::procs::{Slots, Start};
use crate::spill::Spill;
use crate::stored::{LazyView, Pending};
use crate::zset::df;
use arrow_array::{cast::AsArray, types::UInt64Type};
use arrow_schema::SchemaRef;
use fg_logic::ir::{LeaseIr, Name, OpSpec};
use fg_model::ids::{FileId, Pos, PosRange, TableId};
use fg_model::record::{File, Recipe};
use fg_model::wire::{Env, Msg};
use fg_model::{Error, Result};
use fg_store::objstore::Store;
use futures::StreamExt;
use lance::deps::datafusion::catalog::TableProvider;
use std::path::Path;
use std::sync::Arc;

pub(crate) async fn view(
    node: &Node,
    lease: &Lease,
    ir: &LeaseIr,
    dir: &Path,
) -> Result<Vec<Box<dyn Driver>>> {
    let mut out: Vec<Box<dyn Driver>> = vec![];
    let views = ir.run.iter().filter_map(|n| match (n, ir.graph.nodes.get(n)) {
        (Name::View(v), Some(fg_logic::ir::Node::View { sql, params })) => Some((v, sql, params)),
        _ => None,
    });
    for (idx, (v, sql, params)) in views.enumerate() {
        let mine = lease.heads.iter().find(|h| h.0 == *v).map_or(lease.table, |h| h.1);
        let sql = &fg_store::sql::rewrite(sql, &fg_store::sql::Params::from_json(params)?)?;
        let (ctx, mut live, mut tables) = (crate::zset::session(), vec![], vec![]);
        let datasets = Arc::new(lance::deps::datafusion::catalog::MemorySchemaProvider::new());
        ctx.catalog("datafusion")
            .expect("the default catalog")
            .register_schema("fg", datasets)
            .map_err(df)?;
        let statement = ctx.state().sql_to_statement(sql, &Default::default()).map_err(df)?;
        for r in ctx.state().resolve_table_references(&statement).map_err(df)? {
            let name = &r.schema().map_or(r.table().to_owned(), |s| format!("{s}.{}", r.table()))[..];
            let head = lease.heads.iter().find(|h| h.0 == name);
            let &(_, t, head) =
                head.ok_or_else(|| Error::Invalid(format!("the lease has no head of {name}")))?;
            let at = (t, lance(lease, name).or(head));
            let (state, store) = (&lease.state, &node.store);
            let read = |f: &&File| {
                f.table_id == t
                    && head.is_none_or(|v| f.version <= v && f.retired.is_none_or(|r| r as u64 > v))
            };
            let files = state.files.iter().filter(read).cloned().collect();
            let recipes = state.recipes.iter().filter(|r| r.table_id == t).cloned().collect();
            let declared =
                state.declared.iter().filter(|d| d.0 == t).map(|d| (d.1.clone(), d.2.clone())).collect();
            let followed = lease.inputs.is_empty()
                || lease.options.follow
                || lease.inputs.iter().any(|i| i.table == t)
                || ir.run.iter().any(|n| fg_logic::loops::output_table(&ir.graph, n) == Some(name));
            match followed && !name.contains('@') && (lease.options.follow || !name.starts_with("fg.")) {
                true => live.push((name.to_owned(), schema(store, at, (files, recipes), &declared).await?)),
                false => {
                    let fixed = fg_store::tables::provider(store, t, at.1, files, recipes, &declared).await?;
                    let fixed =
                        if name.starts_with("fg.") { fg_store::system::full(name, fixed)? } else { fixed };
                    drop(ctx.register_table(r.clone(), fixed).map_err(df)?)
                }
            }
            tables.extend(live.last().filter(|l| l.0 == name).map(|_| t));
        }
        let vdir = dir.join(format!("v{idx}"));
        std::fs::create_dir_all(&vdir).map_err(df)?;
        let local = object_store::local::LocalFileSystem::new_with_prefix(&vdir).map_err(df)?;
        let store = Store::new(Arc::new(local), &format!("file://{}", vdir.display()))?;
        let spill = Spill { store, dir: "spill".into(), budget: crate::view::BUDGET };
        let (sql, block, held) = (sql.clone(), lease.blocks.start, (vec![], 0));
        let own = before(node, lease, mine).await?;
        let finite = (!lease.options.follow).then_some(vdir);
        let has_value = ir.run.iter().any(|n| matches!(n, Name::Value(_)));
        let incr = (!lease.options.follow && !lease.state.view_since.is_empty() && !has_value)
            .then(|| {
                let (name, _, Some(head)) = lease.heads.iter().find(|h| h.1 == mine)? else { return None };
                let own_lance = lance(lease, name).unwrap_or(*head);
                let own_files = lease.state.files.iter().filter(|f| f.table_id == mine).cloned().collect();
                let heads = lease
                    .heads
                    .iter()
                    .filter_map(|(n, t, v)| Some((*t, (*v)?, lance(lease, n).unwrap_or((*v)?))))
                    .collect();
                Some(crate::incr::IncrSeed {
                    store: node.store.clone(),
                    own: (mine, own_lance, own_files),
                    heads,
                    since: lease.state.view_since.clone(),
                    live_edges: lease.inputs.iter().map(|i| i.table).collect(),
                    files: lease.state.files.clone(),
                    recipes: lease.state.recipes.clone(),
                    keeps: lease.state.keeps.iter().cloned().collect(),
                })
            })
            .flatten();
        let pending = Some(Pending { ctx, sql, live, block, spill, held, own, finite, incr });
        let mut lazy = LazyView { tables, pending, built: None, writes: Some(mine) };
        lazy.build(false).await?;
        out.push(Box::new(lazy));
    }
    Ok(out)
}

fn lance(lease: &Lease, name: &str) -> Option<u64> {
    lease
        .heads
        .iter()
        .filter(|h| h.2.is_some())
        .zip(&lease.lance)
        .find(|(h, _)| h.0 == name)
        .map(|(_, l)| l.1)
}

async fn before(node: &Node, lease: &Lease, t: TableId) -> Result<Option<Arc<dyn TableProvider>>> {
    let Some((name, _, Some(head))) = lease.heads.iter().find(|h| h.1 == t) else { return Ok(None) };
    let (lance, state) = (lance(lease, name).unwrap_or(*head), &lease.state);
    let files = state.files.iter().filter(|f| f.table_id == t).cloned().collect();
    let recipes = state.recipes.iter().filter(|r| r.table_id == t).cloned().collect();
    Ok(Some(fg_store::tables::addressed_provider(&node.store, t, Some(lance), files, recipes).await?))
}

async fn schema(
    store: &Store,
    (t, lance): (TableId, Option<u64>),
    (files, r): (Vec<File>, Vec<Recipe>),
    declared: &std::collections::BTreeMap<String, String>,
) -> Result<Option<SchemaRef>> {
    let first = files.iter().find(|f| f.id == f.fragment && f.retired.is_none()).map(|f| f.id);
    let (Some(v), Some(first)) = (lance, first) else { return Ok(None) };
    let s = fg_store::tables::fragment_schema(store, t, v, first, files, r, declared).await?;
    Ok(Some(s).filter(|s| s.fields().iter().all(|f| !crate::feed::live::untyped(f.data_type()))))
}

pub(crate) fn under(rank: i64, r: PosRange) -> PosRange {
    let prefixed = |p: Pos| Pos([&[rank][..], &p.0].concat());
    PosRange { lo: prefixed(r.lo), hi: Some(r.hi.map(prefixed).unwrap_or(Pos(vec![rank + 1]))) }
}

pub(crate) async fn slots(
    node: &Node,
    lease: &Lease,
    op: &OpSpec,
    n: usize,
    warm: bool,
) -> Result<Slots<'static>> {
    if let Err(refused) = node.host.guard.admit(&op.name, &op.op_key) {
        return refusing(refused.to_string()).await;
    }
    let slots = worker_slots(node, lease, op, n, warm).await?.op(&op.name);
    if let Some(init) = crate::stamp::init(op)? {
        slots.instance(init.instance, init);
    }
    Ok(slots)
}

async fn worker_slots(
    node: &Node,
    lease: &Lease,
    op: &OpSpec,
    n: usize,
    warm: bool,
) -> Result<Slots<'static>> {
    let def = crate::env::select(&lease.env.workers, &op.name)?;
    let lazy = !matches!(EnvSpec::parse(def.and_then(|d| d.env.as_deref()))?, EnvSpec::Client);
    let name = def.map(|d| d.name.clone()).or_else(|| op.exec.profile.as_ref().map(|_| op.name.clone()));
    let (host, client, ranks) = (node.host.clone(), node.procs.interpreter(&op.lang), ranks(&lease.region));
    let env = (node.store.clone(), lease.env.clone(), op.clone(), client, ranks);
    let at: Arc<Launched> = Arc::new((host.clone(), env, tokio::sync::OnceCell::new()));
    if !lazy && warm {
        launched(&at).await?;
    }
    let (procs, lang) = (node.procs.clone(), op.lang.clone());
    let start: Start = Box::new(move || {
        let (procs, lang, at) = (procs.clone(), lang.clone(), at.clone());
        Box::pin(async move { procs.take_in(&lang, &launched(&at).await?).await })
    });
    let slots = Slots::starting(n.max(1), usize::from(!lazy && warm), start)
        .depth(op.exec.concurrency.max(1) * 4)
        .blobs(node.store.clone(), node.puts.clone())
        .tmp(host.tmp.clone())
        .pooled(node.procs.clone());
    Ok(slots.gate(host.gate.clone()).scaled(node.procs.shared.clone(), name))
}

type Launched = (
    Arc<Host>,
    (Store, Env, OpSpec, String, Vec<(String, String)>),
    tokio::sync::OnceCell<(Launch, Vec<Held>)>,
);

async fn launched((host, (store, env, op, client, ranks), once): &Launched) -> Result<Launch> {
    let launch = || async {
        let (mut launch, held) = host.launch(store, env, op, client).await?;
        launch.vars.extend(ranks.iter().cloned());
        Ok::<_, Error>((launch, held))
    };
    Ok(once.get_or_try_init(launch).await?.0.clone())
}

async fn refusing(why: String) -> Result<Slots<'static>> {
    let (slot, worker) = fg_link::pair(fg_link::Carrier::Mem(Default::default())).await?;
    tokio::spawn(async move {
        while let Some(call) = worker.accept().await {
            let message = why.clone();
            tokio::spawn(async move {
                drop(call.recv().await);
                drop(
                    call.send(Msg::Error {
                        type_name: "PermissionDenied".into(),
                        message,
                        traceback: String::new(),
                    })
                    .await,
                );
            });
        }
    });
    Ok(Slots::over(vec![slot]))
}

pub(crate) fn ranks(region: &fg_model::wire::Region) -> Vec<(String, String)> {
    let (Some((rank, world)), Some(master)) = (region.rank, region.peers.first()) else { return vec![] };
    let host = |p: &String| p.rsplit_once(':').map_or(p.clone(), |(h, _)| h.to_string());
    let mine = region.peers.get(rank as usize).map(host);
    let local = region.peers[..rank as usize].iter().filter(|p| Some(host(p)) == mine).count();
    let (addr, port) = master.rsplit_once(':').unwrap_or((master, ""));
    [
        ("RANK", rank.to_string()),
        ("WORLD_SIZE", world.to_string()),
        ("LOCAL_RANK", local.to_string()),
        ("PEERS", region.peers.join(",")),
        ("MASTER_ADDR", addr.to_string()),
        ("MASTER_PORT", port.to_string()),
    ]
    .map(|(k, v)| (k.to_string(), v))
    .into()
}

pub(crate) fn slice_in_range(p: &[i64], r: &PosRange) -> bool {
    p >= r.lo.0.as_slice() && r.hi.as_ref().is_none_or(|h| p < h.0.as_slice())
}

pub(crate) fn span_overlaps(f: &File, ranges: &[PosRange]) -> bool {
    let Ok((lo, hi)) = serde_json::from_str::<(Pos, Pos)>(&f.span) else { return true };
    ranges.iter().any(|r| hi >= r.lo && r.hi.as_ref().is_none_or(|h| lo < *h))
}

pub(crate) async fn void_stored_hits(
    sink: &mut Sink,
    output: Option<(TableId, u64)>,
    ranges: &[PosRange],
    mut new: impl FnMut(u64) -> bool,
) -> Result<Vec<bool>> {
    let mut hits = vec![false; ranges.len()];
    let Some((t, v)) = output.filter(|_| !ranges.is_empty()) else { return Ok(hits) };
    if let Some((_, files)) = sink.own_lance.get(&t).cloned() {
        let frags: Vec<FileId> = files.iter().filter(|f| span_overlaps(f, ranges)).map(|f| f.id).collect();
        if frags.is_empty() {
            return Ok(hits);
        }
        let empty = std::collections::BTreeMap::new();
        let reader = Arc::new(
            fg_store::tables::FragmentReader::open(&sink.store, t, v, files, (vec![], &empty)).await?,
        );
        let mut by_lo: Vec<(usize, &PosRange)> = ranges.iter().enumerate().collect();
        by_lo.sort_by(|a, b| a.1.lo.cmp(&b.1.lo));
        let disjoint = by_lo.windows(2).all(|w| w[0].1.hi.as_ref().is_some_and(|h| h <= &w[1].1.lo));
        let cols: std::collections::BTreeSet<String> = ["_pos".into()].into();
        let futs = frags.into_iter().map(|fid| {
            let (reader, cols, by_lo) = (reader.clone(), cols.clone(), &by_lo);
            async move {
                let (mut rows, mut found) = (reader.read(fid, Some(&cols)).await?, vec![]);
                while let Some(batch) = rows.next().await {
                    let batch = batch?;
                    let bad = || Error::Invalid("a scan without _rowaddr or _pos".into());
                    let (addrs, pos) =
                        batch.column_by_name(ADDR).zip(batch.column_by_name("_pos")).ok_or_else(bad)?;
                    let (addrs, list) = (addrs.as_primitive::<UInt64Type>().values(), pos.as_list::<i32>());
                    let (vals, offs) = (
                        list.values().as_primitive::<arrow_array::types::Int64Type>().values(),
                        list.value_offsets(),
                    );
                    for (i, &a) in addrs.iter().enumerate() {
                        let p = &vals[offs[i] as usize..offs[i + 1] as usize];
                        let k = by_lo.partition_point(|(_, r)| r.lo.0.as_slice() <= p);
                        for j in (0..k).rev() {
                            if slice_in_range(p, by_lo[j].1) {
                                found.push((a, by_lo[j].0));
                            }
                            if disjoint {
                                break;
                            }
                        }
                    }
                }
                Ok::<_, Error>((fid, found))
            }
        });
        for res in futures::stream::iter(futs).buffer_unordered(16).collect::<Vec<_>>().await {
            let (fid, found) = res?;
            let mut offsets = vec![];
            for (a, idx) in found {
                hits[idx] = true;
                if new(a) {
                    offsets.push(a as u32);
                }
            }
            if !offsets.is_empty() {
                sink.void(fid, offsets);
            }
        }
        return Ok(hits);
    }
    for (idx, range) in ranges.iter().enumerate() {
        let mut rows =
            fg_store::tables::scan_after(&sink.store, t, v, Some(&range.lo), &[ADDR, "_pos"]).await?;
        let mut gone: std::collections::BTreeMap<FileId, Vec<u32>> = Default::default();
        'scan: while let Some(batch) = rows.next().await {
            let (batch, bad) = (batch?, || Error::Invalid("a scan without _rowaddr or _pos".into()));
            let (addrs, pos) =
                batch.column_by_name(ADDR).zip(batch.column_by_name("_pos")).ok_or_else(bad)?;
            for (a, p) in
                addrs.as_primitive::<UInt64Type>().values().iter().zip(Pos::from_arrow(pos.as_list::<i32>())?)
            {
                if !range.contains(&p) {
                    break 'scan;
                }
                hits[idx] = true;
                if new(*a) {
                    gone.entry(FileId(a >> 32)).or_default().push(*a as u32);
                }
            }
        }
        gone.into_iter().for_each(|(f, offsets)| sink.void(f, offsets));
    }
    Ok(hits)
}

pub(crate) async fn void_stored(
    sink: &mut Sink,
    output: Option<(TableId, u64)>,
    ranges: &[PosRange],
    new: impl FnMut(u64) -> bool,
) -> Result<()> {
    void_stored_hits(sink, output, ranges, new).await.map(drop)
}
