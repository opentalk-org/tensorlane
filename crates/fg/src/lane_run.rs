//! Value-Edge SQL/GC/pin, LSP custom handlers, and store connection helpers for `.tlane`/`.trun` CLI.

use crate::lane::{
    collect_paths, collect_strings, fail, inv, manifest_for, print_json_or, print_report, req_str,
    store_or_default,
};
use clap::ArgMatches;
use fg_embed::lane;
use fg_embed::{Config, Embed, engine::Engine, lane_status as ls};
use fg_lane::tvar::{TableSeed, TvarBindings};
use fg_model::edge::{GcBudget, SUPERGROUP_SIZE as SG_SZ};
use fg_model::{
    Result,
    ids::{Domain, Key},
    rpc::Rpc,
};
use fg_store::sql::{GroupBinding, TableSpec, TableSpecs, query_ve_sql};
use fg_store::store::{read_group, read_supergroup_stats};
use serde_json::{Value, json};
use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};

pub(crate) type MetaConn = (crate::Conn, String, String);
pub(crate) type EmbedCache = HashMap<(String, String), Embed>;
pub(crate) type OptStr = Option<String>;

pub(crate) async fn open_ve_for_store<'a>(
    m: &ArgMatches,
    ptr: &'a Option<String>,
) -> Option<(Engine, &'a str)> {
    let p = ptr.as_deref().filter(|_| m.get_one::<String>("cluster").is_none())?;
    Some((Engine::open(&store_uri(m)).await.ok()?, p))
}

pub(crate) async fn cmd_write(m: &ArgMatches, upsert: bool) -> Result<i32> {
    let verb = if upsert { "upsert" } else { "append" };
    let (table, store_ptr) = resolve_mutable_table_target(req_str(m, "table"), verb)?;
    let (inp, t) = (req_str(m, "json_input"), table.clone());
    let rd = |p| std::fs::read_to_string(p).map_err(|e| inv(format!("read {p}: {e}")));
    let text = if Path::new(inp).is_file() { rd(inp)? } else { inp.to_owned() };
    let batch = lane::json_to_batch(&text)?;
    let (rows, rpc) =
        (batch.num_rows(), if upsert { Rpc::Upsert { table: t } } else { Rpc::Append { table: t } });
    crate::connect(m, false).await?.rpc(rpc, vec![batch.clone()]).await?;
    if let Some((ve, ptr)) = open_ve_for_store(m, &store_ptr).await {
        if upsert {
            let _ = ve.upsert_source(ptr, vec![], Some(&batch), now_ms()).await;
        } else {
            let tables = [(ptr.into(), TableSeed::Store(ptr.into()))].into();
            let tv = TvarBindings { tables, ..Default::default() };
            let _ = ve.append_from_tvar(&tv, ptr, &batch, now_ms()).await;
        }
    }
    print_json_or(m, json!({ "rows": rows }), || format!("{verb}ed {rows} rows -> {table}"))
}

pub(crate) async fn cmd_delete(m: &ArgMatches) -> Result<i32> {
    let (table, store_ptr) = resolve_mutable_table_target(req_str(m, "table"), "delete")?;
    let (ids, where_pred) = (collect_strings(m, "id"), m.get_one::<String>("where").cloned());
    if ids.is_empty() && where_pred.is_none() {
        return Err(inv("fg table delete requires at least one --id or --where"));
    }
    let conn = crate::connect(m, false).await?;
    if !ids.is_empty() {
        conn.rpc(Rpc::Delete { table: table.clone(), ids: ids.clone() }, vec![]).await?;
    }
    if let Some(ref predicate) = where_pred {
        conn.rpc(Rpc::DeleteWhere { table: table.clone(), predicate: predicate.clone() }, vec![]).await?;
    }
    if !ids.is_empty()
        && let Some((ve, ptr)) = open_ve_for_store(m, &store_ptr).await
    {
        let _ = ve.delete_source(ptr, &ids.iter().map(String::as_str).collect::<Vec<_>>(), now_ms()).await;
    }
    let j = json!({ "table": table, "deleted_ids": ids.len(), "where": where_pred });
    print_json_or(m, j, || format!("deleted from {table}"))
}

pub(crate) async fn cmd_status(m: &ArgMatches) -> Result<i32> {
    let (path, vf) = (PathBuf::from(req_str(m, "job")), collect_paths(m, "var_file"));
    let (conn, proj, store) = connect_for_lane_meta(m, &path, &vf, true).await?;
    let rep = ls::status_file_with_vars(&conn, &path, &vf, &store, &proj).await?;
    print_report(m, &rep, || ls::format_status_report(&rep))
}

pub(crate) async fn cmd_explain(m: &ArgMatches) -> Result<i32> {
    let ((path, tgt), vf) = (lane::split_target_spec(req_str(m, "spec")), collect_paths(m, "var_file"));
    let tgt = tgt.ok_or_else(|| inv("fg explain requires <file>::<target>"))?;
    let (conn, proj, store) = connect_for_lane_meta(m, &path, &vf, true).await?;
    let rep = ls::explain_file_with_vars(&conn, &path, &tgt, &vf, &store, &proj).await?;
    print_report(m, &rep, || ls::format_explain_report(&rep))
}

pub(crate) fn is_lane_status(m: &ArgMatches) -> bool {
    let arg = m.get_one::<String>("job").map(String::as_str).unwrap_or_default();
    [".trun", ".tlane", ".lane"].iter().any(|ext| arg.ends_with(ext))
        || Path::new(arg).is_file()
        || !collect_paths(m, "var_file").is_empty()
}

pub(crate) fn resolve_profile(m: &ArgMatches, path: &Path) -> Result<Option<fg_lane::ProfileConfig>> {
    let Some(name) = m.get_one::<String>("profile") else { return Ok(None) };
    let err = || inv(format!("unknown profile '{name}' (not defined under [profiles.{name}] in fg.toml)"));
    Ok(Some(manifest_for(path).profiles.get(name).cloned().ok_or_else(err)?))
}

fn resolve_store(p: &Path, vf: &[PathBuf], ps: (OptStr, OptStr), lo: bool) -> Result<(String, String)> {
    let (pr, st) = ps;
    if let (Some(proj), false) = (pr.as_ref(), lo) {
        return Ok((proj.clone(), store_or_default(st, proj)));
    }
    let (_, low) = lane::lower_file_with_vars(p, false, vf)?;
    let stem =
        || p.file_stem().and_then(|s| s.to_str()).filter(|s| !s.is_empty()).unwrap_or("default").to_owned();
    let proj = pr.or(low.project).unwrap_or_else(stem);
    Ok((proj.clone(), store_or_default(st.or(low.default_store), &proj)))
}

async fn open_local(store: &str, proj: &str, ro: bool) -> Result<Embed> {
    let cfg = Config::at(store).await?;
    let local = if ro { Embed::open_readonly(cfg).await? } else { Embed::open(cfg).await? };
    local.rpc(Rpc::Open { project: proj.to_owned(), store: Some(store.to_owned()) }, vec![]).await?;
    Ok(local)
}

pub(crate) async fn connect_for_lane_meta(
    m: &ArgMatches,
    p: &Path,
    vf: &[PathBuf],
    ro: bool,
) -> Result<MetaConn> {
    let pf = resolve_profile(m, p)?.unwrap_or_default();
    let g = |k, v| m.get_one::<String>(k).cloned().or(v);
    let (cl, pr, st) = (g("cluster", pf.cluster), g("project", pf.project), g("store", pf.store));
    if let Some(cluster) = cl {
        let proj = pr.unwrap_or_else(|| "default".into());
        let client = fg_embed::Client::new(fg_embed::dial_cluster(&cluster, Some(&proj)).await?);
        return Ok((crate::Conn::Cluster(client), proj, cluster));
    }
    let (proj, store) = resolve_store(p, vf, (pr, st), false)?;
    Ok((crate::Conn::Local(open_local(&store, &proj, ro).await?), proj, store))
}

pub(crate) async fn handle_lsp_custom(method: &str, params: &Value, cache: &mut EmbedCache) -> Result<Value> {
    let sp = |k| params.get(k).and_then(Value::as_str);
    let path = Path::new(sp("filePath").ok_or_else(|| inv("missing filePath"))?);
    let arr = params["varFiles"].as_array().into_iter().flatten();
    let vf: Vec<_> = arr.filter_map(Value::as_str).map(PathBuf::from).collect();
    let o = |k| sp(k).map(str::to_owned);
    let (proj, store) = resolve_store(path, &vf, (o("project"), o("store")), true)?;
    let key = (store.clone(), proj.clone());
    if !cache.contains_key(&key) {
        cache.insert(key.clone(), open_local(&store, &proj, true).await?);
    }
    let (c, to_v) = (&cache[&key], |v: serde_json::Result<Value>| v.map_err(fail));
    match method {
        "fg/plan" => to_v(serde_json::to_value(lane::plan_file_with_vars(c, path, sp("target"), &vf).await?)),
        "fg/status" => {
            to_v(serde_json::to_value(ls::status_file_with_vars(c, path, &vf, &store, &proj).await?))
        }
        "fg/sql" => {
            let query = sp("query").ok_or_else(|| inv("missing query"))?.into();
            let bs = c.rpc(Rpc::Sql { query, params: "null".into(), ir: None }, vec![]).await?.1;
            let nd = crate::cli::rows(crate::cli::Format::Json, &bs)?;
            let rows: Vec<Value> = nd.lines().filter_map(|l| serde_json::from_str(l).ok()).collect();
            Ok(json!({ "rows": rows }))
        }
        _ => Err(inv(format!("unknown method: {method}"))),
    }
}

pub(crate) fn parse_duration_ms(s: &str) -> Result<i64> {
    let (s, u) = (s.trim(), [("ms", 1i64), ("s", 1_000), ("m", 60_000), ("h", 3_600_000), ("d", 86_400_000)]);
    let err = || inv(format!("invalid duration '{s}' (use e.g. 7d, 24h, 60s)"));
    let (num, mul) =
        u.iter().find_map(|&(suf, m)| s.strip_suffix(suf).map(|n| (n.trim(), m))).ok_or_else(err)?;
    let v: i64 = num.parse().map_err(|_| inv(format!("invalid duration '{s}'")))?;
    (v >= 0).then(|| v.saturating_mul(mul)).ok_or_else(|| inv(format!("negative duration '{s}'")))
}

pub(crate) fn parse_size_bytes(s: &str) -> Result<u64> {
    let raw = s.trim();
    if let Ok(v) = raw.parse() {
        return Ok(v);
    }
    let (lo, u) = (raw.to_ascii_lowercase(), [("t", 40u32), ("g", 30), ("m", 20), ("k", 10)]);
    let find = |&(k, sh): &(&str, u32)| {
        [format!("{k}ib"), format!("{k}b"), k.into()]
            .into_iter()
            .find_map(|p| lo.strip_suffix(&p).map(|n| (n.trim(), 1u64 << sh)))
    };
    let err = || inv(format!("invalid byte size '{s}' (use e.g. 1GB, 512MB, 1048576)"));
    let (num, mul) =
        u.iter().find_map(find).or_else(|| lo.strip_suffix('b').map(|n| (n.trim(), 1))).ok_or_else(err)?;
    Ok(num.parse::<u64>().map_err(|_| inv(format!("invalid byte size '{s}'")))?.saturating_mul(mul))
}

pub(crate) fn parse_gc_budget(budget: Option<&str>, max_bytes: Option<&str>) -> Result<GcBudget> {
    let mut out = GcBudget { max_bytes: max_bytes.map(parse_size_bytes).transpose()?, ..Default::default() };
    if let Some(b) = budget.map(str::trim) {
        match b.parse() {
            Ok(c) => out.max_containers = Some(c),
            Err(_) => out.max_duration_ms = Some(parse_duration_ms(b)? as u64),
        }
    }
    Ok(out)
}

fn next_sql_span(sql: &str, i: usize) -> (usize, bool) {
    let (b, id) = (sql.as_bytes(), |c: u8| c.is_ascii_alphanumeric() || c == b'_');
    match b[i] {
        c if id(c) => (b[i..].iter().position(|&x| !id(x)).map_or(b.len(), |p| i + p), true),
        c @ (b'\'' | b'"') => {
            let mut j = i + 1;
            while let Some(&x) = b.get(j) {
                j += 1;
                if x == c && b.get(j) == Some(&c) {
                    j += 1;
                } else if x == c {
                    break;
                }
            }
            (j, false)
        }
        b'-' if b.get(i + 1) == Some(&b'-') => {
            (b[i + 2..].iter().position(|&x| x == b'\n').map_or(b.len(), |p| i + 3 + p), false)
        }
        b'/' if b.get(i + 1) == Some(&b'*') => {
            (b[i + 2..].windows(2).position(|w| w == b"*/").map_or(b.len(), |p| i + 4 + p), false)
        }
        _ => (i + sql[i..].chars().next().unwrap().len_utf8(), false),
    }
}

pub(crate) fn extract_version_as_of(sql: &str) -> Option<String> {
    let (b, mut i, mut m) = (sql.as_bytes(), 0, 0);
    const KW: [&str; 4] = ["for", "version", "as", "of"];
    while i < b.len() {
        if b[i].is_ascii_whitespace() {
            i += 1;
            continue;
        }
        let (e, ident) = next_sql_span(sql, i);
        if m == 4 {
            let stop = |&x: &u8| x.is_ascii_whitespace() || b";),".contains(&x);
            let pos = || b[i..].iter().position(stop).map_or(b.len(), |p| i + p);
            let end = if matches!(b[i], b'\'' | b'"') { e } else { pos() };
            let id = sql[i..end].trim_matches(['\'', '"']).trim();
            return (!id.is_empty()).then(|| id.to_owned());
        }
        let eq = |k| ident && sql[i..e].eq_ignore_ascii_case(k);
        m = if eq(KW[m]) { m + 1 } else { usize::from(eq(KW[0])) };
        i = e;
    }
    None
}

pub(crate) fn resolve_mutable_table_target(table: &str, op: &str) -> Result<(String, Option<String>)> {
    let Some((file, var)) = table.split_once("::") else { return Ok((table.to_owned(), None)) };
    if file.is_empty() || var.is_empty() {
        return Err(inv(format!("invalid table target '{table}' (expected <file.trun>::<var>)")));
    }
    let (_, lowered) = lane::lower_file_with_vars(Path::new(file), false, &[])?;
    let q = lowered.table_names.get(var).cloned().unwrap_or_else(|| var.to_owned());
    match lowered.seeds.get(&q).or_else(|| lowered.seeds.get(var)) {
        Some(TableSeed::Store(ptr)) => Ok((q, Some(ptr.clone()))),
        seed => Err(inv(format!(
            "cannot {op} to {} target '{var}' in {file} (must be bound via from_store(...) in .tvar)",
            if seed.is_some() { "read-only" } else { "derived or unbound" }
        ))),
    }
}

pub(crate) fn store_uri(m: &ArgMatches) -> String {
    let proj = m.get_one::<String>("project").map(String::as_str).unwrap_or("default");
    store_or_default(m.get_one::<String>("store").cloned(), proj)
}

pub(crate) fn now_ms() -> i64 {
    std::time::SystemTime::UNIX_EPOCH.elapsed().unwrap_or_default().as_millis() as i64
}

pub(crate) async fn cmd_pin(m: &ArgMatches, pinned: bool) -> Result<i32> {
    let id = req_str(m, "run_id");
    Engine::open(&store_uri(m)).await?.pin_run(id, pinned, now_ms()).await?;
    let v = if pinned { "pinned" } else { "unpinned" };
    print_json_or(m, json!({ "run_id": id, "pinned": pinned }), || format!("{v} {id}"))
}

pub(crate) fn is_ve_gc(sub: &ArgMatches) -> bool {
    !sub.get_flag("cache") && sub.get_one::<String>("cluster").is_none()
}

pub(crate) fn rewrite_scoped_tables(sql: &str, tables: &BTreeMap<String, String>) -> String {
    let (b, mut i, mut expect, mut out) = (sql.as_bytes(), 0, false, String::with_capacity(sql.len()));
    let find = |t: &str| {
        tables.get(t).or_else(|| tables.iter().find(|(k, _)| k.eq_ignore_ascii_case(t)).map(|(_, v)| v))
    };
    while i < b.len() {
        let (e, ident) = if b[i].is_ascii_whitespace() { (i + 1, false) } else { next_sql_span(sql, i) };
        let tok = &sql[i..e];
        if let Some(q) = (ident && expect && b.get(e) != Some(&b'.')).then(|| find(tok)).flatten() {
            out.push_str(&format!("\"{q}\""));
            expect = false;
        } else {
            out.push_str(tok);
            if !b[i].is_ascii_whitespace() && !tok.starts_with("--") && !tok.starts_with("/*") {
                let kw = tok.eq_ignore_ascii_case("from") || tok.eq_ignore_ascii_case("join");
                expect = ident && (i == 0 || b[i - 1] != b'.') && kw;
            }
        }
        i = e;
    }
    out
}

pub(crate) async fn try_ve_tables(ve: &Engine, low: &fg_lane::Lowered) -> Option<TableSpecs> {
    let mut out = BTreeMap::new();
    for (local, qual) in &low.table_names {
        let c = match low.seeds.get(qual).or_else(|| low.seeds.get(local)) {
            Some(TableSeed::Store(p)) => p.as_str(),
            _ => local.as_str(),
        };
        let (mut gs, mut src) = (ve.catalog.source_groups(c).await.unwrap_or_default(), c);
        if gs.is_empty() && src != qual {
            (gs, src) = (ve.catalog.source_groups(qual).await.unwrap_or_default(), qual.as_str());
        }
        let Some(g0) = gs.first().map(|g| g.group) else { continue };
        let rb = read_group(&ve.store, g0).await.ok().and_then(|v| v.into_iter().next());
        let Some(rb) = rb else { continue };
        let (sc, gk) = (rb.schema(), gs.iter().map(|g| g.group).collect::<Vec<_>>());
        let bc: Vec<String> = sc.fields().iter().map(|f| f.name().clone()).collect();
        let mut st: BTreeMap<Key, BTreeMap<String, _>> = BTreeMap::new();
        for (slot, ch) in gk.chunks(SG_SZ).enumerate() {
            let tail = || Key::derive(Domain::Supergroup, &[src.as_bytes(), &(slot as u64).to_le_bytes()]);
            let sg = if ch.len() == SG_SZ { fg_logic::value_edge::supergroup_hash(ch) } else { tail() };
            for col in &bc {
                let e = Key::derive(Domain::Edge, &[b"__base_stats__", src.as_bytes(), col.as_bytes()]);
                for s in read_supergroup_stats(&ve.store, sg, e).await.unwrap_or_default() {
                    st.entry(s.group).or_default().insert(col.clone(), s);
                }
            }
        }
        let mk = |g: fg_store::commit::SourceGroup| {
            let (group, del_bitmap, stats) = (g.group, g.del_bitmap, st.remove(&g.group).unwrap_or_default());
            GroupBinding { group, del_bitmap, mask_bits: None, stats, edge_overrides: BTreeMap::new() }
        };
        let groups = gs.into_iter().map(mk).collect();
        out.insert(local.clone(), TableSpec { schema: sc, base_cols: bc, groups });
    }
    (!out.is_empty()).then_some(out)
}

pub(crate) async fn cmd_scoped_sql(m: &ArgMatches) -> Result<i32> {
    let (file, sql) = (PathBuf::from(req_str(m, "query")), req_str(m, "sql").to_owned());
    let fmt = crate::cli::Format::from_env(std::env::var("FG_SQL_FORMAT").ok().as_deref())?;
    let uri = |s: OptStr| m.get_one::<String>("store").cloned().or(s).unwrap_or_else(|| store_uri(m));
    let batches = if let Some(run_id) = extract_version_as_of(&sql) {
        let st = lane::lower_file_with_vars(&file, false, &[]).ok().and_then(|(_, l)| l.default_store);
        Engine::open(&uri(st)).await?.query_sql_at_version(&run_id, &sql).await?
    } else {
        let low = lane::lower_file_with_vars(&file, false, &[])?.1;
        let mut bs = None;
        if m.get_one::<String>("cluster").is_none()
            && let Ok(ve) = Engine::open(&uri(low.default_store.clone())).await
            && let Some(vt) = try_ve_tables(&ve, &low).await
        {
            bs = query_ve_sql(&ve.store, &vt, &sql).await.ok();
        }
        match bs {
            Some(b) => b,
            None => {
                let query = rewrite_scoped_tables(&sql, &low.table_names);
                let rpc = Rpc::Sql { query, params: "null".into(), ir: None };
                crate::connect_readonly(m, false).await?.rpc(rpc, vec![]).await?.1
            }
        }
    };
    let out = crate::cli::rows(fmt, &batches)?;
    print!("{out}{}", if out.is_empty() { "" } else { "\n" });
    Ok(0)
}

pub(crate) async fn cmd_ve_gc(m: &ArgMatches) -> Result<i32> {
    let opt = |k| m.get_one::<String>(k).map(String::as_str);
    let ret = opt("older_than").map(parse_duration_ms).transpose()?.unwrap_or(7 * 86_400_000);
    let (dry, budget, uri) =
        (m.get_flag("dry_run"), parse_gc_budget(opt("budget"), opt("max_bytes"))?, store_uri(m));
    let (ve, now) = (Engine::open(&uri).await?, now_ms());
    let lease = ve.catalog.min_active_lease_start_ms(now).await.ok().flatten();
    let rep = ve.gc_live_global(now, ret, lease, budget, dry).await?;
    let (t, d, pfx) = (rep.tombstoned.len(), rep.deleted.len(), if dry { "[dry-run] " } else { "" });
    let j = json!({ "dry_run": dry, "tombstoned": t, "deleted": d });
    print_json_or(m, j, || format!("{pfx}tombstoned {t} containers, deleted {d} containers"))
}
