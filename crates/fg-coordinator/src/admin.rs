//! Operations: sealing key, secrets/stores, tokens, GC, retry, doctor, and `drop cache:<op>`.

use crate::Shared;
use crate::catalog::RoundRecord;
use crate::catalog_put::{CatalogEdit, PROJECT};
use crate::gc::gc;
use crate::jobs::ControlError;
use crate::sql_srv;
use arrow_array::{RecordBatch, cast::AsArray};
use fg_model::fleet::{Op, Project, Secret, StoreRow, Token};
use fg_model::ids::{JobId, TableId};
use fg_model::record::{File, Job, Query, TableKind};
use fg_model::rpc::{
    GcReport, JobMeta, RunOptions, Slice, SliceRows, StoreOptions, Submit, TokenKind, WorkerDef,
};
use fg_model::wire::Reply;
use fg_model::{Error, Result};
use fg_store::auth;
use fg_store::seal::{seal, unseal};
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::time::Duration;

/// K22: `FG_SEAL_KEY_FILE`, else `$XDG_CONFIG_HOME/fieldgraph/seal.key` (`~/.config/…`).
pub fn seal_key_file() -> PathBuf {
    let home = || PathBuf::from(std::env::var("HOME").unwrap_or_default()).join(".config");
    let config = std::env::var("XDG_CONFIG_HOME").map_or_else(|_| home(), PathBuf::from);
    std::env::var("FG_SEAL_KEY_FILE").map_or_else(|_| config.join("fieldgraph/seal.key"), Into::into)
}

/// The sealing key in `path`; a missing one is made (0600) aside and linked in so racers share one.
pub fn sealing_key(path: &Path) -> Result<[u8; 32]> {
    use fg_deps_dylib::fg_deps::chacha20poly1305::{ChaCha20Poly1305, KeyInit, aead::OsRng};
    use std::{io::Write, os::unix::fs::OpenOptionsExt};
    let io = |e: std::io::Error| Error::Invalid(format!("sealing key {}: {e}", path.display()));
    match std::fs::read(path) {
        Ok(b) => b.try_into().map_err(|_| Error::Invalid(format!("{} is not 32 bytes", path.display()))),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            let key: [u8; 32] = ChaCha20Poly1305::generate_key(&mut OsRng).into();
            std::fs::create_dir_all(path.parent().unwrap_or(path)).map_err(io)?;
            let aside = path.with_extension(std::process::id().to_string());
            let mut f = std::fs::OpenOptions::new()
                .write(true)
                .create(true)
                .truncate(true)
                .mode(0o600)
                .open(&aside)
                .map_err(io)?;
            f.write_all(&key).and_then(|()| f.sync_all()).map_err(io)?;
            match (std::fs::hard_link(&aside, path), std::fs::remove_file(&aside)).0 {
                Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => sealing_key(path),
                linked => linked.map(|()| key).map_err(io),
            }
        }
        Err(e) => Err(io(e)),
    }
}

fn body(rows: &[RecordBatch]) -> Result<String> {
    let one = rows
        .iter()
        .find(|b| b.num_rows() > 0)
        .filter(|_| rows.iter().map(RecordBatch::num_rows).sum::<usize>() == 1);
    one.and_then(|b| b.column_by_name("value"))
        .and_then(|c| c.as_string_opt::<i32>())
        .map(|v| v.value(0).to_owned())
        .ok_or_else(|| Error::Invalid("the body is one row with a string `value`".into()))
}

/// `FG_RETENTION`: integer seconds, or an integer with `s`, `m`, `h` or `d`; seven days unset.
pub fn retention(text: Option<&str>) -> Result<Duration> {
    let Some(text) = text.map(str::trim) else { return Ok(Duration::from_secs(7 * 86_400)) };
    let split = text.find(|c: char| !c.is_ascii_digit()).unwrap_or(text.len());
    let scale = match &text[split..] {
        "" | "s" => 1,
        "m" => 60,
        "h" => 3_600,
        "d" => 86_400,
        _ => 0,
    };
    let n: Option<u64> = text[..split].parse().ok().filter(|_| scale > 0);
    let bad = || Error::Invalid(format!("FG_RETENTION={text:?}: seconds, or a number with s, m, h or d"));
    Ok(Duration::from_secs(n.ok_or_else(bad)? * scale))
}

fn token_rules(kind: TokenKind, org: Option<&str>, hosts: &[String], policy: Option<&str>) -> Result<()> {
    let bad = |why: &str| Err(Error::Invalid(format!("token: {why}")));
    if kind != TokenKind::Node && (!hosts.is_empty() || policy.is_some()) {
        return bad("only node tokens take hosts and a policy");
    }
    if kind == TokenKind::Owner && org.is_some() {
        return bad("an owner token belongs to no organization");
    }
    let lists = |v: &serde_json::Value| v.as_array().is_some_and(|a| a.iter().all(|x| x.is_string()));
    match policy.map(serde_json::from_str::<serde_json::Value>) {
        Some(Ok(serde_json::Value::Object(o)))
            if o.iter().all(|(k, v)| (k == "ops" || k == "env") && lists(v)) =>
        {
            Ok(())
        }
        Some(_) => bad("a policy is {\"ops\": [...], \"env\": [...]} of strings"),
        None => Ok(()),
    }
}

impl Shared {
    fn key(&self) -> Result<&[u8; 32]> {
        if self.key.get().is_none() {
            let _ = self.key.set(sealing_key(&seal_key_file())?);
        }
        Ok(self.key.get().expect("set above"))
    }

    pub(crate) async fn open_secrets(&self) -> Result<BTreeMap<String, String>> {
        let rows = self.catalog.rows::<Secret>(Query::default()).await?;
        let Some(key) = rows.first().map(|_| self.key()).transpose()? else { return Ok(Default::default()) };
        let open = |s: Secret| Some((s.name, String::from_utf8(unseal(key, &s.sealed).ok()?).ok()?));
        Ok(rows.into_iter().filter_map(open).collect())
    }

    pub(crate) async fn set_secret(&self, name: &str, rows: &[RecordBatch]) -> Result<()> {
        if name.is_empty() {
            return Err(Error::Invalid("a secret name is nonempty".into()));
        }
        let (sealed, org) = (seal(self.key()?, body(rows)?.as_bytes()), sql_srv::org(&self.catalog).await?);
        let q = Query {
            filter: Some("org = ? AND name = ?".into()),
            binds: vec![org.clone().into(), name.into()],
            ..Default::default()
        };
        let version = self.catalog.rows::<Secret>(q).await?.first().map_or(1, |s| s.version + 1);
        let row = Secret { org, name: name.into(), sealed, version, created: crate::jobs::now() };
        crate::blocks::edit(self, vec![(PROJECT, CatalogEdit::Secret(row))]).await
    }

    pub(crate) async fn set_store(
        &self,
        target: &str,
        org: Option<&str>,
        o: StoreOptions,
        rows: &[RecordBatch],
    ) -> Result<()> {
        let secret_sealed =
            if rows.is_empty() { None } else { Some(seal(self.key()?, body(rows)?.as_bytes())) };
        let org = if let Some(o) = org { o.to_owned() } else { sql_srv::org(&self.catalog).await? };
        let StoreOptions { endpoint, region, access_key, allow_http, default: is_default } = o;
        let row = StoreRow {
            org,
            target: target.into(),
            endpoint,
            region,
            access_key,
            secret_sealed,
            allow_http,
            is_default,
        };
        crate::blocks::edit(self, vec![(PROJECT, CatalogEdit::Store(row))]).await
    }

    pub(crate) async fn list_stores(&self, org: Option<&str>) -> Result<String> {
        let (filter, binds) =
            (org.map(|_| "org = ?".into()), org.map(|o| vec![o.into()]).unwrap_or_default());
        let q = Query { filter, binds, order: Some("org, target".into()), ..Default::default() };
        let row = |r: StoreRow| {
            serde_json::json!({"org": r.org, "target": r.target, "endpoint": r.endpoint, "region": r.region,
                "access_key": r.access_key, "secret": r.secret_sealed.is_some(), "allow_http": r.allow_http, "default": r.is_default})
        };
        Ok(serde_json::Value::Array(self.catalog.rows::<StoreRow>(q).await?.into_iter().map(row).collect())
            .to_string())
    }

    pub(crate) async fn create_token(
        &self,
        kind: TokenKind,
        org: Option<&str>,
        hosts: &[String],
        policy: Option<&str>,
    ) -> Result<(String, String)> {
        token_rules(kind, org, hosts, policy)?;
        let (token, secret) = auth::mint(kind, org, hosts, policy);
        let id = token.id.clone();
        crate::blocks::edit(self, vec![(PROJECT, CatalogEdit::Token(token))]).await?;
        Ok((id, secret))
    }

    pub(crate) async fn revoke_token(&self, id: &str) -> Result<()> {
        let q = Query { filter: Some("id = ?".into()), binds: vec![id.into()], ..Default::default() };
        let token = self
            .catalog
            .rows::<Token>(q)
            .await?
            .pop()
            .ok_or_else(|| Error::NotFound(format!("token {id:?}")))?;
        if token.revoked.is_some() {
            return Err(Error::Invalid(format!("token {id:?} is already revoked")));
        }
        let revoked = Token { revoked: Some(crate::jobs::now()), ..token };
        crate::blocks::edit(self, vec![(PROJECT, CatalogEdit::Token(revoked))]).await
    }

    /// `drop cache:<op>`: retires live cell runs and coverage at a new table version.
    pub(crate) async fn drop_cache(&self, op: &str) -> Result<Reply> {
        let q = Query {
            filter: Some("name = ? OR op_key = ?".into()),
            binds: vec![op.into(), op.into()],
            ..Default::default()
        };
        let keys: Vec<_> = self.catalog.rows::<Op>(q).await?.into_iter().map(|o| o.op_key).collect();
        if keys.is_empty() {
            return Err(Error::NotFound(format!("op {op:?}")));
        }
        drop_supergroup_done(&self.catalog, &keys).await?;
        let mut runs = BTreeMap::<TableId, Vec<File>>::new();
        for f in self
            .catalog
            .cell_runs(&keys)
            .await?
            .into_iter()
            .filter(|f| f.op_key.is_some_and(|k| keys.contains(&k)))
        {
            runs.entry(f.table_id).or_default().push(f);
        }
        for (t, files) in runs {
            if let Some((_, (job, _))) = self.claims.lock().unwrap().iter().find(|((c, _), _)| *c == t) {
                return Err(Error::Conflict(format!("running job {job} writes table {}", t.0)));
            }
            let _lock = self.locks.lock([t]).await;
            for col in files.iter().filter_map(|f| f.column_name.as_deref()).collect::<BTreeSet<_>>() {
                self.catalog.drop_coverage(t, col).await?;
            }
            let head =
                self.catalog.head(t).await?.ok_or_else(|| Error::NotFound(format!("table {}", t.0)))?;
            let advances = vec![crate::edits::edit_advance(t, head, None)];
            let retired = files.iter().map(|f| (t, f.id)).collect();
            self.catalog.commit(&RoundRecord { advances, retired, ..Default::default() }).await?;
            self.edited(t).await;
        }
        Ok(Reply::Done)
    }

    pub(crate) async fn gc(&self, target: Option<String>) -> Result<GcReport> {
        if let Some(job) = target.as_deref().and_then(|t| t.parse::<JobId>().ok()) {
            let mut written = vec![];
            for t in self.catalog.tables().await? {
                if t.kind != TableKind::System
                    && self.catalog.versions(t.id).await?.iter().any(|v| v.job == Some(job))
                {
                    written.push(t.name);
                }
            }
            if let Err(e) = gc::drop_job(&self.store, &self.catalog, job).await
                && !matches!(e, Error::NotFound(_))
            {
                return Err(e);
            }
            let mut report = GcReport { jobs_forgotten: 1, ..Default::default() };
            for t in written {
                let r = Box::pin(self.gc(Some(t))).await?;
                report.versions_removed += r.versions_removed;
                report.bytes_removed += r.bytes_removed;
                report.columns_dropped.extend(r.columns_dropped);
            }
            return Ok(report);
        }
        let (window, now) =
            (retention(std::env::var("FG_RETENTION").ok().as_deref())?, crate::jobs::now().0 as u64);
        let before = if target.is_some() { now } else { now.saturating_sub(window.as_micros() as u64) };
        let q = Query { filter: Some("pinned = ?".into()), binds: vec![true.into()], ..Default::default() };
        let pinned = self.catalog.rows::<Job>(q).await?.into_iter().map(|j| j.id).collect();
        let mut reading: Vec<_> = self
            .fleet
            .lock()
            .unwrap()
            .leases
            .values()
            .flat_map(|h| &h.lease.heads)
            .filter_map(|(_, t, v)| Some((*t, (*v)?)))
            .collect();
        reading.extend(sql_srv::view_pins(&self.catalog).await?);
        let grace = self.config.lease_ttl.as_micros() as u64;
        let plan = gc::GcPlan { target, before, pinned, reading, grace };
        let rep = gc::sweep(&self.store, &self.catalog, &plan).await?;
        Ok(rep)
    }

    pub(crate) async fn retry(
        self: &std::sync::Arc<Self>,
        job: JobId,
        only_errors: bool,
        workers: Option<u32>,
        filter: Option<&str>,
    ) -> Result<JobId, ControlError> {
        let record = self.catalog.job(job).await?.ok_or_else(|| Error::NotFound(format!("{job}")))?;
        let corrupt = |what: &str, e: serde_json::Error| Error::Corrupt(format!("{job} {what}: {e}"));
        let ir = record.ir.clone().ok_or_else(|| Error::Invalid(format!("{job} has no recorded graph")))?;
        let mut options: RunOptions =
            serde_json::from_str(&record.options).map_err(|e| corrupt("options", e))?;
        let mut defs: Vec<WorkerDef> =
            serde_json::from_str(&record.workers).map_err(|e| corrupt("workers", e))?;
        defs.iter_mut().for_each(|w| w.count = workers.unwrap_or(w.count));
        if only_errors || filter.is_some() {
            let graph = fg_logic::ir::GraphSpec::decode(ir.as_bytes())?;
            let ops: BTreeSet<String> =
                graph.nodes.values().filter_map(|n| Some(crate::op_spec(n)?.name.clone())).collect();
            let more = filter.map(|f| format!(" AND ({f})")).unwrap_or_default();
            options.slices = ops
                .into_iter()
                .map(|op| {
                    let sql = format!("SELECT _id FROM fg.errors WHERE job = $1 AND op = $2{more}");
                    let params = serde_json::json!([job.to_string(), op]).to_string();
                    Slice { params, op, sql, rows: SliceRows::Only }
                })
                .collect();
        }
        let meta = JobMeta {
            bundle: record.bundle,
            git_commit: record.git_commit,
            git_dirty_hash: record.git_dirty_hash,
            client_host: record.client_host,
            targets: serde_json::from_str(&record.targets).unwrap_or_default(),
            ..JobMeta::default()
        };
        self.submit(None, &Submit { ir: ir.into_bytes(), options, workers: defs, meta }).await
    }

    pub(crate) fn unsealed(&self, sealed: &[u8]) -> Result<String> {
        String::from_utf8(unseal(self.key()?, sealed)?)
            .map_err(|_| Error::Corrupt("a sealed value is not text".into()))
    }

    pub(crate) fn stalled(&self) -> Vec<String> {
        let (runs, idle) = (self.runs.lock().unwrap(), crate::metrics::Meter::default());
        runs.iter()
            .filter(|(_, r)| {
                let now = r.since.elapsed();
                r.open > 0
                    && r.ops
                        .keys()
                        .any(|op| r.meters.get(op).unwrap_or(&idle).stalled(now, Duration::ZERO, true))
            })
            .map(|(j, _)| j.to_string())
            .collect()
    }

    pub(crate) async fn remove_project(&self, project: &str) -> Result<Reply> {
        let fleet = self.projects.get().ok_or_else(|| Error::Invalid("project rm needs a cluster".into()))?;
        let rows = self.catalog.rows::<Project>(Query::default()).await?;
        let Some(own) = rows.into_iter().find(|p| p.name == project) else {
            return Err(Error::Invalid(format!("connect to project {project:?} (FG_PROJECT) to remove it")));
        };
        if let Some(job) = self.runs.lock().unwrap().keys().min() {
            return Err(Error::Conflict(format!(
                "project {project:?} has a running job, {job}: cancel it first"
            )));
        }
        fleet.remove(&own.org, &own.name).await?;
        Ok(Reply::Done)
    }

    pub(crate) async fn cache_gc(&self) -> Result<String> {
        let mut asked = vec![];
        for (n, name, control) in self.controls() {
            let (tx, rx) = tokio::sync::oneshot::channel();
            self.node_gcs.lock().unwrap().insert(n, tx);
            if control.send(fg_model::wire::Msg::Gc).await.is_ok() {
                asked.push((name, rx));
            }
        }
        let mut removed = serde_json::Map::new();
        for (name, rx) in asked {
            if let Ok(Ok(paths)) = tokio::time::timeout(self.config.lease_ttl, rx).await {
                removed.insert(name, serde_json::from_str(&paths).unwrap_or_default());
            }
        }
        Ok(serde_json::Value::Object(removed).to_string())
    }
}

async fn drop_supergroup_done(cat: &crate::catalog::Catalog, op_keys: &[fg_model::ids::Key]) -> Result<()> {
    use fg_model::ids::{Domain, Key};
    let km = cat.ve().keep_map().await?;
    let mut del: Vec<String> =
        op_keys.iter().flat_map(|&k| [k.to_string(), km.canon_fn(k).to_string()]).collect();
    for r in cat.rows::<fg_model::record::Recipe>(Default::default()).await? {
        if op_keys.contains(&r.op_key) {
            let k = Key::derive(
                Domain::Edge,
                &[&r.table_id.0.to_le_bytes(), &r.recipe.0, r.column_name.as_bytes()],
            );
            del.push(k.to_string());
        }
    }
    let q = "DELETE FROM supergroup_done WHERE canon_fn = ?1";
    for k in del {
        let r = sqlx::query(q).bind(k).execute(cat.ve().pool()).await;
        r.map_err(|e| Error::Failed(format!("drop_supergroup_done: {e}")))?;
    }
    cat.ve().mark_dirty();
    Ok(())
}
