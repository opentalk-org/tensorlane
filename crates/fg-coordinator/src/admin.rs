//! Operations: the sealing key, secrets and stores, tokens, garbage collection, retry and doctor.
//!
//! - The sealing key is 32 random bytes in `seal.key` of the server's state directory, next to
//!   its CA, mode 0600, made on first start and read on every later one (a restored coordinator
//!   too). Snapshots never hold it: losing the file loses every sealed secret and store key.
//! - `secret set` and `store set --secret-key-stdin` seal their one-row body (column `value`).
//! - `run(..., blobs=)` sends its files (the bundle) as request rows `hash`, `bytes`: each blob not
//!   stored yet becomes a pack of its own with a `packs` row (no table), so GC keeps it and a lease's
//!   `Env.bundle_at` points at it.
//! - A token's hosts and policy belong to node tokens, an owner token has no organization, and a
//!   policy must parse: `fg_store::auth` reads an unparseable one as no policy.
//! - `gc` keeps the latest versions, pinned jobs' versions, what leases read, and (with no target)
//!   everything younger than `FG_RETENTION`.
//! - `fg retry` resubmits a job from its record: its IR, options, workers and code. With
//!   `--only-errors` or `--filter`, each op runs only the rows (`_id`) `fg.errors` recorded for
//!   the job (one slice per op); `--workers N` sets the workers' count, which no key holds.
//! - `fg doctor` reads what exists (preflight, node budgets, stalls, a GC dry run) and writes
//!   nothing.

use crate::Shared;
use crate::jobs::ControlError;
use arrow_array::{Array, RecordBatch, cast::AsArray};
use fg_model::fleet::{Secret, StoreRow, Token};
use fg_model::ids::JobId;
use fg_model::record::Query;
use fg_model::rpc::{Check, JobMeta, RunOptions, Slice, StoreOptions, Submit, TokenKind, WorkerDef};
use fg_model::{Error, Result};
use fg_store::auth;
use fg_store::seal::{seal, unseal};
use std::sync::Arc;
use std::time::Duration;

/// Client blob locations kept in memory; a rerun's bundle is found without a store read.
const BLOBS: usize = 1024;

/// K22: `FG_SEAL_KEY_FILE`, else `$XDG_CONFIG_HOME/fieldgraph/seal.key` (`~/.config/…`).
pub fn seal_key_file() -> std::path::PathBuf {
    let home = || std::path::PathBuf::from(std::env::var("HOME").unwrap_or_default()).join(".config");
    let config = std::env::var("XDG_CONFIG_HOME").map_or_else(|_| home(), std::path::PathBuf::from);
    std::env::var("FG_SEAL_KEY_FILE").map_or_else(|_| config.join("fieldgraph/seal.key"), Into::into)
}

/// The sealing key in `path`. A missing one is made (mode 0600) aside and linked in, so racing
/// processes all read the one that won.
pub fn sealing_key(path: &std::path::Path) -> Result<[u8; 32]> {
    use fg_deps_dylib::fg_deps::chacha20poly1305::{ChaCha20Poly1305, KeyInit, aead::OsRng};
    use std::{io::Write, os::unix::fs::OpenOptionsExt};
    let io = |e: std::io::Error| Error::Invalid(format!("sealing key {}: {e}", path.display()));
    match std::fs::read(path) {
        Ok(bytes) => {
            bytes.try_into().map_err(|_| Error::Invalid(format!("{} is not 32 bytes", path.display())))
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            let key: [u8; 32] = ChaCha20Poly1305::generate_key(&mut OsRng).into();
            std::fs::create_dir_all(path.parent().unwrap_or(path)).map_err(io)?;
            let aside = path.with_extension(std::process::id().to_string());
            let mut f = std::fs::OpenOptions::new();
            let mut f = f.write(true).create(true).mode(0o600).open(&aside).map_err(io)?;
            f.write_all(&key).and_then(|()| f.sync_all()).map_err(io)?;
            let linked = (std::fs::hard_link(&aside, path), std::fs::remove_file(&aside)).0;
            match linked {
                Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => sealing_key(path),
                linked => linked.map(|()| key).map_err(io),
            }
        }
        Err(e) => Err(io(e)),
    }
}

/// The one value of a `SecretSet` or `StoreSet` body.
fn body(rows: &[RecordBatch]) -> Result<String> {
    let one = rows
        .iter()
        .find(|b| b.num_rows() > 0)
        .filter(|_| rows.iter().map(RecordBatch::num_rows).sum::<usize>() == 1);
    let value = one.and_then(|b| b.column_by_name("value")).and_then(|c| c.as_string_opt::<i32>());
    value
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

/// Hosts and a policy belong to node tokens; an owner token has no organization; a policy is
/// `{"ops": [...], "env": [...]}` of strings.
fn token_rules(kind: TokenKind, org: Option<&str>, hosts: &[String], policy: Option<&str>) -> Result<()> {
    let bad = |why: &str| Err(Error::Invalid(format!("token: {why}")));
    if kind != TokenKind::Node && (!hosts.is_empty() || policy.is_some()) {
        return bad("only node tokens take hosts and a policy");
    }
    if kind == TokenKind::Owner && org.is_some() {
        return bad("an owner token belongs to no organization");
    }
    let lists = |v: &serde_json::Value| v.as_array().is_some_and(|a| a.iter().all(|x| x.is_string()));
    let policy = policy.map(serde_json::from_str::<serde_json::Value>);
    match policy {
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
    /// Stores the blobs of a run's request rows (`hash` text, `bytes` binary) that no pack holds.
    pub(crate) async fn put_blobs(&self, rows: &[RecordBatch]) -> Result<()> {
        use fg_deps_dylib::fg_deps::bytes::Bytes;
        use fg_store::blobs::{self, PackWriter};
        for b in rows.iter().filter(|b| b.num_rows() > 0) {
            let hashes = b.column_by_name("hash").and_then(|c| c.as_string_opt::<i32>());
            let bytes = b.column_by_name("bytes").and_then(|c| c.as_binary_opt::<i64>());
            let (Some(hashes), Some(bytes)) = (hashes, bytes) else {
                return Err(Error::Invalid(
                    "run blobs are rows of `hash` utf8 and `bytes` large_binary".into(),
                ));
            };
            for (hash, data) in hashes.iter().zip(bytes.iter()) {
                let (Some(hash), Some(data)) = (hash, data) else { continue };
                if blobs::hash(data) != hash {
                    return Err(Error::Invalid(format!("blob {hash} does not hash to its name")));
                }
                if self.blob_at(hash).await?.is_some() {
                    continue;
                }
                let id = fg_model::ids::FileId(self.blocks.files(1).await?.start);
                let mut pack = PackWriter::new(id);
                pack.push(blobs::key(hash)?, Bytes::copy_from_slice(data));
                let p = pack.finish(&self.store).await?;
                let (size, tail_start, tail_end) = (p.size, p.tail.start, p.tail.end);
                let row =
                    fg_model::fleet::Pack { id, table_id: None, size, tail_start, tail_end, version: 0 };
                self.catalog.put(&[row]).await?;
                let span = fg_model::formats::Span { pack: id, off: 0, len: data.len() as u64 };
                self.remember_blob(hash, fg_model::formats::blob_at(span));
            }
        }
        Ok(())
    }

    /// `rows` with each blob cell (a `{hash, at}` column) that names no pack located among the
    /// client packs, so a node reads it in one ranged GET.
    pub(crate) async fn located(&self, rows: RecordBatch) -> Result<RecordBatch> {
        let mut columns = rows.columns().to_vec();
        for c in &mut columns {
            let Some(s) = c.as_struct_opt().filter(|s| s.column_names() == ["hash", "at"]) else { continue };
            let (hashes, ats) = (s.column(0).as_string::<i32>(), s.column(1).as_fixed_size_binary());
            let mut at = arrow_array::builder::FixedSizeBinaryBuilder::with_capacity(s.len(), 16);
            for i in 0..s.len() {
                let found = match (ats.is_valid(i), hashes.is_valid(i)) {
                    (true, _) => Some(ats.value(i).try_into().expect("16 bytes")),
                    (false, true) => self.blob_at(hashes.value(i)).await?,
                    (false, false) => None,
                };
                match found {
                    Some(a) => at.append_value(a)?,
                    None => at.append_null(),
                }
            }
            let parts: Vec<arrow_array::ArrayRef> = vec![s.column(0).clone(), Arc::new(at.finish())];
            *c = Arc::new(arrow_array::StructArray::try_new(s.fields().clone(), parts, s.nulls().cloned())?);
        }
        Ok(RecordBatch::try_new(rows.schema(), columns)?)
    }

    /// Where blob `hash` sits among the client packs (no table), newest first.
    pub(crate) async fn blob_at(&self, hash: &str) -> Result<Option<[u8; 16]>> {
        Ok(self.blobs_in(&[hash], crate::chains::Packs::Client).await?.pop().flatten())
    }

    pub(crate) fn remember_blob(&self, hash: &str, at: [u8; 16]) {
        let mut known = self.blobs.lock().unwrap();
        if known.len() >= BLOBS {
            known.clear();
        }
        known.insert(hash.to_owned(), at);
    }

    /// The key `set_key` gave, else the K22 file's, read (or made) on first use.
    fn key(&self) -> Result<&[u8; 32]> {
        if self.key.get().is_none() {
            let _ = self.key.set(sealing_key(&seal_key_file())?);
        }
        Ok(self.key.get().expect("set above"))
    }

    /// The names of the secrets that open with this coordinator's key.
    pub(crate) async fn open_secrets(&self) -> Result<std::collections::BTreeSet<String>> {
        let rows = self.catalog.rows::<Secret>(Query::default()).await?;
        let Some(key) = rows.first().map(|_| self.key()).transpose()? else { return Ok(Default::default()) };
        Ok(rows.into_iter().filter(|s| unseal(key, &s.sealed).is_ok()).map(|s| s.name).collect())
    }

    pub(crate) async fn set_secret(&self, name: &str, rows: &[RecordBatch]) -> Result<()> {
        if name.is_empty() {
            return Err(Error::Invalid("a secret name is nonempty".into()));
        }
        let sealed = seal(self.key()?, body(rows)?.as_bytes());
        let org = fg_store::serve::org(&self.catalog).await?;
        let q = Query {
            filter: Some("org = ? AND name = ?".into()),
            binds: vec![org.clone().into(), name.into()],
            ..Query::default()
        };
        let version = self.catalog.rows::<Secret>(q).await?.first().map_or(1, |s| s.version + 1);
        let row = Secret { org, name: name.into(), sealed, version, created: crate::jobs::now() };
        self.catalog.put(&[row]).await
    }

    pub(crate) async fn set_store(
        &self,
        target: &str,
        org: Option<&str>,
        o: StoreOptions,
        rows: &[RecordBatch],
    ) -> Result<()> {
        let secret_sealed = match rows.is_empty() {
            true => None,
            false => Some(seal(self.key()?, body(rows)?.as_bytes())),
        };
        let org = match org {
            Some(o) => o.to_owned(),
            None => fg_store::serve::org(&self.catalog).await?,
        };
        let StoreOptions { endpoint, region, access_key, allow_http, default } = o;
        let row = StoreRow {
            org,
            target: target.into(),
            endpoint,
            region,
            access_key,
            secret_sealed,
            allow_http,
            is_default: default,
        };
        self.catalog.put(&[row]).await
    }

    /// The stores of `org` (every org when `None`) as JSON, without their sealed keys.
    pub(crate) async fn list_stores(&self, org: Option<&str>) -> Result<String> {
        let q = match org {
            Some(o) => Query {
                filter: Some("org = ?".into()),
                binds: vec![o.into()],
                order: Some("org, target".into()),
                ..Query::default()
            },
            None => Query { order: Some("org, target".into()), ..Query::default() },
        };
        let row = |r: StoreRow| {
            serde_json::json!({"org": r.org, "target": r.target, "endpoint": r.endpoint, "region": r.region,
                "access_key": r.access_key, "secret": r.secret_sealed.is_some(), "allow_http": r.allow_http, "default": r.is_default})
        };
        let rows: Vec<_> = self.catalog.rows::<StoreRow>(q).await?.into_iter().map(row).collect();
        Ok(serde_json::Value::Array(rows).to_string())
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
        self.catalog.put(std::slice::from_ref(&token)).await?;
        Ok((token.id, secret))
    }

    pub(crate) async fn revoke_token(&self, id: &str) -> Result<()> {
        let q = Query { filter: Some("id = ?".into()), binds: vec![id.into()], ..Query::default() };
        let token = self.catalog.rows::<Token>(q).await?.pop();
        let token = token.ok_or_else(|| Error::NotFound(format!("token {id:?}")))?;
        if token.revoked.is_some() {
            return Err(Error::Invalid(format!("token {id:?} is already revoked")));
        }
        self.catalog.put(&[Token { revoked: Some(crate::jobs::now()), ..token }]).await
    }

    /// Collects what retention, pins and readers allow: of `target`, or of everything.
    pub(crate) async fn gc(&self, target: Option<String>) -> Result<fg_model::rpc::GcReport> {
        let window = retention(std::env::var("FG_RETENTION").ok().as_deref())?;
        let now = crate::jobs::now().0 as u64;
        // A target table or view is collected without the age window.
        let before = if target.is_some() { now } else { now.saturating_sub(window.as_micros() as u64) };
        let q = Query { filter: Some("pinned = ?".into()), binds: vec![true.into()], ..Query::default() };
        let pinned = self.catalog.rows::<fg_model::record::Job>(q).await?.into_iter().map(|j| j.id).collect();
        let reading = {
            let fleet = self.fleet.lock().unwrap();
            let heads = fleet.leases.values().flat_map(|h| &h.lease.heads);
            heads.filter_map(|(_, t, v)| Some((*t, (*v)?))).collect()
        };
        let grace = self.config.lease_ttl.as_micros() as u64;
        let plan = fg_store::gc::GcPlan { target, before, pinned, reading, grace };
        fg_store::gc::sweep(&self.store, &self.catalog, &plan).await
    }

    /// `fg retry`: the job again, from its record.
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
            let ops: std::collections::BTreeSet<String> = self.job_ops(&ir)?;
            let more = filter.map(|f| format!(" AND ({f})")).unwrap_or_default();
            let slice = |op: String| {
                let sql = format!("SELECT _id FROM fg.errors WHERE job = $1 AND op = $2{more}");
                Slice { params: serde_json::json!([job.to_string(), op]).to_string(), op, sql }
            };
            options.slices = ops.into_iter().map(slice).collect();
        }
        let meta = JobMeta {
            bundle: record.bundle,
            git_commit: record.git_commit,
            git_dirty_hash: record.git_dirty_hash,
            client_host: record.client_host,
            targets: serde_json::from_str(&record.targets).unwrap_or_default(),
            lock: None,
            ops: vec![],
        };
        let submit = Submit { ir: ir.into_bytes(), options, workers: defs, meta };
        self.submit(&submit).await
    }

    /// The op names of a recorded graph.
    fn job_ops(&self, ir: &str) -> Result<std::collections::BTreeSet<String>> {
        let graph = fg_logic::ir::GraphSpec::decode(ir.as_bytes())?;
        let ops = graph.nodes.values().filter_map(|n| match n {
            fg_logic::ir::Node::Column { op, .. } | fg_logic::ir::Node::Rows { op, .. } => {
                Some(op.name.clone())
            }
            fg_logic::ir::Node::Value { op, .. } | fg_logic::ir::Node::Actor { op, .. } => {
                Some(op.name.clone())
            }
            fg_logic::ir::Node::Writer { .. } | fg_logic::ir::Node::View { .. } => None,
        });
        Ok(ops.collect())
    }

    /// `fg doctor`: one check per source, each mapped to its line; nothing is written.
    pub(crate) async fn doctor(&self) -> Vec<Check> {
        let check = |name: &str, ok: bool, detail: String| Check { name: name.into(), ok, detail };
        let (nodes, stalled) = {
            let fleet = self.fleet.lock().unwrap();
            let over = fleet.nodes.values().filter_map(|n| Some((n.hello.as_ref()?, n.load)));
            let over: Vec<String> =
                over.filter(|(h, l)| l.budget_used > h.budget).map(|(h, _)| h.node.clone()).collect();
            let runs = self.runs.lock().unwrap();
            let idle = crate::metrics::Meter::default();
            let stalled = runs.iter().filter(|(_, r)| {
                let now = r.since.elapsed();
                let meter = |op: &String| r.meters.get(op).unwrap_or(&idle);
                r.open > 0 && r.ops.keys().any(|op| meter(op).stalled(now, Duration::ZERO, true))
            });
            (over, stalled.map(|(j, _)| j.to_string()).collect::<Vec<_>>())
        };
        let mut out = vec![];
        let capacities = self.fleet.lock().unwrap().capacities();
        let none = capacities.is_empty();
        out.push(check("nodes", !none, format!("{} node(s) connected", capacities.len())));
        out.push(check("budget", nodes.is_empty(), format!("over budget: {nodes:?}")));
        out.push(check("stall", stalled.is_empty(), format!("no commit for 60 s: {stalled:?}")));
        let versions = self.catalog.tables().await.map(|t| t.len());
        out.push(match versions {
            Ok(n) => check("catalog", true, format!("{n} table(s)")),
            Err(e) => check("catalog", false, e.to_string()),
        });
        out
    }
}
