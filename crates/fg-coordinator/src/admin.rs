//! Operations: tokens, garbage collection, retry and doctor.
//!
//! - A token's hosts and policy belong to node tokens, an owner token has no organization, and a
//!   policy must parse: `fg_store::auth` reads an unparseable one as no policy.
//! - `gc` keeps the latest versions, pinned jobs' versions, what leases read, and (with no target)
//!   everything younger than `FG_RETENTION`.
//! - `fg retry` resubmits a job from its record: its IR, options, workers and code. With
//!   `--only-errors` or `--filter`, each op runs only the calls `fg.errors` recorded for the job
//!   (one slice per op); `--workers N` sets the workers' count, which no key holds.
//! - `fg doctor` reads what exists (preflight, node budgets, stalls, a GC dry run) and writes
//!   nothing.

use crate::Shared;
use crate::jobs::ControlError;
use fg_model::fleet::Token;
use fg_model::ids::JobId;
use fg_model::record::Query;
use fg_model::rpc::{Check, JobMeta, RunOptions, Slice, Submit, TokenKind, WorkerDef};
use fg_model::{Error, Result};
use fg_store::auth;
use std::time::Duration;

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
        let plan = fg_store::gc::GcPlan { target, before, pinned, reading };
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
                let sql = format!("SELECT call FROM fg.errors WHERE job = $1 AND op = $2{more}");
                Slice { params: serde_json::json!([job.to_string(), op]).to_string(), op, sql }
            };
            options.slices = ops.into_iter().map(slice).collect();
        }
        let meta = JobMeta {
            bundle: record.bundle.map(|b| b.to_string()),
            git_commit: record.git_commit,
            git_dirty_hash: record.git_dirty_hash,
            client_host: record.client_host,
            targets: serde_json::from_str(&record.targets).unwrap_or_default(),
            lock: None,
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
