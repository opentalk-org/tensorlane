use super::local;
use crate::{tools::emit, wait_exit};
use serde_json::json;
use tl_api::{Observe, RunInfo, RunState};
use tl_core::Result;

pub(crate) fn duration(raw: &str) -> std::result::Result<u64, &'static str> {
    let split = raw.find(|c: char| !c.is_ascii_digit()).unwrap_or(raw.len());
    let (n, unit) = raw.split_at(split);
    let scale = match unit {
        "ms" => 1,
        "s" => 1000,
        "m" => 60_000,
        "h" => 3_600_000,
        _ => return Err("expected ms, s, m or h"),
    };
    n.parse::<u64>().ok().and_then(|v| v.checked_mul(scale)).ok_or("invalid duration")
}

mod diagnostics;
pub use diagnostics::Detail;

pub(super) fn display(info: &RunInfo, json: bool, detail: &Detail, timed_out: bool) -> Result<()> {
    let failures = detail.failures(info);
    let groups = detail.groups(&failures);
    let progress = &info.progress;
    let (status, commit) = match &progress.state {
        RunState::Queued => ("queued", None),
        RunState::Running => ("running", None),
        RunState::Succeeded(id) => ("succeeded", Some(id)),
        RunState::Partial(id) => ("partial", Some(id)),
        RunState::Failed => ("failed", info.failed_commit.as_ref()),
        RunState::Cancelled => ("cancelled", info.failed_commit.as_ref()),
    };
    emit(|out| {
        if json {
            let mut view = json!({
                "run_id":progress.run, "sequence":progress.sequence,
                "status":status, "commit":commit, "branch":info.branch,
                "git_sha":info.git_sha, "run_message":info.run_message, "plan_hash":info.plan_hash,
                "leases":info.leases, "cached":info.cached, "timed_out":timed_out,
                "completed_rows":progress.completed_rows, "failed_rows":progress.failed_rows,
                "prefetched_rows":progress.prefetched_rows, "error":info.error.as_ref().map(ToString::to_string)
            });
            if let Some(live) = &info.live {
                view["live"] = json!(live);
            }
            if let Some(error) = &info.error {
                view["code"] = json!(error.code());
            }
            if let Some(id) = &info.retry_of {
                view["retry_of"] = json!(id);
            }
            if detail.workers {
                view["workers"] = json!(info.workers);
            }
            if detail.errors {
                view["errors"] = json!(failures.iter().map(|f| f.message.as_ref()).collect::<Vec<_>>());
                view["error_details"] = json!(failures);
            }
            if let Some(groups) = groups {
                view["groups"] = json!(groups);
            }
            return writeln!(out, "{view}");
        }
        writeln!(
            out,
            "{}  {status}  {}  {} rows  {} leases",
            progress.run, info.git_sha, progress.completed_rows, info.leases
        )?;
        if let Some(p) = &info.live {
            writeln!(
                out,
                "Stages {} complete  {} pending  {} cached  {} failed rows  {} prefetched",
                p.completed_stages,
                p.pending_stages,
                info.cached,
                progress.failed_rows,
                progress.prefetched_rows
            )?;
            writeln!(
                out,
                "Known input at most {} rows  {} dynamic stages  {:.2}/{:.2} rows/s (5m/15m)",
                p.known_input_rows_upper_bound, p.dynamic_inputs, p.rows_per_s_5m, p.rows_per_s_15m
            )?;
            write!(out, "{} commits  {:.2}/s", p.commits, p.commits_per_s)?;
            if let (Some(age), Some(ms)) = (p.last_commit_age_ms, p.commit_latency_ms) {
                write!(out, "  last commit {age} ms ago in {ms:.2} ms")?;
            }
            if let Some(eta) = p.stage_eta_s {
                write!(out, "  estimated {eta:.1} s remaining")?;
            }
            writeln!(out, "{}", if p.stalled { "  STALL DETECTED" } else { "" })?;
        }
        if timed_out {
            writeln!(out, "Wait timed out")?;
        }
        if detail.workers {
            if let Some(p) = &info.live {
                super::workers(out, &p.nodes)?;
            }
            for (id, count) in &info.workers {
                writeln!(out, "Worker {id}  {count} active")?;
            }
        }
        if detail.errors {
            for failure in &failures {
                writeln!(
                    out,
                    "{}  {}  {}",
                    failure.op.unwrap_or("run"),
                    failure.id.unwrap_or(""),
                    failure.message
                )?;
            }
        } else if let Some(error) = &info.error {
            writeln!(out, "{error}")?;
        }
        if let Some(groups) = groups {
            for (value, count) in groups {
                writeln!(out, "{count}  {value}")?;
            }
        }
        Ok(())
    })
}

pub(crate) fn retry(
    store: Option<String>,
    branch: Option<String>,
    run: Option<String>,
    workers: Option<std::num::NonZeroU32>,
    only_errors: bool,
    filter: Option<String>,
    json: bool,
) -> Result<u8> {
    let info = local(store, branch, |session, branch| async move {
        session.retry(tl_api::Retry { branch, run, only_errors, filter, workers }).await
    })?;
    display(&info, json, &Detail::default(), false)?;
    Ok(wait_exit(&info.progress.state, false).unwrap_or(1))
}

pub(crate) fn observe(
    store: Option<String>,
    branch: Option<String>,
    run_id: Option<String>,
    mode: Observe,
    mut detail: Detail,
    json: bool,
) -> Result<u8> {
    // Watch defaults only enrich the terminal view. JSON keeps one summary
    // shape for live, reconnected and restored runs unless asked for detail.
    if matches!(mode, Observe::Watch) && !json {
        detail.workers = true;
        detail.group_by.get_or_insert_with(|| "op".into());
    }
    let wait = matches!(mode, Observe::Wait { .. });
    let (path, root, branch) = super::selected(store, branch)?;
    let remote = path.as_path();
    let last = super::plan::submit(remote, &root, |session| async move {
        session
            .follow(Some(remote), branch, run_id, mode, |info| {
                display(info, json, &detail, wait && !info.progress.state.terminal())
            })
            .await
    })?;
    Ok(if wait { wait_exit(&last.progress.state, true).unwrap() } else { 0 })
}

pub(crate) fn cancel(
    store: Option<String>,
    branch: Option<String>,
    run_id: String,
    json: bool,
) -> Result<u8> {
    let applied = local(store, branch, |session, _| async move { session.cancel_run(run_id).await })?;
    emit(|out| {
        if json {
            writeln!(out, "{}", json!({"cancelled":applied}))
        } else if applied {
            writeln!(out, "Cancellation requested")
        } else {
            writeln!(out, "No active work to cancel")
        }
    })?;
    Ok(0)
}

struct Listing {
    json: bool,
    first: bool,
}
impl Listing {
    fn new(json: bool) -> Self {
        Self { json, first: true }
    }
    fn row(&mut self, entry: &impl serde::Serialize, text: std::fmt::Arguments<'_>) -> Result<()> {
        emit(|out| {
            if self.json {
                write!(out, "{}", if self.first { "[" } else { "," })?;
                self.first = false;
                serde_json::to_writer(out, entry)?;
                Ok(())
            } else {
                writeln!(out, "{text}")
            }
        })
    }
    fn finish(self) -> Result<u8> {
        if self.json {
            emit(|out| writeln!(out, "{}", if self.first { "[]" } else { "]" }))?;
        }
        Ok(0)
    }
}

pub(crate) fn log(store: Option<String>, branch: Option<String>, limit: u32, json: bool) -> Result<u8> {
    local(store, branch, |session, branch| async move {
        let mut output = Listing::new(json);
        session
            .log(branch, limit, |entry| {
                output.row(
                    entry,
                    format_args!(
                        "{}  {}  {}  {}  {}  {}",
                        entry.commit,
                        entry.git_sha,
                        entry.run_id,
                        entry.status,
                        entry.completed_rows,
                        entry.run_message
                    ),
                )
            })
            .await?;
        output.finish()
    })
}

pub(crate) fn maintenance(
    store: Option<String>,
    branch: Option<String>,
    json: bool,
    request: impl FnOnce(String) -> tl_api::Maintenance,
) -> Result<u8> {
    local(store, branch, |session, branch| async move {
        let mut output = Listing::new(json);
        session.maintenance(request(branch), |entry| output.row(entry, format_args!("{entry:?}"))).await?;
        output.finish()
    })
}

pub(crate) fn branches(store: Option<String>, json: bool) -> Result<u8> {
    local(store, None, |session, _| async move {
        let mut output = Listing::new(json);
        session
            .refs(|entry| {
                output.row(entry, format_args!("{}  {}  {}", entry.name, entry.commit, entry.updated_at))
            })
            .await?;
        output.finish()
    })
}

pub(crate) fn change_branch(
    store: Option<String>,
    branch: Option<String>,
    change: tl_api::BranchChange,
    json: bool,
) -> Result<u8> {
    local(store, branch, |session, branch| async move {
        let commit = session.change_branch(branch.clone(), change).await?;
        emit(|out| {
            if json {
                writeln!(out, "{}", json!({"branch":branch,"commit":commit}))
            } else if let Some(id) = commit {
                writeln!(out, "{branch}  {id}")
            } else {
                writeln!(out, "Deleted {branch}")
            }
        })?;
        Ok(0)
    })
}

pub(crate) fn pin(
    mut store: Option<String>,
    branch: Option<String>,
    json: bool,
    target: String,
    id: Option<String>,
    reference: Option<String>,
) -> Result<u8> {
    use tl_api::Maintenance;
    let (mut path, remove) = match (target.as_str(), id, reference.as_ref()) {
        ("ls", None, None) => return maintenance(store, branch, json, |_| Maintenance::Pins),
        ("rm", Some(id), None) => (id, true),
        ("ls" | "rm", _, _) | (_, Some(_), _) => {
            return Err(tl_core::invalid("expected pin ls or pin rm <path|id>"));
        }
        _ => (target, false),
    };
    if let Some((boundary, _)) = path.match_indices(':').nth(1) {
        let owner = &path[..boundary];
        if !tl_run::remote_name(owner) || store.as_ref().is_some_and(|s| s != owner) {
            return Err(tl_core::invalid("expected a matching alias:project for this pin"));
        }
        store = Some(owner.to_owned());
        path.drain(..=boundary);
    }
    maintenance(store, branch, json, |branch| {
        if remove {
            Maintenance::Unpin(path)
        } else {
            Maintenance::Pin {
                reference: reference.or_else(|| path.contains(':').then_some(branch)),
                target: path,
            }
        }
    })
}

pub(crate) fn push(
    store: Option<String>,
    branch: Option<String>,
    from: Option<String>,
    to: String,
    json: bool,
    copy: crate::CopyPack,
) -> Result<u8> {
    let (path, root, default) = super::selected(store, None)?;
    let source = from.unwrap_or(default);
    let repo = tl_repo::GitRepository::open(&root)?;
    let (preview, _) = repo.proposal(&path, true, |_| Ok(Default::default()))?;
    tl_lang::project_pins(&repo.at_preview(&preview)?, true)?;
    let selected = path.to_str().filter(|s| tl_run::remote_name(s));
    let id = super::plan::submit(&path, &root, |session| async move {
        if let Some(alias) = selected {
            session.hosted_push(alias, source, &to, branch, preview).await
        } else {
            session.promote(&source, &to, branch, preview, copy).await
        }
    })?;
    receipt(&id, json)
}

pub(crate) fn receipt(commit: &str, json: bool) -> Result<u8> {
    emit(|out| if json { writeln!(out, "{}", json!({"commit":commit})) } else { writeln!(out, "{commit}") })?;
    Ok(0)
}
