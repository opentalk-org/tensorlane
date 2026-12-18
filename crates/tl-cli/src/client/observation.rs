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

pub(super) fn display(
    info: &RunInfo,
    json: bool,
    workers: bool,
    errors: bool,
    timed_out: bool,
) -> Result<()> {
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
            if let Some(id) = &info.retry_of {
                view["retry_of"] = json!(id);
            }
            if workers {
                view["workers"] = json!(info.workers);
            }
            if errors {
                view["errors"] = json!(info.error.iter().map(ToString::to_string).collect::<Vec<_>>());
            }
            return writeln!(out, "{view}");
        }
        writeln!(
            out,
            "{}  {status}  {}  {} rows  {} leases",
            progress.run, info.git_sha, progress.completed_rows, info.leases
        )?;
        if timed_out {
            writeln!(out, "Wait timed out")?;
        }
        if workers {
            for (id, count) in &info.workers {
                writeln!(out, "Worker {id}  {count} active")?;
            }
        }
        if let Some(error) = &info.error {
            writeln!(out, "{error}")?;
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
    display(&info, json, false, false, false)?;
    Ok(wait_exit(&info.progress.state, false).unwrap_or(1))
}

pub(crate) fn observe(
    store: Option<String>,
    branch: Option<String>,
    run_id: Option<String>,
    mode: Observe,
    workers: bool,
    errors: bool,
    json: bool,
) -> Result<u8> {
    let wait = matches!(mode, Observe::Wait { .. });
    let last = local(store, branch, |session, branch| async move {
        session
            .observe(branch, run_id, mode, |info| {
                display(info, json, workers, errors, wait && !info.progress.state.terminal())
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
