//! Plans, runs and what became of them.
use std::{env, process::Stdio, time::Duration};

use futures_util::TryStreamExt;
use serde_json::json;
use tl_api::RunInfo;
use tl_core::{Error, Result, invalid, runtime};
use tokio::{
    io::{AsyncBufReadExt, BufReader},
    time::{Instant, timeout_at},
};

use crate::{
    args::{RunFlags, SelectionArgs},
    hosted,
    output::{Detail, display, either, either_with, emit},
    place::{Again, Order, Place},
    settings::{Location, Selected},
    source::{self, blocking},
    wait_exit,
};

/// Names the process that waits for a detached run to start, in the one that carries it.
const DETACHED: &str = "TL_DETACHED_FROM";

/// A proxy ends a request that is silent for longer.
const SLICE: Duration = Duration::from_secs(25);
/// Beyond a deadline, for an answer that is on its way.
const GRACE: Duration = Duration::from_secs(5);

/// Whether this process carries a detached run. Its workers inherit the variable, but not the parent.
fn carries() -> bool {
    let from = env::var(DETACHED).ok().and_then(|pid| pid.parse().ok());
    from.is_some() && from == rustix::process::getppid().map(|pid| pid.as_raw_nonzero().get())
}

pub(super) async fn order(selected: &Selected, args: SelectionArgs, locked: bool) -> Result<Order> {
    let selected = selected.clone();
    blocking(move || ordered(&selected, args, locked)).await
}

fn ordered(selected: &Selected, args: SelectionArgs, locked: bool) -> Result<Order> {
    let cwd = env::current_dir().map_err(runtime)?;
    // Both sides of the comparison without symbolic links.
    let cwd = cwd.canonicalize().map_err(runtime)?;
    let (target, snapshot) = match &selected.location {
        Location::Remote { .. } => hosted::target(&cwd, &args.target, &args.names)?,
        Location::Local(_) | Location::Bucket(_) => {
            let root = selected.root.canonicalize().map_err(runtime)?;
            (source::target(&root, &cwd, &args.target, &args.names)?, None)
        }
    };
    Ok(Order {
        target,
        snapshot,
        cache: args.cache,
        from: args.from,
        try_rows: None,
        locked,
        message: String::new(),
        expected_plan_hash: None,
    })
}

pub(crate) async fn plan(
    place: &dyn Place,
    selected: &Selected,
    args: SelectionArgs,
    locked: bool,
    json: bool,
) -> Result<u8> {
    let plan = place.plan(order(selected, args, locked).await?).await?;
    either_with(json, &plan, |out| crate::output::plan(out, &plan))
}

/// Whether this command only starts another process that carries the run. A run on a server needs none.
pub(crate) fn hands_over(selected: &Selected, flags: &RunFlags) -> bool {
    flags.detach && !matches!(selected.location, Location::Remote { .. }) && !carries()
}

/// Start this command again in a session of its own, and wait until its run has started.
pub(crate) async fn hand_over(json: bool) -> Result<u8> {
    let mut command = tokio::process::Command::new(env::current_exe().map_err(runtime)?);
    if !json {
        // So that the child reports every error, also one before its run, where this process reads it.
        command.arg("--json");
    }
    command.args(env::args_os().skip(1)).env(DETACHED, std::process::id().to_string());
    command.stdin(Stdio::null()).stdout(Stdio::piped()).stderr(Stdio::null());
    let mut child = command.spawn().map_err(runtime)?;
    let stdout = child.stdout.take().ok_or_else(|| runtime("the detached run has no output"))?;
    let line = BufReader::new(stdout).lines().next_line().await.map_err(runtime)?;
    let line = line.ok_or_else(|| runtime("the detached run ended before it started"))?;
    #[derive(serde::Deserialize)]
    #[serde(untagged)]
    enum Said {
        Started(Box<RunInfo>),
        Refused { error: String },
    }
    match serde_json::from_str(&line).map_err(runtime)? {
        Said::Started(info) => {
            display(&info, json, &Detail::default(), false)?;
            Ok(wait_exit(&info.progress.state, false).unwrap_or(0))
        }
        // Already what a program expects, with the code of the error.
        Said::Refused { .. } if json => {
            emit(|out| writeln!(out, "{line}"))?;
            Ok(1)
        }
        Said::Refused { error } => Err(Error::Runtime(error)),
    }
}

/// The other side of [`hand_over`]: say how the run started, then stay until it ends.
async fn carry(place: &dyn Place, order: Order) -> Result<u8> {
    // Without a terminal, closing one does not end the run.
    rustix::process::setsid().map_err(runtime)?;
    let started = match place.run(order, true).await {
        Ok(info) => info,
        Err(error) => {
            emit(|out| writeln!(out, "{}", crate::dispatch::diagnostic(&error)))?;
            return Ok(1);
        }
    };
    emit(|out| writeln!(out, "{}", json!(started)))?;
    place.states(&started).try_for_each(|_| async { Ok(()) }).await?;
    Ok(0)
}

pub(crate) async fn run(
    place: &dyn Place,
    selected: &Selected,
    args: SelectionArgs,
    flags: RunFlags,
    locked: bool,
    json: bool,
) -> Result<u8> {
    let order = Order {
        try_rows: flags.try_rows,
        message: flags.message.unwrap_or_default(),
        expected_plan_hash: flags.plan,
        ..order(selected, args, locked).await?
    };
    if flags.detach && carries() {
        return carry(place, order).await;
    }
    let info = match flags.continuous {
        true => place.follow(order, flags.debounce).await?,
        false => place.run(order, flags.detach).await?,
    };
    display(&info, json, &Detail::default(), false)?;
    Ok(wait_exit(&info.progress.state, false).unwrap_or(0))
}

pub(crate) async fn retry(place: &dyn Place, again: Again, json: bool) -> Result<u8> {
    let info = place.retry(again).await?;
    display(&info, json, &Detail::default(), false)?;
    Ok(wait_exit(&info.progress.state, false).unwrap_or(1))
}

pub(crate) async fn cancel(place: &dyn Place, run: &str, json: bool) -> Result<u8> {
    let applied = place.cancel(run).await?;
    let text = if applied { "Cancellation requested" } else { "No active work to cancel" };
    either(json, &json!({ "cancelled": applied }), text)
}

pub(crate) async fn status(
    place: &dyn Place,
    run: Option<&str>,
    watch: bool,
    mut detail: Detail,
    json: bool,
) -> Result<u8> {
    // Watch defaults only enrich the terminal view. JSON keeps one shape unless asked for detail.
    if watch && !json {
        detail.watched();
    }
    let info = place.run_info(run).await?;
    display(&info, json, &detail, false)?;
    if watch {
        let mut states = place.states(&info);
        while let Some(info) = states.try_next().await? {
            display(&info, json, &detail, false)?;
        }
    }
    Ok(0)
}

pub(crate) async fn wait(
    place: &dyn Place,
    run: Option<&str>,
    timeout: Option<Duration>,
    json: bool,
) -> Result<u8> {
    let start = Instant::now();
    let deadline = timeout.map(|limit| start.checked_add(limit).filter(|at| at.checked_add(GRACE).is_some()));
    let deadline = deadline.map(|at| at.ok_or_else(|| invalid("the timeout is too long"))).transpose()?;
    let mut last: Option<RunInfo> = None;
    loop {
        let left = deadline.map_or(SLICE, |at| at.saturating_duration_since(Instant::now()).min(SLICE));
        let known = last.as_ref().map(|info| info.progress.run.clone());
        let asked = place.settled(known.as_deref().or(run), left);
        let info = match deadline {
            None => asked.await?,
            Some(at) => match timeout_at(at + GRACE, asked).await {
                Ok(info) => info?,
                Err(_) => break,
            },
        };
        let over = info.progress.state.terminal() || deadline.is_some_and(|at| Instant::now() >= at);
        last = Some(info);
        if over {
            break;
        }
    }
    let Some(last) = last else {
        either(json, &json!({ "timed_out": true }), "Timed out before the run said anything")?;
        return Ok(2);
    };
    display(&last, json, &Detail::default(), !last.progress.state.terminal())?;
    wait_exit(&last.progress.state, true).ok_or_else(|| runtime("the run has no exit code"))
}
