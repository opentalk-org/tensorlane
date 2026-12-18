use super::{Session, configuration};
use std::{
    env,
    io::{self, Write},
    path::Path,
};
use tl_api::{Plan, PlanSummary, Selection, Target, Volume};
use tl_core::{Result, invalid, repo_path, runtime};
use tl_repo::GitRepository;

fn target(root: &Path, cwd: &Path, raw: String, mut names: Vec<String>) -> Result<Target> {
    let path = match raw.split_once(':') {
        Some((path, name)) if names.is_empty() && !name.is_empty() => {
            names.push(name.into());
            path
        }
        Some(_) => return Err(invalid("use file.tlane:name or file.tlane followed by names")),
        None if raw.ends_with(".tlane") => &raw,
        None if names.is_empty() && !raw.contains(['/', '\\']) => return Ok(Target::Preset(raw)),
        None => return Err(invalid("expected a .tlane file or a preset")),
    };
    let path = repo_path(path.trim_start_matches("./"))?;
    let relative = cwd.strip_prefix(root).map_err(runtime)?.join(path);
    let path = relative.to_str().ok_or_else(|| invalid("expected a UTF-8 target"))?;
    Ok(Target::File { path: path.into(), names })
}

pub(super) fn prepare(
    store: Option<String>,
    branch: Option<String>,
    args: (String, Vec<String>),
    from_ref: Option<String>,
    cache: Option<String>,
    locked: bool,
) -> Result<(std::path::PathBuf, std::path::PathBuf, Plan)> {
    let cwd = env::current_dir().map_err(runtime)?;
    let repo = GitRepository::open(&cwd).map_err(|_| invalid("expected a Git working tree"))?;
    let root = repo.root();
    let target = target(root, &cwd, args.0, args.1)?;
    let settings = configuration(root, store, branch)?;
    let (source, overrides) = repo.proposal(&settings.store, locked, |view| {
        Ok(tl_lang::project_manifest(view, None)?.deps.into_keys().collect())
    })?;
    let request = Plan {
        source,
        overrides,
        selection: Selection { target, from_ref, cache },
        branch: settings.branch,
        local_branch: settings.local_branch,
        user_branch: settings.user_branch,
        locked,
    };
    Ok((settings.store, root.to_path_buf(), request))
}

pub(super) fn submit<T, F: std::future::Future<Output = Result<T>>>(
    store: &Path,
    root: &Path,
    send: impl FnOnce(Session) -> F,
) -> Result<T> {
    let binary = env::current_exe().map_err(runtime)?;
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(runtime)?
        .block_on(async { send(Session::connect_in(store, Some(&binary), Some(root)).await?).await })
}

pub fn local_plan(
    store: Option<String>,
    branch: Option<String>,
    args: (String, Vec<String>),
    from_ref: Option<String>,
    cache: Option<String>,
    locked: bool,
    json: bool,
) -> Result<u8> {
    let (store, root, request) = prepare(store, branch, args, from_ref, cache, locked)?;
    let view = submit(&store, &root, |session| async move { session.plan(request).await })?;
    crate::tools::emit(|out| {
        if json {
            serde_json::to_writer(&mut *out, &view)?;
            writeln!(out)
        } else {
            display(out, &view)
        }
    })?;
    Ok(0)
}

fn display(out: &mut dyn Write, plan: &PlanSummary) -> io::Result<()> {
    writeln!(out, "Branch {}   Seed {}", plan.branch, plan.seed.as_deref().unwrap_or("empty"))?;
    for node in &plan.nodes {
        write!(out, "{}  {}  {}", node.state, node.name, node.persistence)?;
        if !node.outputs.is_empty() {
            write!(out, "  outputs {}", node.outputs.join(", "))?;
        }
        if !node.reasons.is_empty() {
            write!(out, "  {}", node.reasons.join(", "))?;
        }
        if node.pending {
            write!(out, "  pending observations")?;
        }
        if node.pruned {
            write!(out, "  pruned")?;
        }
        writeln!(out)?;
    }
    for stage in &plan.stages {
        write!(out, "{}  {}  ", stage.name, stage.work)?;
        match &stage.volume {
            Volume::Exact { chunks, rows_upper_bound } => {
                writeln!(out, "{chunks} chunks, at most {rows_upper_bound} input rows")?
            }
            Volume::Dynamic { blocked_by } if blocked_by.is_empty() => writeln!(out, "dynamic")?,
            Volume::Dynamic { blocked_by } => writeln!(out, "dynamic, blocked by {}", blocked_by.join(", "))?,
        }
    }
    writeln!(out, "{} cached, {} stages", plan.cached, plan.stages.len())?;
    if let Some(time) = plan.est_worker_s {
        writeln!(out, "Estimated worker time {time:.3} s")?;
    }
    if let Some(cost) = plan.est_usd {
        writeln!(out, "Estimated cost USD {cost}")?;
    }
    for warning in &plan.warnings {
        writeln!(out, "Warning  {warning}")?;
    }
    writeln!(out, "plan_hash {}", plan.plan_hash)
}

pub struct RunOptions {
    pub store: Option<String>,
    pub branch: Option<String>,
    pub from_ref: Option<String>,
    pub cache: Option<String>,
    pub expected: Option<String>,
    pub message: Option<String>,
    pub detach: bool,
    pub locked: bool,
    pub json: bool,
}

pub fn local_run(args: (String, Vec<String>), options: RunOptions) -> Result<u8> {
    let (store, root, plan) =
        prepare(options.store, options.branch, args, options.from_ref, options.cache, options.locked)?;
    let run = tl_api::Run {
        plan,
        expected_plan_hash: options.expected,
        message: options.message.unwrap_or_default(),
        detach: options.detach,
    };
    let info = submit(&store, &root, |session| async move { session.run(run).await })?;
    super::observation::display(&info, options.json, false, false, false)?;
    Ok(crate::wait_exit(&info.progress.state, false).unwrap_or(0))
}
