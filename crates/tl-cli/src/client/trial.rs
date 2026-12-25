//! `tl run --try N`: recompute the first N rows of each target with the
//! checkout's code into a throwaway branch. The owner does all of it.
use super::{observation, plan::RunOptions};
use tl_api::{Plan, Run, Target, Trial};
use tl_core::Result;

/// `named` is the `--branch` flag: here it names the try branch. The branch
/// being tried is the one the command would select without that flag.
pub(super) fn run(
    store: Option<String>,
    named: Option<String>,
    mut plan: Plan,
    options: RunOptions,
    rows: std::num::NonZeroU64,
    json: bool,
) -> Result<u8> {
    let (store, root, real) = super::selected(store, None)?;
    let first = match &plan.selection.target {
        Target::File { path, names } => names.first().map(|name| format!("{path}:{name}")),
        Target::Preset(_) => None,
    };
    plan.branch = Some(real);
    let run = Run {
        plan,
        expected_plan_hash: None,
        message: options.message.unwrap_or_default(),
        detach: options.detach,
        trial: Some(Trial { rows, into: named }),
    };
    let info = super::plan::submit(&store, &root, |session| async move { session.run(run).await })?;
    observation::display(&info, json, &Default::default(), false)?;
    if !json && let Some(first) = first {
        let branch = &info.branch;
        crate::tools::emit(|out| {
            writeln!(out, "Try branch {branch}: inspect with")?;
            writeln!(out, "  tl sql 'SELECT * FROM \"{branch}\".\"{first}\" ORDER BY _pos'")?;
            writeln!(out, "  tl ui --branch {branch}")
        })?;
    }
    Ok(crate::wait_exit(&info.progress.state, false).unwrap_or(0))
}
