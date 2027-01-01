//! What a run of each file would do, and the tables of a version.
use futures_util::{FutureExt, StreamExt, stream};
use tl_api::{FilePlan, PlanFiles, Revision, SnapshotTables, Source};
use tl_core::{Error, Map, Result, Set};
use tl_engine::{Engine, resolve_target};
use tl_run::{Caller, CommitId};
use tl_server::Frozen;

use super::HostOperations;
use super::code::Code;
use super::committed::sources;
use crate::project::Project;
use crate::source::{blocking, repository};

/// Files that are planned at once.
const PLANS: usize = 8;
/// Tables of one page.
const TABLES: usize = 256;

pub(super) async fn files(
    host: &HostOperations,
    caller: &Caller,
    branch: &str,
    commit: Option<CommitId>,
    source_only: bool,
) -> Result<PlanFiles> {
    let (project, hosted) = (&*host.project, host.fixed().await?);
    caller.scope.branch(branch)?;
    if let Some(commit) = &commit {
        // Its code is read with the rights of this server, so whoever asks has to be able to see it first.
        Engine::log(&project.engine, caller, commit, 1).await?;
    }
    // Read before the code, so that a change in between makes the plan look old rather than new.
    let print = if hosted || commit.is_some() {
        None
    } else {
        let root = project.root.clone();
        blocking(move || Ok(repository(&root)?.fingerprint(&root)?.map(|print| print.to_string()))).await?
    };
    let compiled = if source_only {
        None
    } else {
        let source = commit.clone().map_or(Source::Current, Source::Recorded);
        Some(sources(project, hosted).freeze(branch, &source, &Map::new()).await?)
    };
    let source = match commit {
        Some(commit) => Revision::Commit(commit),
        // Its newest code, which has no other name: a hosted project takes no proposals.
        None if hosted => Revision::Checkout,
        None => {
            let root = project.root.clone();
            let (now, overrides) = blocking(move || Code::Checkout.freeze(&repository(&root)?)).await?;
            if compiled.as_ref().is_some_and(|frozen| now != frozen.preview) {
                return Err(Error::PlanStale);
            }
            Revision::Proposed(now, overrides)
        }
    };
    let plans = match &compiled {
        Some(frozen) => plans(project, caller, branch, frozen).await,
        None => Vec::new(),
    };
    Ok(PlanFiles { source, hosted, fingerprint: print, plans })
}

/// The plan of each file. All that can be are made from one read of the store.
async fn plans(project: &Project, caller: &Caller, branch: &str, frozen: &Frozen) -> Vec<FilePlan> {
    let names = frozen.compilation.names.tables.keys();
    // Those of dependencies start with the alias.
    let files = names.filter_map(|name| name.rsplit_once(':')).map(|(file, _)| file);
    let files: Set<&str> = files.filter(|file| !file.starts_with('@') && file.ends_with(".tlane")).collect();
    let files: Vec<_> = files.into_iter().collect();
    let together = if files.len() > 1 {
        // What a file needs may fail to be read for all. Alone, each says so itself.
        project.engine.plan_files(caller, &frozen.compilation, branch, &files).await.unwrap_or_default()
    } else {
        Vec::new()
    };
    let known = together.into_iter().chain(std::iter::repeat(None));
    let plans = files.into_iter().zip(known).map(async |(file, known)| match known {
        Some(summary) => FilePlan { file: file.to_owned(), summary: Some(summary), error: None },
        None => plan(project, caller, branch, frozen, file).await,
    });
    // The compiler cannot tell that the closure is `Send` once this is part of a larger future.
    stream::iter(plans).buffered(PLANS).collect().boxed().await
}

/// A file that has no plan says why, and the others still have theirs.
async fn plan(project: &Project, caller: &Caller, branch: &str, frozen: &Frozen, file: &str) -> FilePlan {
    let planned = async {
        let targets = resolve_target(&frozen.compilation.names, file)?.into_iter().map(|(_, target)| target);
        let targets: Vec<_> = targets.collect::<Set<_>>().into_iter().collect();
        Ok::<_, Error>(
            Engine::plan(&project.engine, caller, &frozen.compilation, branch, &targets, None).await?.summary,
        )
    };
    let (summary, error) = match planned.await {
        Ok(summary) => (Some(summary), None),
        Err(error) => (None, Some(error.to_string())),
    };
    FilePlan { file: file.to_owned(), summary, error }
}

pub(super) async fn tables(
    project: &Project,
    caller: &Caller,
    commit: CommitId,
    after: Option<&str>,
) -> Result<SnapshotTables> {
    let (found, version) = futures_util::try_join!(
        Engine::tables(&project.engine, caller, &commit),
        Engine::log(&project.engine, caller, &commit, 1)
    )?;
    let run_id = version.into_iter().next().map(|version| version.run_id).unwrap_or_default();
    Ok(page(run_id, found.into_keys().filter(|name| after.is_none_or(|after| name.as_str() > after))))
}

/// The first names, and where to go on if there are more. They come in order.
fn page(run_id: String, mut names: impl Iterator<Item = String>) -> SnapshotTables {
    let page: Vec<String> = names.by_ref().take(TABLES).collect();
    let next = names.next().and_then(|_| page.last().cloned());
    SnapshotTables { run_id, names: page, next }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_page_says_where_the_next_one_starts() {
        let names = |count: usize| (0..count).map(|i| format!("{i:04}"));
        let first = page("r".into(), names(TABLES + 1));
        assert_eq!((first.names.len(), first.next.as_deref()), (TABLES, Some("0255")));
        assert_eq!(page("r".into(), names(TABLES)).next, None);
        assert_eq!(page("r".into(), names(0)).names.len(), 0);
    }
}
