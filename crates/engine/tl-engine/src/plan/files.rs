//! The plans of many files. All storage is read once for all of them, and then each file is planned alone from that,
//! so that its plan is the one that a run of the file would have.
use std::sync::atomic::{AtomicUsize, Ordering};

use futures_util::{FutureExt, StreamExt, stream};
use tl_api::{Permission, PlanSummary};
use tl_core::{Hash, Map, Result, Set};
use tl_graph::{Compilation, DesiredGraph, NodeId, TargetPort};
use tl_plan::{BaseSnapshot, CostHistory, PlanRequest, ProbeResult, ProbeSpec, derive_keys, finalize_plan};
use tl_run::Caller;
use tl_types::TargetKey;

use super::costs::wanted;
use super::summary::Shown;
use super::targets::{Names, has_versions, select};
use super::{Given, Head, resolve};
use crate::access::{self, Access};
use crate::engine::LocalEngine;

/// Threads that plan at once, each with a copy of the graph.
const THREADS: usize = 8;
/// Sources that are planned together, which differ in the versions that their files read. Files of others are left out.
const SOURCES: usize = 8;
/// References that are looked up at once.
const REFERENCES: usize = 16;

/// What a plan of a file finds out: its summary, if it may run, and the operations that an earlier run may have measured.
type Draft<'a> = (Option<PlanSummary>, Set<&'a Hash>);

/// A file by its place, with what a run of it is asked for.
struct File<T> {
    at: usize,
    asked: T,
}

/// The code of files that read the same versions, with those bound.
struct Source {
    request: PlanRequest,
    names: Names,
    files: Vec<File<Vec<TargetPort>>>,
}

/// Everything that was read for all files.
struct Known<'a> {
    engine: &'a LocalEngine,
    branch: &'a str,
    head: &'a Head,
    snapshot: BaseSnapshot<'a>,
    spec: ProbeSpec,
    probe: ProbeResult,
    given: Given,
}

impl LocalEngine {
    /// What a run of each file would do, exactly as `plan` tells it. A file that has to be planned alone has none here,
    /// because it cannot be planned, or because what it needs was not read. So has every file for a caller that is
    /// limited to some tables: what it may learn depends on the targets of each file.
    pub async fn plan_files(
        &self,
        caller: &Caller,
        compilation: &Compilation,
        branch: &str,
        files: &[&str],
    ) -> Result<Vec<Option<PlanSummary>>> {
        let access = access::enter(&self.config().store_id, caller, Permission::Read)?;
        access.branch(branch)?;
        let mut told = vec![None; files.len()];
        if access.limit().is_some() {
            return Ok(told);
        }
        let bound = self.bound(&access, compilation, branch, files).await?;
        let head = self.seeded(&access, branch, None, false).await?;
        let base = head.base();
        let snapshot = head.snapshot(&base);
        let mut spec = ProbeSpec::default();
        let sources = bound
            .into_iter()
            .filter_map(|(source, files)| Source::new(source, branch, &files, &snapshot, &mut spec));
        let sources: Vec<_> = sources.collect();
        if sources.is_empty() {
            return Ok(told);
        }
        let (probe, given) = self.facts(&spec, &head, &Map::new()).await?;
        let known = Known { engine: self, branch, head: &head, snapshot, spec, probe, given };
        let (mut runs, mut drafts) = (Set::new(), Vec::new());
        for source in &sources {
            let plan =
                |request: &mut _, file: &File<Vec<_>>| known.plan(source, request, &file.asked, Map::new());
            let found = across(&source.files, || source.request.clone(), plan);
            runs.extend(found.iter().flatten().flat_map(|(_, runs)| runs.iter().copied()));
            drafts.push(found);
        }
        // Which operations run decides whose measurements are read, and those which results are worth keeping.
        let costs = self.measured(&head, runs, &self.services().pricing).await?;
        for (source, drafts) in sources.iter().zip(drafts) {
            let mut again = Vec::new();
            for (file, draft) in source.files.iter().zip(drafts) {
                let Some((summary, runs)) = draft else { continue };
                let own = runs.into_iter().filter_map(|op| Some((op.clone(), costs.get(op)?.clone())));
                let own: Map<_, _> = own.collect();
                if own.is_empty() {
                    told[file.at] = summary;
                } else {
                    again.push(File { at: file.at, asked: (&file.asked, own) });
                }
            }
            let plan = |request: &mut _, File { asked: (targets, own), .. }: &File<(&Vec<_>, _)>| {
                known.plan(source, request, targets, Map::clone(own))?.0
            };
            for (file, summary) in again.iter().zip(across(&again, || source.request.clone(), plan)) {
                told[file.at] = summary;
            }
        }
        Ok(told)
    }

    /// The source for every set of versions that files read, and the names that these are asked for by.
    async fn bound(
        &self,
        access: &Access<'_>,
        source: &Compilation,
        branch: &str,
        files: &[&str],
    ) -> Result<Vec<(Compilation, Vec<File<Vec<String>>>)>> {
        let paths = |_: &mut (), file: &&str| {
            let targets: Set<_> =
                resolve(&source.names, file).ok()?.into_iter().map(|(_, key)| key).collect();
            let targets: Vec<TargetKey> = targets.into_iter().collect();
            let found = select(&source.names, &targets, None);
            found.keys.is_empty().then_some(found.paths)
        };
        let paths = across(files, || (), paths).into_iter().enumerate();
        let files = paths.filter_map(|(at, paths)| Some(File { at, asked: paths? })).collect();
        if !has_versions(source) {
            return Ok(vec![(source.clone(), files)]);
        }
        // Only the targets decide which versions a file reads.
        let request = || request(source.graph.clone(), branch);
        let read = across(&files, request, |request, file| {
            request.select(&source.names, &file.asked).ok()?;
            Some(request.selected_versions().ok()?.references)
        });
        let mut references = Map::<_, Map<_, _>>::new();
        for (reference, inputs) in read.iter().flatten().flatten() {
            references.entry(reference).or_default().extend(inputs.iter().cloned());
        }
        let look = references.into_iter().map(async |(reference, inputs)| {
            let inputs: Vec<_> = inputs.into_iter().collect();
            // A file alone says best what is wrong with a version.
            self.referenced(access, &source.names, reference, &inputs).await.unwrap_or_default()
        });
        // The compiler cannot tell that the closure is `Send` once this is part of a larger future.
        let found: Vec<_> = stream::iter(look).buffer_unordered(REFERENCES).collect().boxed().await;
        let found: Map<_, _> = found.into_iter().flatten().collect();
        let mut groups = Map::<Set<NodeId>, Vec<_>>::new();
        for (file, read) in files.into_iter().zip(read) {
            let ids = read.map(|read| read.into_values().flatten().map(|(id, _)| id).collect::<Set<_>>());
            if let Some(ids) = ids.filter(|ids| ids.iter().all(|id| found.contains_key(id))) {
                groups.entry(ids).or_default().push(file);
            }
        }
        let bind = |(ids, files): (_, Vec<File<Vec<String>>>)| {
            let mut request = request();
            request.select(&source.names, &files.first()?.asked).ok()?;
            Some((request.bind_versions(source.names.clone(), within(&found, &ids)).ok()?, files))
        };
        Ok(groups.into_iter().take(SOURCES).filter_map(bind).collect())
    }
}

fn request(graph: DesiredGraph, branch: &str) -> PlanRequest {
    PlanRequest { graph, branch: Some(branch.to_owned()), ..PlanRequest::default() }
}

impl Source {
    /// Adds to `spec` what the plans of these files need to know. There is nothing to plan if that cannot be told.
    fn new(
        source: Compilation,
        branch: &str,
        files: &[File<Vec<String>>],
        base: &BaseSnapshot<'_>,
        spec: &mut ProbeSpec,
    ) -> Option<Self> {
        let Compilation { graph, mut names } = source;
        let mut request = request(graph, branch);
        let targets = across(
            files,
            || request.clone(),
            |request, file| {
                request.select(&names, &file.asked).ok()?;
                Some(std::mem::take(&mut request.targets))
            },
        );
        let files = files.iter().zip(targets);
        let files: Vec<_> =
            files.filter_map(|(file, asked)| Some(File { at: file.at, asked: asked? })).collect();
        request.targets = files.iter().flat_map(|file| file.asked.iter().cloned()).collect();
        let (keys, needed) = derive_keys(&request, base).ok()?;
        // Without cache rules, what a branch keeps is the same for all targets.
        keys.resolve_names(&request.graph, &mut names).ok()?;
        spec.nodes.extend(needed.nodes);
        spec.external.extend(needed.external);
        spec.editable.extend(needed.editable);
        spec.versions.extend(needed.versions);
        Some(Self { request, names: Names::new(&names), files })
    }
}

impl<'a> Known<'a> {
    /// The plan of these targets alone, with the measurements `history`. None if it has to be made without this.
    fn plan(
        &self,
        source: &Source,
        request: &mut PlanRequest,
        targets: &[TargetPort],
        history: Map<Hash, CostHistory>,
    ) -> Option<Draft<'a>> {
        request.targets = targets.to_vec();
        let (keys, spec) = derive_keys(request, &self.snapshot).ok()?;
        let mut probe = self.probe(&spec)?;
        keys.bind_closed_inputs(&mut probe).ok()?;
        let mut pricing = self.engine.services().pricing.clone();
        pricing.history.extend(history);
        let plan = finalize_plan(keys, &probe, &within(&self.given.snapshots, &spec.nodes), &pricing).ok()?;
        let shown = Shown {
            head: self.head,
            plan: &plan,
            names: &source.names,
            upstream: &self.given.upstream,
            pricing: &pricing,
            store: &self.engine.config().store_id,
        };
        let summary = plan.check_selections().is_ok().then(|| shown.summary(self.branch));
        Some((summary, wanted(self.head, &plan, &pricing)))
    }

    /// What `LocalEngine::facts` finds for `spec` alone, if all of that was read.
    fn probe(&self, spec: &ProbeSpec) -> Option<ProbeResult> {
        let (all, nodes) = (&self.probe, &spec.nodes);
        let accumulated = within(&all.accumulated, nodes);
        // An operation that read several sources tells of the first that grew, which this file may not have.
        let whole = accumulated.values().all(|(source, ..)| nodes.contains(source));
        let etags = spec
            .external
            .values()
            .map(|source| Some((source.uri.clone(), all.external_etags.get(&source.uri)?.clone())));
        (whole && nodes.is_subset(&self.spec.nodes)).then_some(())?;
        Some(ProbeResult {
            binding: spec.binding.clone(),
            epoch: all.epoch,
            sources: within(&all.sources, nodes),
            certificates: within(&all.certificates, nodes),
            replaced: within(&all.replaced, nodes),
            continued: all.continued.intersection(nodes).cloned().collect(),
            external_versions: within(&all.external_versions, nodes),
            external_etags: etags.collect::<Option<_>>()?,
            versions: within(&all.versions, nodes),
            accumulated,
            ..ProbeResult::default()
        })
    }
}

fn within<T: Clone>(all: &Map<NodeId, T>, nodes: &Set<NodeId>) -> Map<NodeId, T> {
    all.iter().filter(|(id, _)| nodes.contains(*id)).map(|(id, of)| (id.clone(), of.clone())).collect()
}

/// `work` for each item on several threads, each with a state of its own. The answers come in order.
fn across<T: Sync, S, R: Send>(
    items: &[T],
    start: impl Fn() -> S + Sync,
    work: impl Fn(&mut S, &T) -> R + Sync,
) -> Vec<R> {
    let next = AtomicUsize::new(0);
    let some = || {
        let (mut state, mut done) = (None, Vec::new());
        while let at = next.fetch_add(1, Ordering::Relaxed)
            && let Some(item) = items.get(at)
        {
            done.push((at, work(state.get_or_insert_with(&start), item)));
        }
        done
    };
    let threads = std::thread::available_parallelism().map_or(1, usize::from).min(THREADS).min(items.len());
    let mut done = std::thread::scope(|scope| {
        // This thread works too, so that all is done even if the system has no other to give.
        let start = |_| std::thread::Builder::new().spawn_scoped(scope, some).ok();
        let started: Vec<_> = (1..threads).map_while(start).collect();
        let mut done = some();
        for thread in started {
            done.extend(thread.join().unwrap_or_else(|panic| std::panic::resume_unwind(panic)));
        }
        done
    });
    done.sort_by_key(|(at, _)| *at);
    done.into_iter().map(|(_, answer)| answer).collect()
}

#[cfg(test)]
mod tests {
    use super::across;

    #[test]
    fn answers_come_in_the_order_of_what_was_asked() {
        for count in [0, 1, 100] {
            let items: Vec<usize> = (0..count).collect();
            assert_eq!(
                across(&items, || (), |(), item| item * 2),
                items.iter().map(|n| n * 2).collect::<Vec<_>>()
            );
        }
    }
}
