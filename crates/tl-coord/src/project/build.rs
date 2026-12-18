//! Compile only selected standalone roots and return logical binary IDs.
//! The builder receives no store, repository mutation or publication grant.
use crate::{ActiveJob, RunScope};
use std::pin::Pin;
use std::sync::Arc;
use tl_core::{Error, Map, Result, Set, digest, invalid, runtime};
use tl_graph::OpKind;
use tl_job::{Capacity, JobAssignment, JobEvent, JobId, JobTask, JobUpdate, RustSource, WorkerId};
use tl_plan::ExecutionPlan;
use tl_repo::GitVfs;
use tl_run::ArtifactId;
use tl_store::BuildGrant;
use tokio::sync::watch;

pub type Build = fn(
    Arc<JobAssignment>,
    Arc<GitVfs>,
    RustSource,
    watch::Receiver<bool>,
) -> Pin<Box<dyn Future<Output = Result<[JobEvent; 2]>> + Send>>;

pub(super) enum Ready<T> {
    Build(Target),
    Execute(T),
}

pub(super) struct Target {
    entry: String,
    symbols: Set<String>,
}

#[derive(Default)]
pub(super) struct Builds {
    symbols: Map<String, Set<String>>,
    waiting: Map<String, Vec<usize>>,
    binaries: Map<String, ArtifactId>,
}

impl Builds {
    pub fn select(&mut self, kind: &OpKind) {
        for call in RustSource::calls(kind) {
            self.symbols.entry(call.file.clone()).or_default().insert(call.symbol.clone());
        }
    }

    pub fn request(
        &mut self,
        plan: &ExecutionPlan,
        index: usize,
        resume: impl Iterator<Item = usize>,
    ) -> Option<Ready<Map<String, ArtifactId>>> {
        let id = &plan.stages[index].node_id;
        let mut binaries = Map::new();
        for call in RustSource::calls(&plan.graph.nodes[id].kind) {
            let Some(binary) = self.binaries.get(&call.file) else {
                self.waiting.entry(call.file.clone()).or_default().extend(resume);
                return self
                    .symbols
                    .remove(&call.file)
                    .map(|symbols| Ready::Build(Target { entry: call.file.clone(), symbols }));
            };
            binaries.insert(call.file.clone(), binary.clone());
        }
        Some(Ready::Execute(binaries))
    }

    pub fn accept(&mut self, entry: String, binary: ArtifactId) -> Result<Vec<usize>> {
        let waiting = self.waiting.remove(&entry).ok_or(Error::PlanStale)?;
        self.binaries.insert(entry, binary);
        Ok(waiting)
    }

    pub fn pending(&self) -> bool {
        !self.waiting.is_empty()
    }
}

pub(super) async fn build<S>(
    launch: Build,
    scope: RunScope,
    source: Arc<GitVfs>,
    grant: BuildGrant<S>,
    stop: watch::Receiver<bool>,
    worker: WorkerId,
    Target { entry, symbols }: Target,
) -> Result<(String, ArtifactId)> {
    let (source, request) = tokio::task::spawn_blocking(move || {
        let (inputs, wrapper) = tl_lang::rust_worker(source.as_ref(), &entry, &symbols)?;
        Ok::<_, Error>((source, RustSource { entry, inputs, wrapper }))
    })
    .await
    .map_err(runtime)??;
    let build_key = request.key()?;
    let task = JobTask::Build { build_key: build_key.clone(), abi: RustSource::ABI.into() };
    let resources = Capacity { cpu_millis: 1000, ram_bytes: 1 << 30, disk_bytes: 512 << 20, gpus: 0 };
    let id = JobId(digest("build-job", [&scope.source.run_id, &build_key]));
    let mut active = ActiveJob::new(scope.assign(id, worker, 1, resources, task)?);
    let entry = request.entry.clone();
    let [first, last] = launch(active.assignment.clone(), source, request, stop).await?;
    let binary = grant.accept(|epoch| {
        let JobUpdate::Built { binary, .. } = active.accept(epoch, first)?.0.update else {
            return Err(invalid("missing worker build receipt"));
        };
        if !matches!(
            active.accept(epoch, last)?.0.update,
            JobUpdate::Finished { failed_rows: 0, segments_root: None, .. }
        ) {
            return Err(invalid("incomplete worker build"));
        }
        Ok(binary)
    })?;
    Ok((entry, binary))
}
