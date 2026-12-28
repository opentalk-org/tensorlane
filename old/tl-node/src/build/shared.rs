//! Compile once for overlapping authorized leases with identical resources,
//! source and toolchain. A subscriber owns its future only while its lease
//! is live. Dropping the last handle also drops the compiler process.
use super::*;
use futures::future::{BoxFuture, FutureExt, Shared};
use std::sync::{Mutex, Weak};
use tl_core::{Hash, Map};

#[derive(PartialOrd, Ord, PartialEq, Eq)]
struct Key {
    artifact: Hash,
    store: tl_run::StoreId,
    worker: tl_job::WorkerId,
    owner: u64,
    epoch: u64,
    resources: (u32, u32, u64, u64),
}

type Build = Shared<BoxFuture<'static, Result<ArtifactId>>>;
static BUILDING: Mutex<Map<Key, Weak<Build>>> = Mutex::new(Map::new());

pub(super) async fn join(
    job: &JobAssignment,
    artifact: Hash,
    compile: impl Future<Output = Result<ArtifactId>> + Send + 'static,
) -> Result<ArtifactId> {
    let lease = &job.lease;
    let cap = &job.resources;
    let key = Key {
        artifact,
        worker: lease.worker.clone(),
        store: lease.store.clone(),
        owner: lease.owner_term,
        epoch: lease.eviction_epoch,
        resources: (cap.cpu_millis, cap.gpu_millis, cap.ram_bytes, cap.disk_bytes),
    };
    let active = {
        let mut builds = BUILDING.lock().map_err(runtime)?;
        builds.retain(|_, entry| entry.strong_count() != 0);
        if let Some(other) = builds.get(&key).and_then(Weak::upgrade) {
            other
        } else {
            let build = Arc::new(compile.boxed().shared());
            builds.insert(key, Arc::downgrade(&build));
            build
        }
    };
    active.as_ref().clone().await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::assignment::assignment;
    use futures::poll;
    use tl_graph::ComputeShape;
    use tokio::sync::oneshot;

    #[tokio::test]
    async fn cancellation_releases_only_one_matching_subscription() -> Result<()> {
        let first = assignment(ComputeShape::Expand1ToN);
        let mut second = first.clone();
        second.lease.run = "other".into();
        let mut stale = first.clone();
        stale.lease.owner_term += 1;
        let (finish, receiver) = oneshot::channel();
        let mut a = Box::pin(join(&first, "worker".into(), async move { receiver.await.map_err(runtime) }));
        assert!(poll!(&mut a).is_pending());
        let mut b = Box::pin(join(&second, "worker".into(), async { Err(invalid("duplicate compiler")) }));
        assert!(poll!(&mut b).is_pending());
        assert_eq!(join(&stale, "worker".into(), async { Ok(ArtifactId("stale".into())) }).await?.0, "stale");
        drop(a);
        finish.send(ArtifactId("done".into())).unwrap();
        assert_eq!(b.await?.0, "done");
        let (finish, receiver) = oneshot::channel();
        let mut last =
            Box::pin(join(&second, "worker".into(), async move { receiver.await.map_err(runtime) }));
        assert!(poll!(&mut last).is_pending());
        drop(last);
        assert!(finish.is_closed());
        Ok(())
    }
}
