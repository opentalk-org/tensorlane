//! Bind catalog operations to the same coordinator for both deployments.
use tl_catalog::{Catalog, CatalogView, Query};
use tl_coord::{Coordinator, Dispatch, GcResult};
use tl_core::Result;
use tl_gc::{ActiveRuns, RetentionPolicy};
use tl_run::{Caller, Retention};
use tl_sql::Engine;
use tl_store::{ArtifactReader, Maintenance, apply_gc};

pub async fn query<E: Engine>(
    owner: &Coordinator<impl Catalog, impl Dispatch>,
    caller: &Caller,
    query: Query,
    views: &[CatalogView<'_>],
    engine: &E,
    reader: &impl ArtifactReader,
) -> Result<E::Output> {
    owner
        .query(caller, reader.store(), query, views, async |query, views| {
            engine.query(query, views, |scan| reader.scan(scan)).await
        })
        .await
}

pub async fn collect<P: RetentionPolicy>(
    owner: &Coordinator<impl Catalog, impl Dispatch>,
    caller: &Caller,
    store: &impl Maintenance,
    dry_run: bool,
    active: &ActiveRuns,
    policy: &Retention,
    now_s: u64,
) -> Result<GcResult> {
    owner
        .collect(
            caller,
            store.store(),
            dry_run,
            || store.inventory(),
            |inventory| P::plan_gc(inventory, active, policy, now_s),
            |plan| apply_gc(store, plan),
        )
        .await
}
