//! While a server owns a store, it asks the store now and then whether the
//! daily cleanup of its GC policy is due.
use std::time::Duration;
use tl_coord::Project;
use tl_core::{Result, runtime};
use tl_pack::ArtifactReader;
use tl_store::{References, Retirement, Store, StreamingStore};

/// After opening, so that the command that started a private host runs first,
/// and well before such a host, left alone, exits.
const FIRST: Duration = Duration::from_secs(30);
const EVERY: Duration = Duration::from_secs(60);

/// Never ends. `serving` turns false when the project is being removed.
pub(crate) async fn upkeep<S>(project: &Project<S>, serving: impl Fn() -> bool)
where
    Store<S>: ArtifactReader + References + Retirement + StreamingStore + Clone + Send + 'static,
{
    tokio::time::sleep(FIRST).await;
    loop {
        if serving() {
            let cleaned: Result<bool> = match std::time::UNIX_EPOCH.elapsed().map_err(runtime) {
                Ok(now) => project.clean_if_due(now.as_secs()).await,
                Err(error) => Err(error),
            };
            if let Err(error) = cleaned {
                eprintln!("daily cleanup of {}: {error}", project.store());
            }
        }
        tokio::time::sleep(EVERY).await;
    }
}
