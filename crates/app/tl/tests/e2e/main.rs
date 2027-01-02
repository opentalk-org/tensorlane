//! The real `tl` binary as a person uses it: on a project of this machine, over HTTP, and with its workers.
mod actor;
mod buckets;
mod code;
mod desk;
#[cfg(feature = "embed-ui")]
mod embedded;
mod listed;
mod node;
mod projects;
mod projects_apart;
mod remote_code;
mod remote_push;
mod runs;
mod s3;
mod secrets;
mod server;
mod storage;
mod stores;
mod transfers;
mod window;
#[allow(dead_code, reason = "the tests of the gateway use the rest")]
#[path = "../../../tl-gateway/tests/gateway/support/wire.rs"]
mod wire;

/// Fail instead of waiting forever.
async fn soon<T>(what: &str, work: impl Future<Output = T>) -> T {
    tokio::time::timeout(std::time::Duration::from_secs(30), work)
        .await
        .unwrap_or_else(|_| panic!("{what} takes too long"))
}
