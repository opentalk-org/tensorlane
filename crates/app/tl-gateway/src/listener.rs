//! Listeners and background tasks that end with their owner.
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use tl_core::{Result, runtime};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::task::{JoinHandle, JoinSet};

/// Pause after a failed `accept`, which can mean that the process has no file descriptors left.
const ACCEPT_BACKOFF: Duration = Duration::from_millis(100);

/// A task that stops when this is dropped.
pub(crate) struct Background(JoinHandle<()>);

impl Background {
    pub fn spawn(task: impl Future<Output = ()> + Send + 'static) -> Self {
        Self(tokio::spawn(task))
    }

    /// Stop now, and wait until everything that the task held is gone.
    pub async fn stop(mut self) {
        self.0.abort();
        let _ = (&mut self.0).await;
    }
}

impl Drop for Background {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// A listener. Its connections close when it is shut down or dropped.
pub struct GatewayServer {
    addr: SocketAddr,
    task: Background,
}

impl GatewayServer {
    pub fn local_addr(&self) -> SocketAddr {
        self.addr
    }

    pub async fn shutdown(self) {
        self.task.stop().await;
    }
}

/// As many permits as this, and at least one.
pub(crate) fn places(limit: usize) -> Arc<Semaphore> {
    Arc::new(Semaphore::new(limit.clamp(1, Semaphore::MAX_PERMITS)))
}

/// Serve connections for as long as each of them keeps its permit. There are `limit`, and any connection beyond that
/// closes immediately.
pub(crate) async fn listen<F>(
    addr: SocketAddr,
    limit: usize,
    serve: impl Fn(TcpStream, OwnedSemaphorePermit) -> F + Send + 'static,
) -> Result<GatewayServer>
where
    F: Future<Output = ()> + Send + 'static,
{
    let listener = TcpListener::bind(addr).await.map_err(runtime)?;
    let addr = listener.local_addr().map_err(runtime)?;
    let permits = places(limit);
    let task = Background::spawn(async move {
        let mut active = JoinSet::new();
        loop {
            tokio::select! {
                Some(_) = active.join_next() => {}
                accepted = listener.accept() => match accepted {
                    Ok((stream, _)) => {
                        let Ok(permit) = permits.clone().try_acquire_owned() else { continue };
                        active.spawn(serve(stream, permit));
                    }
                    Err(_) => tokio::time::sleep(ACCEPT_BACKOFF).await,
                },
            }
        }
    });
    Ok(GatewayServer { addr, task })
}
