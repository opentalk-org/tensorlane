//! A task that never outlives the value that started it.
use tl_core::{Result, runtime};
use tl_objects::Tally;
use tokio::task::JoinHandle;

pub(crate) struct Background<T>(JoinHandle<T>);

impl<T: Send + 'static> Background<T> {
    /// Needs a tokio runtime.
    pub fn spawn(task: impl Future<Output = T> + Send + 'static) -> Self {
        Self(tokio::spawn(Tally::carry(task)))
    }

    /// Wait for the result. Cancel-safe, but the result can be taken only once.
    pub async fn join(&mut self) -> Result<T> {
        (&mut self.0).await.map_err(runtime)
    }
}

impl<T> Drop for Background<T> {
    fn drop(&mut self) {
        self.0.abort();
    }
}
