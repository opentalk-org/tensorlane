//! Payload requests of one piece of work, such as a run, in whatever tasks it makes them. Others that use the same
//! store at the same time have their own.
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};

tokio::task_local! {
    static CURRENT: Arc<Tally>;
}

#[derive(Debug, Default)]
pub struct Tally {
    gets: AtomicU64,
    puts: AtomicU64,
}

impl Tally {
    /// Do `work`, and count what it requests.
    pub async fn count<T>(self: &Arc<Self>, work: impl Future<Output = T>) -> T {
        CURRENT.scope(self.clone(), work).await
    }

    pub fn gets(&self) -> u64 {
        self.gets.load(Relaxed)
    }

    pub fn puts(&self) -> u64 {
        self.puts.load(Relaxed)
    }

    /// Note a request of the current work. Work that nobody counts has no tally.
    pub fn add_get() {
        let _uncounted = CURRENT.try_with(|tally| tally.gets.fetch_add(1, Relaxed));
    }

    pub fn add_put() {
        let _uncounted = CURRENT.try_with(|tally| tally.puts.fetch_add(1, Relaxed));
    }

    /// Prepare `work` for a task of its own, whose requests still belong to the current work.
    pub fn carry<F: Future>(work: F) -> impl Future<Output = F::Output> {
        let tally = CURRENT.try_with(Arc::clone).ok();
        async move {
            match tally {
                Some(tally) => tally.count(work).await,
                None => work.await,
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn work_is_counted_across_tasks_and_apart_from_other_work() {
        let (ours, theirs) = (Arc::new(Tally::default()), Arc::new(Tally::default()));
        let work = async {
            Tally::add_get();
            tokio::spawn(Tally::carry(async { Tally::add_put() })).await.unwrap();
            tokio::spawn(async { Tally::add_put() }).await.unwrap();
        };
        tokio::join!(ours.count(work), theirs.count(async { Tally::add_get() }));
        assert_eq!((ours.gets(), ours.puts(), theirs.gets(), theirs.puts()), (1, 1, 1, 0));
    }
}
