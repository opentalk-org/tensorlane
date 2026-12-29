//! Queries at once and per second, counted over all connections of a token.
use std::collections::VecDeque;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use tl_core::{Hash, Map};

use crate::tokens::token_key;

const WINDOW: Duration = Duration::from_secs(1);

#[derive(Default)]
struct Counts {
    running: u32,
    /// Start times of the queries of the last second.
    started: VecDeque<Instant>,
}

impl Counts {
    fn forget_old(&mut self) {
        while self.started.front().is_some_and(|start| start.elapsed() >= WINDOW) {
            self.started.pop_front();
        }
    }
}

/// What all connections of a token use together. The limits come with each call, since a token can change.
#[derive(Default)]
pub(crate) struct TokenUsage(Mutex<Counts>);

impl TokenUsage {
    fn counts(&self) -> MutexGuard<'_, Counts> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Count one more query of this second, or tell that there are too many. Zero means no limit.
    pub fn count(&self, max_qps: u32) -> Result<(), &'static str> {
        if max_qps == 0 {
            return Ok(());
        }
        let mut counts = self.counts();
        counts.forget_old();
        if counts.started.len() >= max_qps as usize {
            return Err("token query rate limit (max_qps) exceeded");
        }
        counts.started.push_back(Instant::now());
        Ok(())
    }

    /// Admit a query until the permit is dropped, unless too many run. Zero means no limit.
    pub fn admit(self: &Arc<Self>, max_running: u32) -> Result<QueryPermit, &'static str> {
        let mut counts = self.counts();
        if max_running > 0 && counts.running >= max_running {
            return Err("token concurrent query limit exceeded");
        }
        counts.running += 1;
        Ok(QueryPermit(Some(self.clone())))
    }

    fn idle(&self) -> bool {
        let mut counts = self.counts();
        counts.forget_old();
        counts.started.is_empty()
    }
}

/// A place among the queries that a token may run at once. The default one counts for no token.
#[derive(Default)]
pub struct QueryPermit(Option<Arc<TokenUsage>>);

impl Drop for QueryPermit {
    fn drop(&mut self) {
        if let Some(usage) = &self.0 {
            usage.counts().running -= 1;
        }
    }
}

#[derive(Default)]
pub(crate) struct TokenLimits(Mutex<Map<Hash, Arc<TokenUsage>>>);

impl TokenLimits {
    /// The usage that all connections of a token share.
    pub fn of(&self, token: &str) -> Arc<TokenUsage> {
        let mut tokens = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        // Connections and running queries hold their usage. Without them, a token counts for as long as its last
        // queries do, so that reconnecting resets nothing.
        tokens.retain(|_, usage| Arc::strong_count(usage) > 1 || !usage.idle());
        tokens.entry(token_key(token)).or_default().clone()
    }
}
