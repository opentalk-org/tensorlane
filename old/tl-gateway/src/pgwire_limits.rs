//! Shared per-token concurrency semaphores and 1-second sliding-window QPS
//! limiters enforced across all concurrent PostgreSQL wire connections.

use crate::Quotas;
use std::{
    collections::VecDeque,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use tl_core::{Hash, Map, digest};
use tokio::sync::Semaphore;

const QPS_WINDOW: Duration = Duration::from_secs(1);

pub(crate) struct TokenQuotaState {
    query_limit: u32,
    queries: Arc<Semaphore>,
    qps_window: Mutex<VecDeque<Instant>>,
}

impl TokenQuotaState {
    fn new(max_concurrent_queries: u32) -> Self {
        let limit = max_concurrent_queries.max(1);
        Self {
            query_limit: limit,
            queries: Arc::new(Semaphore::new(limit as usize)),
            qps_window: Mutex::new(VecDeque::new()),
        }
    }

    pub(crate) fn semaphore(&self) -> Arc<Semaphore> {
        self.queries.clone()
    }

    pub(crate) fn check_qps(&self, max_qps: u32) -> bool {
        if max_qps == 0 {
            return true;
        }
        let now = Instant::now();
        let mut window = self.qps_window.lock().unwrap_or_else(|e| e.into_inner());
        while window.front().is_some_and(|t| now.duration_since(*t) >= QPS_WINDOW) {
            window.pop_front();
        }
        if window.len() >= max_qps as usize {
            return false;
        }
        window.push_back(now);
        true
    }
}

#[derive(Default)]
pub(crate) struct TokenLimits {
    per_token: Mutex<Map<Hash, Arc<TokenQuotaState>>>,
}

impl TokenLimits {
    /// Look up or initialize the shared concurrency/QPS state for `raw_token`
    /// keyed strictly by its BLAKE3 digest (raw token bytes are never stored).
    pub(crate) fn for_token(&self, raw_token: &str, quotas: &Quotas) -> Arc<TokenQuotaState> {
        let key = digest("tl-gateway/pgwire-limit/1", [raw_token.as_bytes()]);
        let limit = quotas.max_concurrent_queries.max(1);
        let mut map = self.per_token.lock().unwrap_or_else(|e| e.into_inner());
        let entry = map.entry(key).or_insert_with(|| Arc::new(TokenQuotaState::new(limit)));
        if entry.query_limit != limit {
            *entry = Arc::new(TokenQuotaState::new(limit));
        }
        entry.clone()
    }
}
