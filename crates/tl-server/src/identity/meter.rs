//! How fast each limited token has been used, in the memory of one owner.
use std::{
    sync::Mutex,
    time::{Duration, Instant},
};
use tl_core::{Error, Map, Result};
use tl_run::Limits;

/// Allows `most` at once and gains `per_s` until it holds that again.
struct Allowance {
    left: f64,
    at: Instant,
}

impl Allowance {
    fn full(most: u64) -> Self {
        Allowance { left: most as f64, at: Instant::now() }
    }

    /// How long until it holds `need`. Zero also takes `amount`, which may
    /// be more: the rest is owed.
    fn take(&mut self, need: f64, amount: f64, most: u64, per_s: f64) -> Duration {
        let now = Instant::now();
        self.left = (self.left + now.duration_since(self.at).as_secs_f64() * per_s).min(most as f64);
        self.at = now;
        if self.left < need {
            return Duration::from_secs_f64((need - self.left) / per_s).max(Duration::from_millis(1));
        }
        self.left -= amount;
        Duration::ZERO
    }
}

/// Requests and upload bytes of each token that limits them.
#[derive(Default)]
pub(super) struct Meters(Mutex<Map<(String, bool), Allowance>>);

impl Meters {
    fn take(&self, id: &str, upload: bool, need: f64, amount: f64, most: u64, per_s: f64) -> Duration {
        let mut meters = self.0.lock().unwrap_or_else(|e| e.into_inner());
        let meter = meters.entry((id.into(), upload)).or_insert_with(|| Allowance::full(most));
        meter.take(need, amount, most, per_s)
    }

    pub(super) fn request(&self, id: &str, limits: &Limits) -> Result<()> {
        let Some(most) = limits.requests_per_s else { return Ok(()) };
        let wait = self.take(id, false, 1.0, 1.0, most, most as f64);
        if wait.is_zero() { Ok(()) } else { Err(Error::RateLimited(wait.as_millis() as u64 + 1)) }
    }

    /// Wait until no upload is owed, then count this one.
    pub(super) async fn upload(&self, id: &str, limits: &Limits, bytes: u64) {
        let Some(most) = limits.upload_bytes_per_min else { return };
        loop {
            let wait = self.take(id, true, 0.0, bytes as f64, most, most as f64 / 60.0);
            if wait.is_zero() {
                return;
            }
            tokio::time::sleep(wait).await;
        }
    }

    pub(super) fn forget(&self, id: &str) {
        self.0.lock().unwrap_or_else(|e| e.into_inner()).retain(|(known, _), _| known != id);
    }
}
