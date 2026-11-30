//! Runtime configuration from the environment, and the one retry schedule: uploads, Link redial,
//! catalog transactions and call attempts.

use crate::{Error, Result};
use std::time::Duration;

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct Backoff {
    pub first: Duration,
    pub cap: Duration,
    /// Time from the first attempt after which no attempt starts.
    pub deadline: Duration,
}

impl Default for Backoff {
    fn default() -> Backoff {
        let s = Duration::from_secs;
        Backoff { first: Duration::from_millis(100), cap: s(10), deadline: s(120) }
    }
}

impl Backoff {
    /// The wait before retry `n` (from 0), given the time since the first attempt started
    /// (attempts included); `None` once the deadline is reached.
    pub fn wait(&self, n: u32, elapsed: Duration) -> Option<Duration> {
        let left = self.deadline.checked_sub(elapsed).filter(|left| !left.is_zero())?;
        let wait = self.first.saturating_mul(1 << n.min(31)).min(self.cap);
        Some(wait.min(left))
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Mode {
    Normal,
    /// Embedded test mode: short commit interval.
    Test,
}

#[derive(Clone, PartialEq, Eq, Debug)]
pub struct Config {
    /// `FG_COMMIT_INTERVAL_MS`: 10 s, 200 ms in test mode.
    pub commit_interval: Duration,
    /// `FG_RETENTION`: seconds or `<n>s|m|h|d`; 7 days.
    pub retention: Duration,
    /// `FG_DISK_CACHE`: bytes, or `<n>K|M|G|T` with an optional `B`, powers of 1024; 10 GiB.
    pub disk_cache: u64,
    /// `FG_LEASE_DEADLINE`: how long a lease waits on the coordinator before failing; 120 s.
    pub lease_deadline: Duration,
}

impl Config {
    /// Reads the variables through `var`, so tests never touch the process environment.
    pub fn from_env(mode: Mode, var: impl Fn(&str) -> Option<String>) -> Result<Config> {
        let interval = match mode {
            Mode::Normal => 10_000,
            Mode::Test => 200,
        };
        let get = |name: &str, default: u64, units: &[(&str, u64)]| match var(name) {
            None => Ok(default),
            Some(v) => number(&v, units).ok_or_else(|| Error::Invalid(format!("{name}: bad value {v:?}"))),
        };
        let time = [("", 1), ("s", 1), ("m", 60), ("h", 3600), ("d", 86_400)];
        let (k, m, g, t) = (1 << 10, 1 << 20, 1 << 30, 1 << 40);
        let size = [
            ("", 1),
            ("B", 1),
            ("K", k),
            ("KB", k),
            ("M", m),
            ("MB", m),
            ("G", g),
            ("GB", g),
            ("T", t),
            ("TB", t),
        ];
        Ok(Config {
            commit_interval: Duration::from_millis(get("FG_COMMIT_INTERVAL_MS", interval, &[("", 1)])?),
            retention: Duration::from_secs(get("FG_RETENTION", 7 * 86_400, &time)?),
            disk_cache: get("FG_DISK_CACHE", 10 << 30, &size)?,
            lease_deadline: Duration::from_secs(get("FG_LEASE_DEADLINE", 120, &time)?),
        })
    }
}

/// `<digits><unit>` for one of `units`, scaled by its factor.
fn number(v: &str, units: &[(&str, u64)]) -> Option<u64> {
    let digits = v.find(|c: char| !c.is_ascii_digit()).unwrap_or(v.len());
    let (n, unit) = v.split_at(digits);
    let factor = units.iter().find(|u| u.0 == unit)?.1;
    n.parse::<u64>().ok()?.checked_mul(factor)
}

#[cfg(test)]
#[path = "tests/config.rs"]
mod tests;
