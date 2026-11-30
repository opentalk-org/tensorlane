//! Runtime configuration from the environment.

use crate::{Error, Result};
use std::time::Duration;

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
            Some(v) => {
                number(&v, units).ok_or_else(|| Error::Invalid(format!("{name}: bad value {v:?}")))
            }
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
            commit_interval: Duration::from_millis(get(
                "FG_COMMIT_INTERVAL_MS",
                interval,
                &[("", 1)],
            )?),
            retention: Duration::from_secs(get("FG_RETENTION", 7 * 86_400, &time)?),
            disk_cache: get("FG_DISK_CACHE", 10 << 30, &size)?,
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
