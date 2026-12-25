//! Injected provider faults, set over the control socket as JSON:
//! `{"slowdown": {"method": "PUT", "every": 3, "count": 10},
//!   "rate": {"class": "objects", "per_sec": 50},
//!   "reset": {"method": "GET", "after_bytes": 65536, "count": 1},
//!   "hold": {"min_bytes": 4194304}}`.
//! `hold` parks every PUT/POST whose declared body is at least `min_bytes` until a later `faults`
//! command without `hold` releases it: the test barrier of requirements.md:287 step 3.
//! `method` may be `*`. Every field is optional; setting replaces the previous configuration.
use serde_json::Value;
use std::collections::HashMap;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};
use tokio::sync::Notify;
use std::time::Instant;

#[derive(Default)]
struct Slowdown {
    method: String,
    every: u64,
    left: u64,
    seen: u64,
}

#[derive(Default)]
struct Reset {
    method: String,
    after: usize,
    left: u64,
}

struct Bucket {
    tokens: f64,
    at: Instant,
}

#[derive(Default)]
struct Rate {
    class: String,
    per_sec: f64,
    buckets: HashMap<String, Bucket>,
}

#[derive(Default)]
pub struct Faults {
    slowdown: Mutex<Option<Slowdown>>,
    reset: Mutex<Option<Reset>>,
    rate: Mutex<Option<Rate>>,
    hold: Mutex<Option<u64>>,
    released: Notify,
    pub held: AtomicU64,
}

fn matches(want: &str, method: &str) -> bool {
    want == "*" || want.eq_ignore_ascii_case(method)
}

fn text(v: &Value, k: &str) -> Result<String, String> {
    v.get(k).and_then(Value::as_str).map(String::from).ok_or_else(|| format!("missing string {k}"))
}

fn num(v: &Value, k: &str) -> Result<f64, String> {
    v.get(k).and_then(Value::as_f64).filter(|n| *n > 0.0).ok_or_else(|| format!("missing positive {k}"))
}

impl Faults {
    pub fn set(&self, config: &Value) -> Result<(), String> {
        let slowdown = match config.get("slowdown") {
            Some(s) => Some(Slowdown {
                method: text(s, "method")?,
                every: num(s, "every")? as u64,
                left: num(s, "count")? as u64,
                seen: 0,
            }),
            None => None,
        };
        let reset = match config.get("reset") {
            Some(r) => Some(Reset {
                method: text(r, "method")?,
                after: num(r, "after_bytes")? as usize,
                left: num(r, "count")? as u64,
            }),
            None => None,
        };
        let rate = match config.get("rate") {
            Some(r) => Some(Rate { class: text(r, "class")?, per_sec: num(r, "per_sec")?, buckets: HashMap::new() }),
            None => None,
        };
        *self.slowdown.lock().unwrap() = slowdown;
        *self.reset.lock().unwrap() = reset;
        *self.rate.lock().unwrap() = rate;
        *self.hold.lock().unwrap() = match config.get("hold") {
            Some(h) => Some(num(h, "min_bytes")? as u64),
            None => None,
        };
        self.released.notify_waiters();
        Ok(())
    }

    /// Whether this request is answered with 503 SlowDown, and why.
    pub fn throttle(&self, method: &str, class: &str) -> Option<&'static str> {
        if let Some(s) = self.slowdown.lock().unwrap().as_mut()
            && s.left > 0
            && matches(&s.method, method)
        {
            s.seen += 1;
            if s.seen % s.every == 0 {
                s.left -= 1;
                return Some("slowdown");
            }
        }
        let mut rate = self.rate.lock().unwrap();
        let rate = rate.as_mut()?;
        if rate.class != "*" && rate.class != class {
            return None;
        }
        let per_sec = rate.per_sec;
        let now = Instant::now();
        let b = rate.buckets.entry(class.into()).or_insert(Bucket { tokens: per_sec, at: now });
        b.tokens = (b.tokens + now.duration_since(b.at).as_secs_f64() * per_sec).min(per_sec);
        b.at = now;
        if b.tokens < 1.0 {
            return Some("rate");
        }
        b.tokens -= 1.0;
        None
    }

    /// Bytes after which this request's body is cut, if a reset fault applies.
    pub fn cut(&self, method: &str) -> Option<usize> {
        let mut reset = self.reset.lock().unwrap();
        let r = reset.as_mut()?;
        if r.left == 0 || !matches(&r.method, method) {
            return None;
        }
        r.left -= 1;
        Some(r.after)
    }

    /// Waits while a hold covers this upload; returns whether it was held at all.
    pub async fn hold(&self, method: &str, len: u64) -> bool {
        if !matches!(method, "PUT" | "POST") {
            return false;
        }
        let mut held = false;
        loop {
            let released = self.released.notified();
            tokio::pin!(released);
            released.as_mut().enable();
            if !self.hold.lock().unwrap().is_some_and(|min| len >= min) {
                if held {
                    self.held.fetch_sub(1, Ordering::SeqCst);
                }
                return held;
            }
            if !held {
                held = true;
                self.held.fetch_add(1, Ordering::SeqCst);
            }
            released.await;
        }
    }
}
