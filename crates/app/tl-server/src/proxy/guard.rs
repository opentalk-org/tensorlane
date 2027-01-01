//! Limits of a transfer, and the end of one whose token was revoked.
use std::pin::pin;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use futures::StreamExt;
use futures::future::BoxFuture;
use futures::stream::{self, BoxStream};
use tl_core::{Error, Result, invalid, runtime};
use tokio::time::{Instant, sleep_until};

pub(super) type Parts = BoxStream<'static, Result<Bytes>>;

/// How often the token of a request is checked again.
const RECHECK: Duration = Duration::from_secs(1);

type Check = Arc<dyn Fn() -> BoxFuture<'static, Result<()>> + Send + Sync>;

/// The token of a request, which somebody may revoke at any time.
#[derive(Clone)]
pub(super) struct Admitted {
    check: Check,
    checked: Instant,
    every: Duration,
}

impl Admitted {
    /// `checked` is when the token was good.
    pub fn new(checked: Instant, check: Check) -> Self {
        Self { check, checked, every: RECHECK }
    }

    fn due(&self) -> Instant {
        self.checked + self.every
    }

    /// Fail if the token was revoked, as far as the last check is too old to know. Whatever may have taken long, such as
    /// a call of the store, comes before this, and what nobody can take back after it.
    pub async fn still(&mut self) -> Result<()> {
        if Instant::now() >= self.due() {
            // What changes during the check is found by the next one.
            let now = Instant::now();
            (self.check)().await?;
            self.checked = now;
        }
        Ok(())
    }

    /// The result of `work`, which is given up once the token is revoked. What the store was already told to do may
    /// still happen then.
    pub async fn during<T>(mut self, work: impl Future<Output = Result<T>>) -> Result<T> {
        let mut revoked = pin!(async {
            loop {
                sleep_until(self.due()).await;
                if let Err(error) = self.still().await {
                    return error;
                }
            }
        });
        tokio::select! {
            biased;
            error = &mut revoked => Err(error),
            done = work => done,
        }
    }
}

/// Limits of one transfer.
#[derive(Clone, Copy)]
pub(super) struct Limits {
    pub bytes: u64,
    /// How long nothing may come.
    pub silence: Duration,
}

pub(super) const LIMITS: Limits = Limits {
    // The most that S3 takes in one request.
    bytes: 5 << 30,
    silence: Duration::from_secs(60),
};

/// The parts of a transfer as long as there are no more than allowed, they keep coming, and the token is good.
pub(super) fn guarded(parts: Parts, limits: Limits, admitted: Admitted) -> Parts {
    let next = move |(mut parts, mut admitted, sent): (Parts, Admitted, u64)| async move {
        let deadline = Instant::now() + limits.silence;
        let part = loop {
            admitted.still().await?;
            tokio::select! {
                // Parts that are always ready must not put off the check.
                biased;
                // Also while nothing comes, so that a revoked token holds no connection.
                () = sleep_until(admitted.due()) => {}
                part = parts.next() => break part,
                () = sleep_until(deadline) => return Err(runtime("the transfer stopped coming")),
            }
        };
        let Some(part) = part.transpose()? else { return Ok(None) };
        let sent = sent.saturating_add(part.len() as u64);
        if sent > limits.bytes {
            return Err(too_large(limits.bytes));
        }
        Ok(Some((part, (parts, admitted, sent))))
    };
    stream::try_unfold((parts, admitted, 0), next).boxed()
}

pub(super) fn too_large(limit: u64) -> Error {
    invalid(format!("an object may have up to {limit} bytes"))
}

#[cfg(test)]
mod tests {
    use futures::{FutureExt, TryStreamExt};

    use super::*;
    use crate::proxy::denied;

    const MOMENT: Duration = Duration::from_millis(20);

    fn limits(bytes: u64) -> Limits {
        Limits { bytes, silence: MOMENT * 5 }
    }

    fn token(good: bool) -> Admitted {
        let check = move || {
            let said = if good { Ok(()) } else { Err(denied("this token was revoked")) };
            std::future::ready(said).boxed()
        };
        Admitted { every: MOMENT, ..Admitted::new(Instant::now(), Arc::new(check)) }
    }

    async fn passed(parts: Parts, limits: Limits) -> Result<usize> {
        let all = guarded(parts, limits, token(true));
        all.try_fold(0, |sum, part| async move { Ok(sum + part.len()) }).await
    }

    #[tokio::test]
    async fn a_transfer_ends_when_it_is_too_large_or_silent() {
        let parts = || stream::iter([Ok(Bytes::from_static(b"abc")), Ok(Bytes::from_static(b"de"))]);
        assert_eq!(passed(parts().boxed(), limits(5)).await, Ok(5));
        assert_eq!(passed(parts().boxed(), limits(4)).await, Err(too_large(4)));
        let silent = parts().chain(stream::pending()).boxed();
        let error = passed(silent, limits(9)).await.unwrap_err();
        assert!(error.to_string().contains("stopped coming"), "{error}");
    }

    #[tokio::test]
    async fn a_transfer_ends_when_its_token_is_revoked() {
        let limits = Limits { silence: Duration::from_secs(60), ..limits(9) };
        let parts = stream::iter([Ok(Bytes::from_static(b"abc"))]).chain(stream::pending()).boxed();
        let mut all = guarded(parts, limits, token(false));
        assert!(all.next().await.unwrap().is_ok());
        assert_eq!(all.next().await, Some(Err(denied("this token was revoked"))));
        assert!(all.next().await.is_none());
    }

    #[tokio::test]
    async fn work_ends_when_its_token_is_revoked() {
        let long = async {
            tokio::time::sleep(MOMENT * 5).await;
            Ok(7)
        };
        assert_eq!(token(true).during(long).await, Ok(7));
        let endless =
            tokio::time::timeout(MOMENT * 100, token(false).during(std::future::pending::<Result<()>>()));
        assert_eq!(endless.await.expect("the check comes"), Err(denied("this token was revoked")));
    }

    #[tokio::test]
    async fn parts_that_are_always_ready_do_not_put_off_the_check() {
        let limits = Limits { bytes: u64::MAX, ..limits(0) };
        let parts = || stream::repeat_with(|| Ok(Bytes::from_static(b"abc"))).boxed();
        let all = guarded(parts(), limits, token(false)).try_for_each(|_| async {
            tokio::task::yield_now().await;
            Ok(())
        });
        let ended = tokio::time::timeout(MOMENT * 100, all).await.expect("the check comes");
        assert_eq!(ended, Err(denied("this token was revoked")));
        // Time that passed before the transfer counts as well.
        let late = Admitted { checked: Instant::now() - MOMENT * 2, ..token(false) };
        assert!(guarded(parts(), limits, late).next().await.unwrap().is_err());
    }
}
