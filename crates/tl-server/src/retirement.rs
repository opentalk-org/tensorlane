//! Driving a retired store's purge to its end, for a hosted project and for
//! a local catalog whose payloads live in R2 (docs/storage.md, Retirement).
//! The purge itself, its cursor and the capability that deletes by key are
//! tl-store's; this only sleeps through the grant quiet period.
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tl_core::{Result, runtime};
use tl_storage::Provider;
use tl_store::{PurgeStep, Retired, StoreRetirement};

pub(crate) fn now_s() -> Result<u64> {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_secs()).map_err(runtime)
}

/// Purge until done. `waiting` hears the record so far and the Unix second
/// the final pass may start, whenever the purge has to wait for it.
pub(crate) async fn drive(
    retired: &Retired<Provider>,
    waiting: impl Fn(&StoreRetirement, u64),
) -> Result<StoreRetirement> {
    let mut purger = retired.purger()?;
    let mut last = retired.record()?;
    loop {
        match retired.purge(&mut purger, now_s()?).await? {
            PurgeStep::Done => return Ok(last),
            // Rows go after the objects; the record goes with the last of them.
            PurgeStep::Rows(_) => {}
            PurgeStep::WaitUntil(at) => {
                last = retired.record()?;
                waiting(&last, at);
                tokio::time::sleep(Duration::from_secs(at.saturating_sub(now_s()?))).await;
            }
            _ => last = retired.record()?,
        }
    }
}

/// `drive` from synchronous code, on a thread of its own: the caller may be
/// a blocking task of a runtime, which cannot nest another.
pub(crate) fn drive_blocking(
    retired: Retired<Provider>,
    waiting: impl Fn(&StoreRetirement, u64) + Send,
) -> Result<StoreRetirement> {
    std::thread::scope(|scope| {
        scope
            .spawn(move || {
                let runtime =
                    tokio::runtime::Builder::new_current_thread().enable_all().build().map_err(runtime)?;
                runtime.block_on(drive(&retired, waiting))
            })
            .join()
            .map_err(|_| runtime("the purge thread panicked"))?
    })
}

/// A wait message: what is gone and when the final pass starts.
pub(crate) fn waiting_line(record: &StoreRetirement, at: u64) -> Result<String> {
    let minutes = at.saturating_sub(now_s()?).div_ceil(60);
    Ok(format!(
        "Deleted {} payload objects ({} bytes). Upload grants signed before the removal expire in \
         {minutes} min; a final pass then deletes anything they wrote.",
        record.objects, record.bytes
    ))
}
