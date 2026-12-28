//! Answers of changes that a client may repeat. The record is written in the
//! transaction of the change itself, so there is never one without the other.
use crate::unix_now;
use serde::{Deserialize, Serialize};
use tl_core::{Hash, Result, invalid, runtime};
use tl_db::{Relation, Transaction};
use tl_run::{Answer, Once};

/// How long an answer is kept. A client gives up on a request much earlier.
const KEEP_HOURS: u64 = 24;

#[derive(Serialize, Deserialize)]
struct Record {
    request: Hash,
    answer: Answer,
    hour: u64,
}

fn key(once: &Once) -> String {
    format!("once:{}", once.id)
}

/// Sorts by age, so that removing old answers reads no others.
fn expiry(once: &Once, hour: u64) -> String {
    format!("once-at:{hour:012}:{}", once.id)
}

pub fn answered(tx: &dyn Transaction, once: &Once) -> Result<Option<Answer>> {
    let Some(record) = tx.get::<Record>(Relation::Authority, &key(once))? else { return Ok(None) };
    if record.request != once.request {
        return Err(invalid("this idempotency key was already used for a different request"));
    }
    Ok(Some(record.answer))
}

/// Let the change run again.
pub fn unanswer(tx: &dyn Transaction, once: &Once) -> Result<()> {
    let Some(record) = tx.get::<Record>(Relation::Authority, &key(once))? else { return Ok(()) };
    tx.remove(Relation::Authority, &expiry(once, record.hour))?;
    tx.remove(Relation::Authority, &key(once))
}

pub fn record(tx: &dyn Transaction, once: &Once, answer: Answer) -> Result<()> {
    record_at(tx, once, answer, unix_now() / 3600)
}

fn record_at(tx: &dyn Transaction, once: &Once, answer: Answer, hour: u64) -> Result<()> {
    // The owner lets one request with a key run at a time, so this is a bug.
    if tx.lookup(Relation::Authority, &key(once))?.is_some() {
        return Err(runtime("this request was already answered"));
    }
    tx.put(Relation::Authority, &key(once), &Record { request: once.request.clone(), answer, hour })?;
    tx.save(Relation::Authority, &expiry(once, hour), &[])?;
    // Every record removes up to a page of old ones, so they never pile up.
    let oldest = format!("once-at:{:012}:", hour.saturating_sub(KEEP_HOURS));
    for old in tx.page(Relation::Authority, "once-at:", "")? {
        if old >= oldest {
            break;
        }
        let id = old.rsplit(':').next().unwrap_or_default();
        tx.remove(Relation::Authority, &format!("once:{id}"))?;
        tx.remove(Relation::Authority, &old)?;
    }
    Ok(())
}

#[cfg(test)]
#[path = "tests/once.rs"]
mod tests;
