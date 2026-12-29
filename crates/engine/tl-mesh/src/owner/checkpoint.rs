//! `refs/runs/<run_id>`: tells others that a run is alive and what it has saved.
use std::sync::{Mutex, PoisonError};
use std::time::Duration;

use tl_core::{Error, Result, runtime};
use tl_refs::{RefKeys, Refs};
use tl_types::{AutoDropRecord, FailedRunRecord, RunRecord, decode_cbor, encode_cbor};
use tokio::time::Instant;

use crate::mesh::{now_ms, write_ref};

/// At most one write in this time, unless others must know at once.
pub(super) const INTERVAL: Duration = Duration::from_secs(5);
const ATTEMPTS: usize = 4;

#[derive(Default)]
pub(super) struct Checkpoint {
    /// Held during a write. The value is what the ref holds.
    written: tokio::sync::Mutex<Option<RunRecord>>,
    times: Mutex<Times>,
}

#[derive(Clone, Copy, Default)]
struct Times {
    tried: Option<Instant>,
    saved: Option<Instant>,
}

/// What a write found in the ref.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Saved {
    Running,
    CancelRequested,
    /// Somebody else took over or salvaged the run. This owner must not publish it.
    Lost,
}

impl Checkpoint {
    fn times(&self) -> Times {
        *self.times.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Whether it is time for a regular write. Says so once per interval, so that no second write starts
    /// while the first one has yet to run.
    pub fn take_due(&self) -> bool {
        let mut times = self.times.lock().unwrap_or_else(PoisonError::into_inner);
        let due = self.written.try_lock().is_ok() && times.tried.is_none_or(|at| at.elapsed() >= INTERVAL);
        if due {
            times.tried = Some(Instant::now());
        }
        due
    }

    /// Time since the store last confirmed this run.
    pub fn age(&self) -> Option<Duration> {
        self.times().saved.map(|at| at.elapsed())
    }

    pub fn is_registered(&self) -> bool {
        self.times().saved.is_some()
    }

    /// Whether `record` holds something that cannot wait for the next regular write.
    pub async fn is_urgent(&self, record: &RunRecord) -> bool {
        self.written
            .lock()
            .await
            .as_ref()
            .is_none_or(|written| written.status != record.status || !covers(written, &record.auto_drops))
    }

    /// Write the `current` record with a new heartbeat. It is read only once no other write is in progress:
    /// an older one could otherwise follow a newer one, and take back what that made durable.
    pub async fn save(&self, refs: &dyn Refs, current: impl Fn() -> Result<RunRecord>) -> Result<Saved> {
        let mut written = self.written.lock().await;
        self.times.lock().unwrap_or_else(PoisonError::into_inner).tried = Some(Instant::now());
        for _ in 0..ATTEMPTS {
            let mut record = current()?;
            let key = RefKeys::run(&record.run_id);
            // Before the read, so that a slow store makes the run look older, never younger.
            let asked = Instant::now();
            let state = refs.get(&key).await?;
            let found = state.body.as_ref().map(|body| decode_cbor::<RunRecord>(body)).transpose()?;
            let ours = match &found {
                Some(found) => {
                    found.owner_peer_id == record.owner_peer_id && found.run_epoch == record.run_epoch
                        || found.run_epoch < record.run_epoch
                }
                // Salvage removes the ref. Writing it again would bring a dead run back.
                None => written.is_none(),
            };
            if !ours {
                return Ok(Saved::Lost);
            }
            if let Some(found) = found {
                record.cancel_requested |= found.cancel_requested;
                // What was dropped stays dropped, also when a new owner takes over.
                add_drops(&mut record.auto_drops, &found.auto_drops);
            }
            record.heartbeat_ms = now_ms();
            if refs.cas(&key, state.token.as_ref(), Some(encode_cbor(&record)?.into())).await? {
                self.times.lock().unwrap_or_else(PoisonError::into_inner).saved = Some(asked);
                let cancel = record.cancel_requested;
                *written = Some(record);
                return Ok(if cancel { Saved::CancelRequested } else { Saved::Running });
            }
        }
        Err(runtime("the run's ref keeps changing"))
    }

    /// Remove the ref of a run that has ended. Waits for a write in progress, which would restore it.
    pub async fn remove(&self, refs: &dyn Refs, record: &RunRecord) -> Result<()> {
        let written = self.written.lock().await;
        if written.is_none() {
            return Ok(());
        }
        remove(refs, record).await
    }

    /// Turn the run of `record` into `failed`. Waits for a write in progress.
    pub async fn salvage(&self, refs: &dyn Refs, record: &RunRecord, failed: &FailedRunRecord) -> Result<()> {
        let _written = self.written.lock().await;
        salvage(refs, failed, Salvage::Own(record)).await
    }
}

fn covers(record: &RunRecord, drops: &[AutoDropRecord]) -> bool {
    drops.iter().all(|drop| record.auto_drops.contains(drop))
}

/// Add the `new` drops to `drops`, which only ever grow.
pub(super) fn add_drops(drops: &mut Vec<AutoDropRecord>, new: &[AutoDropRecord]) {
    for drop in new {
        if !drops.contains(drop) {
            drops.push(drop.clone());
        }
    }
}

fn same_owner(a: &RunRecord, b: &RunRecord) -> bool {
    (&a.owner_peer_id, a.run_epoch) == (&b.owner_peer_id, b.run_epoch)
}

/// Whose run is salvaged.
pub(super) enum Salvage<'a> {
    /// One that this owner holds. It may have no ref yet.
    Own(&'a RunRecord),
    /// One that its owner left behind: this peer before a restart, or one without a heartbeat for this long.
    Abandoned(&'a str, Duration),
}

impl Salvage<'_> {
    fn check(&self, found: &RunRecord) -> Result<()> {
        let ours = match self {
            Self::Own(record) => same_owner(found, record),
            Self::Abandoned(peer_id, stale) => {
                let silent = Duration::from_millis(now_ms().saturating_sub(found.heartbeat_ms));
                found.owner_peer_id == *peer_id || silent >= *stale
            }
        };
        let taken = || format!("run {:?} belongs to peer {:?}", found.run_id, found.owner_peer_id);
        if ours { Ok(()) } else { Err(Error::PermissionDenied(taken())) }
    }
}

/// Write `failed` and remove the run's ref. Fails without a trace if another owner has the run, even one that
/// takes it over at this moment.
pub(super) async fn salvage(refs: &dyn Refs, failed: &FailedRunRecord, whose: Salvage<'_>) -> Result<()> {
    let (key, failed_key) = (RefKeys::run(&failed.run_id), RefKeys::failed(&failed.run_id));
    let before = refs.get(&failed_key).await?.body;
    let mut body = None;
    for _ in 0..ATTEMPTS {
        let state = refs.get(&key).await?;
        let found = state.body.as_ref().map(|body| decode_cbor::<RunRecord>(body)).transpose()?;
        match (&found, &whose) {
            // This call or another one got here before.
            (None, Salvage::Abandoned(..)) if body.is_some() || before.is_some() => return Ok(()),
            (None, Salvage::Abandoned(..)) => {
                return Err(Error::NotFound(format!("run {:?} left nothing to salvage", failed.run_id)));
            }
            (None, Salvage::Own(_)) => {}
            (Some(found), _) => {
                if let Err(error) = whose.check(found) {
                    if let Some(body) = &body {
                        restore(refs, &failed_key, body, before).await?;
                    }
                    return Err(error);
                }
            }
        }
        let mut failed = failed.clone();
        add_drops(&mut failed.auto_drops, found.as_ref().map_or(&[], |found| &found.auto_drops));
        let written = bytes::Bytes::from(encode_cbor(&failed)?);
        // First the salvaged record: the other order would leave a moment in which nothing protects the packs.
        write_ref(refs, &failed_key, Some(written.clone())).await?;
        body = Some(written);
        // Only the record that was checked goes. Whoever replaced it is looked at in the next round.
        if found.is_none() || refs.cas(&key, state.token.as_ref(), None).await? {
            return Ok(());
        }
    }
    Err(runtime(format!("{key} keeps changing")))
}

/// Take `written` back, unless somebody else replaced it.
async fn restore(
    refs: &dyn Refs,
    key: &str,
    written: &bytes::Bytes,
    before: Option<bytes::Bytes>,
) -> Result<()> {
    let state = refs.get(key).await?;
    if state.body.as_ref() == Some(written) {
        refs.cas(key, state.token.as_ref(), before).await?;
    }
    Ok(())
}

/// Remove a run's ref, unless it has another owner by now.
async fn remove(refs: &dyn Refs, owner: &RunRecord) -> Result<()> {
    let key = RefKeys::run(&owner.run_id);
    for _ in 0..ATTEMPTS {
        let state = refs.get(&key).await?;
        let Some(body) = &state.body else { return Ok(()) };
        if !same_owner(&decode_cbor(body)?, owner) {
            return Ok(());
        }
        if refs.cas(&key, state.token.as_ref(), None).await? {
            return Ok(());
        }
    }
    Err(runtime(format!("{key} keeps changing")))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use tl_objects::{LocalObjects, LocalObjectsConfig};
    use tl_refs::ObjectRefs;

    use super::*;

    #[tokio::test(start_paused = true)]
    async fn writes_are_rare_and_notice_other_writers() {
        let dir = tempfile::tempdir().unwrap();
        let config =
            LocalObjectsConfig { root: dir.path().join("store"), lock_dir: dir.path().join("locks") };
        let refs = ObjectRefs::new(Arc::new(LocalObjects::open(config).unwrap()));
        let checkpoint = Checkpoint::default();
        let mut record = RunRecord { run_id: "run".into(), run_epoch: 1, ..RunRecord::default() };
        assert!(checkpoint.take_due() && checkpoint.is_urgent(&record).await);
        assert_eq!(checkpoint.save(&refs, || Ok(record.clone())).await.unwrap(), Saved::Running);
        record.partial_commit = Some("commit".into());
        assert!(!checkpoint.take_due() && !checkpoint.is_urgent(&record).await, "progress can wait");
        tokio::time::advance(INTERVAL - Duration::from_secs(1)).await;
        assert!(!checkpoint.take_due());
        tokio::time::advance(Duration::from_secs(1)).await;
        assert!(checkpoint.take_due() && !checkpoint.take_due(), "once per interval");

        let write = async |change: &dyn Fn(&mut RunRecord)| {
            let state = refs.get(&RefKeys::run("run")).await.unwrap();
            let mut found: RunRecord = decode_cbor(&state.body.unwrap()).unwrap();
            change(&mut found);
            let body = encode_cbor(&found).unwrap().into();
            assert!(refs.cas(&RefKeys::run("run"), state.token.as_ref(), Some(body)).await.unwrap());
        };
        write(&|found| found.cancel_requested = true).await;
        assert_eq!(checkpoint.save(&refs, || Ok(record.clone())).await.unwrap(), Saved::CancelRequested);
        write(&|found| found.run_epoch = 2).await;
        assert_eq!(checkpoint.save(&refs, || Ok(record.clone())).await.unwrap(), Saved::Lost);
        checkpoint.remove(&refs, &record).await.unwrap();
        assert!(refs.get(&RefKeys::run("run")).await.unwrap().body.is_some(), "it belongs to the new owner");
    }

    #[tokio::test]
    async fn a_waiting_write_uses_the_record_of_its_turn() {
        let dir = tempfile::tempdir().unwrap();
        let config =
            LocalObjectsConfig { root: dir.path().join("store"), lock_dir: dir.path().join("locks") };
        let refs = ObjectRefs::new(Arc::new(LocalObjects::open(config).unwrap()));
        let checkpoint = Checkpoint::default();
        let record = Mutex::new(RunRecord { run_id: "run".into(), run_epoch: 1, ..RunRecord::default() });
        let current = || Ok(record.lock().unwrap().clone());
        let turn = checkpoint.written.lock().await;
        let mut write = std::pin::pin!(checkpoint.save(&refs, current));
        assert!(tokio::time::timeout(Duration::from_millis(20), write.as_mut()).await.is_err());
        record.lock().unwrap().partial_commit = Some("newer".into());
        drop(turn);
        assert_eq!(write.await.unwrap(), Saved::Running);
        let body = refs.get(&RefKeys::run("run")).await.unwrap().body.unwrap();
        assert_eq!(decode_cbor::<RunRecord>(&body).unwrap().partial_commit.as_deref(), Some("newer"));
    }
}
