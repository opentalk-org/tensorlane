//! Joined actor checkpoints travel directly between a trusted worker and R2.
//! Bind the predecessor and the newly sealed transition log to the same lease.
use crate::checkpoint::*;
use tl_owner::Payloads;
use tl_pack::{ReadGrant, WriteGrant};
use tl_run::ArtifactId;
use tl_stream::{ActorAssignment, ActorReceipt};

impl Journal {
    pub fn assignment<S: ObjectStore>(&self, store: &Owner<S>) -> Result<ActorAssignment> {
        let mut grant = ActorAssignment::new(self.actor.clone());
        if let Some((parent, execution)) = &self.previous {
            grant.predecessor = Some(execution.clone());
            let prior =
                store.read(|tx, f| crate::proofs::actor_checkpoint(tx, f, parent, execution, &self.actor))?;
            grant.prior = prior.map(|(_, p)| read_grant(store.payloads(), p)).transpose()?;
        }
        Ok(grant)
    }

    pub async fn accept<S: ObjectStore, F: Future<Output = Result<String>> + Send>(
        &self,
        store: &Owner<S>,
        receipt: ActorReceipt,
        upload: impl FnOnce(WriteGrant) -> F,
        active: impl Fn(&dyn Transaction, &tl_owner::Fence) -> Result<()> + Send,
    ) -> Result<()> {
        let ActorReceipt { predecessor, log, checksum } = receipt;
        if self.previous.as_ref().map(|(_, key)| key) != predecessor.as_ref()
            || !log.belongs_to(&self.actor)
            || log.bytes == 0
            || log.offsets.is_some()
            || blake3::Hash::from_hex(&log.states.0).is_err()
            || self.record.get().is_some()
        {
            return Err(invalid("actor journal outside assigned checkpoint"));
        }
        upload_states(store, log.bytes, &[(&log.states, log.bytes, checksum.into())], upload, active).await?;
        self.record.set(log).map_err(|_| invalid("repeated actor journal"))
    }
}

/// A trusted joined worker uploads the journal object directly. Attach it
/// only with the reported size and version, under the caller's liveness check.
pub(super) async fn upload_states<S: ObjectStore, F: Future<Output = Result<String>> + Send>(
    store: &Owner<S>,
    size: u64,
    items: &[(&ArtifactId, u64, blake3::Hash)],
    upload: impl FnOnce(WriteGrant) -> F,
    active: impl Fn(&dyn Transaction, &tl_owner::Fence) -> Result<()> + Send,
) -> Result<()> {
    let pending = store.reserve_payload("actors/states")?;
    let etag = upload(WriteGrant::issue(store.payloads().objects(), pending.key(), size)?).await?;
    let meta = store.payloads().objects().head(pending.key()).await?;
    if meta.size != size || meta.etag != etag {
        return Err(Error::PlanStale);
    }
    store.write(|tx, f| {
        active(tx, f)?;
        pending.attach(tx, f, meta, items, false)
    })
}

/// Read access to exactly one verified journal range.
pub(super) fn read_grant<S: ObjectStore>(payloads: &Payloads<S>, p: tl_pack::Location) -> Result<ReadGrant> {
    let end = p.offset.checked_add(p.len).ok_or(Error::PlanStale)?;
    ReadGrant::issue(payloads.objects(), &p.key, &p.etag, p.offset..end, p.checksum)
}
