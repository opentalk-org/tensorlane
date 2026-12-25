//! SDK attachments go straight to immutable object storage. Only the
//! trusted node may establish a content address after verifying every part.
use crate::{assignment::blobs::BlobScope, edits::remote::*};
use tl_run::ArtifactId;
use tl_storage::{Condition, ObjectMeta};
use tl_stream::Attachment;

const WIDTH: u64 = 16 << 20;

/// The etag of one uploaded part and, from a client that has BLAKE3, the
/// checksum of its bytes.
pub type Receipt = (String, Option<Hash>);

pub(super) fn checked(sum: &Option<Hash>) -> bool {
    sum.as_ref().is_none_or(|sum| blake3::Hash::from_hex(sum).is_ok())
}

pub(super) fn single(mut receipts: Vec<Receipt>) -> Result<Receipt> {
    if receipts.len() != 1 {
        return Err(Error::PlanStale);
    }
    receipts.pop().ok_or(Error::PlanStale)
}

pub(super) struct Pending {
    column: usize,
    row: usize,
    reservation: Reservation,
    meta: ObjectMeta,
    sums: Vec<Option<Hash>>,
}
impl Pending {
    pub(super) fn reads(&self, objects: &impl ObjectStore) -> Result<Attachment> {
        let parts = self
            .sums
            .iter()
            .enumerate()
            .map(|(i, sum)| {
                let width = if self.sums.len() == 1 { self.meta.size } else { WIDTH };
                let start = i as u64 * width;
                ReadGrant::uploaded(
                    objects,
                    &self.meta.key,
                    &self.meta.etag,
                    start..(start + width).min(self.meta.size),
                    sum.clone(),
                )
            })
            .collect::<Result<_>>()?;
        Ok(Attachment { column: self.column, row: self.row, parts })
    }
}

impl<S: ObjectStore> EditGrant<S> {
    pub async fn file<F: Future<Output = Result<Vec<Receipt>>> + Send>(
        &mut self,
        row: usize,
        field: &str,
        len: u64,
        upload: impl Fn(Vec<WriteGrant>) -> F + Send,
    ) -> Result<()> {
        let column = tl_stream::attachment_column(&self.schema, field)?;
        let pages = self.files.iter().map(|f| f.meta.size.div_ceil(WIDTH)).sum::<u64>();
        if !matches!(self.action, Edit::Append(_) | Edit::Upsert(_) | Edit::ById { delete: false, .. })
            || row >= 100_000
            || len == 0
            || len.div_ceil(WIDTH) > 2048 - pages
            || self.files.iter().filter(|f| f.row == row).count() >= 16
            || self.files.iter().any(|f| f.row == row && f.column == column)
        {
            return Err(invalid("invalid or oversized SDK attachment"));
        }
        let store = &self.store;
        store.read(|tx, f| tl_owner::check_head(tx, f, &self.head))?;
        let mut reservation = store.reserve_payload("blobs/standalone")?;
        let mut sums = Vec::new();
        let meta = if len <= 32 << 20 {
            let (tag, sum) = single(
                upload(vec![WriteGrant::issue(store.payloads().objects(), reservation.key(), len)?]).await?,
            )?;
            let meta = store.payloads().objects().head(reservation.key()).await?;
            if meta.etag != tag {
                return Err(Error::PlanStale);
            }
            sums.push(sum);
            meta
        } else {
            let parts = store.payloads().objects().r2()?.begin(reservation.key(), Condition::Absent).await?;
            reservation.track(store, &parts)?;
            let mut tags = Vec::new();
            let count = len.div_ceil(WIDTH) as usize;
            for start in (0..count).step_by(8) {
                let end = (start + 8).min(count);
                let grants = (start..end)
                    .map(|i| WriteGrant::part(&parts, i, WIDTH, len))
                    .collect::<Result<Vec<_>>>()?;
                let receipts = upload(grants).await?;
                if receipts.len() != end - start {
                    return Err(Error::PlanStale);
                }
                for (tag, sum) in receipts {
                    if tag.len() > 256 {
                        return Err(Error::PlanStale);
                    }
                    tags.push(tag);
                    sums.push(sum);
                }
            }
            parts.complete_signed(tags, WIDTH, len).await?
        };
        if meta.size != len || !sums.iter().all(checked) {
            return Err(Error::PlanStale);
        }
        self.files.push(Pending { column, row, reservation, meta, sums });
        Ok(())
    }

    /// Files the rows name that this store already has.
    pub(super) fn reuse_files(&self, stored: Vec<(Hash, u64)>, scope: &mut BlobScope<'_, S>) -> Result<()> {
        self.store.read(|tx, f| {
            stored.iter().try_for_each(|(id, len)| crate::edits::files::known(tx, f, id, *len))
        })?;
        stored.into_iter().try_for_each(|(id, _)| scope.record_edit(id))
    }

    pub(super) fn install_files(
        &mut self,
        rows: u64,
        hashes: Vec<Hash>,
        scope: &mut BlobScope<'_, S>,
    ) -> Result<()> {
        if self.files.len() != hashes.len() || self.files.iter().any(|f| f.row >= rows as usize) {
            return Err(Error::PlanStale);
        }
        if hashes.is_empty() {
            return Ok(());
        }
        let files = std::mem::take(&mut self.files);
        self.store.write(|tx, f| {
            tl_owner::check_head(tx, f, &self.head)?;
            for (file, hash) in files.into_iter().zip(hashes) {
                let digest = blake3::Hash::from_hex(&hash).map_err(|_| Error::PlanStale)?;
                let id = ArtifactId(hash);
                let len = file.meta.size;
                file.reservation.attach(tx, f, file.meta, &[(&id, len, digest)], false)?;
                scope.record_edit(id.0)?;
            }
            Ok(())
        })
    }
}
