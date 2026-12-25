//! Only a trusted node holds the call bytes. A reservation is single-use
//! and advancing the durable prefix requires the expected object version.
use crate::service::*;
use tl_pack::{PART_BYTES, ReadGrant, WriteGrant};
use tl_storage::Condition;
use tl_stream::{ActorSession, LogMessage, LogReply};

pub(super) struct PendingSeal {
    upload: tl_owner::Reservation,
    parts: Option<tl_storage::R2Upload>,
    id: ArtifactId,
    len: u64,
    checksum: [u8; 32],
    state: Hash,
    count: u64,
}

impl<S: ObjectStore> ActorLog<S> {
    pub fn session(&self) -> ActorSession {
        ActorSession { next: self.tip.next, state: self.tip.state.clone() }
    }

    pub async fn control(&mut self, request: LogMessage) -> Result<LogReply> {
        self.store.check_grants()?;
        self.store.read(|tx, f| tl_owner::check_head(tx, f, &self.head))?;
        match (self.upload.take(), request) {
            (None, LogMessage::Read(seq)) if seq < self.tip.next => self.store.read(|tx, f| {
                tl_owner::check_head(tx, f, &self.head)?;
                let Segment { start, count, record } = self.tip.segment(tx, seq)?;
                let Record::Pack(id) = record else {
                    return Err(invalid("actor session requires local replay"));
                };
                let loc = tl_owner::payload_location(tx, &id)?;
                let end = loc.offset.checked_add(loc.len).ok_or(Error::PlanStale)?;
                if loc.len > tl_stream::ACTOR_BATCH_BYTES as u64 {
                    return Err(Error::PlanStale);
                }
                let grant = ReadGrant::segmented(
                    self.store.payloads().objects(),
                    &loc.key,
                    &loc.etag,
                    loc.offset..end,
                    loc.checksum,
                )?;
                Ok(LogReply::Input { start, count, id, grant: Box::new(grant) })
            }),
            (None, LogMessage::Reserve { start, count, initial, state, id, len, checksum }) => {
                if start != self.tip.next
                    || !(1..=64).contains(&count)
                    || self.tip.state.as_ref().is_some_and(|s| *s != initial)
                    || [&id.0, &initial, &state].iter().any(|digest| blake3::Hash::from_hex(digest).is_err())
                    || !(1..=tl_stream::ACTOR_BATCH_BYTES as u64).contains(&len)
                {
                    return Err(invalid("actor sequence or state discontinuity"));
                }
                let mut upload = self.store.reserve_payload("actors/service")?;
                let (parts, grants) = if len <= 32 << 20 {
                    (None, vec![WriteGrant::issue(self.store.payloads().objects(), upload.key(), len)?])
                } else {
                    let parts =
                        self.store.payloads().objects().r2()?.begin(upload.key(), Condition::Absent).await?;
                    upload.track(&self.store, &parts)?;
                    let grants = (0..len.div_ceil(PART_BYTES) as usize)
                        .map(|i| WriteGrant::part(&parts, i, PART_BYTES, len))
                        .collect::<Result<Vec<_>>>()?;
                    (Some(parts), grants)
                };
                self.upload = Some(PendingSeal { upload, parts, id, len, checksum, state, count });
                Ok(LogReply::Write(grants))
            }
            (Some(p), LogMessage::Ack(tags)) => {
                if tags.iter().any(|tag| tag.is_empty() || tag.len() > 256) {
                    return Err(Error::PlanStale);
                }
                let meta = if let Some(parts) = p.parts {
                    parts.complete_signed(tags, PART_BYTES, p.len).await?
                } else {
                    let meta = self.store.payloads().objects().head(p.upload.key()).await?;
                    if tags.len() != 1 || tags[0] != meta.etag {
                        return Err(Error::PlanStale);
                    }
                    meta
                };
                if meta.size != p.len {
                    return Err(Error::PlanStale);
                }
                self.store.write(|tx, f| {
                    tl_owner::check_head(tx, f, &self.head)?;
                    p.upload.attach(tx, f, meta, &[(&p.id, p.len, p.checksum.into())], false)
                })?;
                self.commit(self.tip.next, p.count, Some(p.state), Pending::Pack(p.id))?;
                Ok(LogReply::Done)
            }
            _ => Err(invalid("unexpected actor journal request")),
        }
    }
}
