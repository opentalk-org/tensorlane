//! Each uploaded block object is granted, written by the node and verified
//! once. Small consecutive blocks share one object: the node marks all but
//! the last as `shared`, the owner grants one PUT for their total and checks
//! and records every block in order after a single verification.
use crate::assignment::block::*;

/// Blocks one shared upload may hold, and its bytes: one ordinary PUT.
const SHARED_BLOCKS: usize = 1024;
const SHARED_BYTES: u64 = 32 << 20;

impl<'a, S: ObjectStore> BlockWriter<'a, S> {
    /// Holds a block whose bytes travel with the next block's upload.
    /// Ordered checks wait for that upload: aligned layouts insert
    /// tombstones between blocks as each is recorded.
    pub fn stage(mut self, info: ReceivedBlock) -> Result<Self> {
        if self.temporary() || !info.block.shared {
            return Err(invalid("only a durable shared block can wait for the next upload"));
        }
        let len = info.validate(&self.table.schema, self.filter.is_some() || self.suffix.is_some())?;
        let total = self.staged.iter().map(|(_, n)| n).sum::<u64>() + len;
        if self.staged.len() >= SHARED_BLOCKS || total > SHARED_BYTES {
            return Err(invalid("shared block upload exceeds its bounds"));
        }
        self.staged.push((info, len));
        Ok(self)
    }

    /// Grants the object for `info` and every staged block before it.
    pub fn reserve(mut self, info: ReceivedBlock) -> Result<(PendingBlock<'a, S>, WriteGrant)> {
        if self.temporary() {
            return Err(invalid("temporary output cannot be uploaded"));
        }
        if info.block.shared {
            return Err(invalid("the last block of an upload cannot be shared"));
        }
        let len = if self.staged.is_empty() {
            self.check(&info)?
        } else {
            let own = info.validate(&self.table.schema, self.filter.is_some() || self.suffix.is_some())?;
            let total = self.staged.iter().map(|(_, n)| n).sum::<u64>() + own;
            if total > SHARED_BYTES {
                return Err(invalid("shared block upload exceeds its bounds"));
            }
            total
        };
        let job = self.job;
        job.store.payloads().objects().r2()?;
        let pending = job.store.reserve_payload("tables")?;
        let grant = WriteGrant::issue(job.store.payloads().objects(), pending.key(), len)?;
        Ok((PendingBlock { writer: self, pending, info, len }, grant))
    }
}

impl<'a, S: ObjectStore> PendingBlock<'a, S> {
    pub async fn accept(self, etag: String) -> Result<BlockWriter<'a, S>> {
        let Self { mut writer, pending, info, len } = self;
        let job = writer.job;
        current(&job.state)?;
        let meta = job.store.payloads().objects().head(pending.key()).await?;
        if meta.etag != etag || meta.size != len {
            return Err(Error::PlanStale);
        }
        let staged = std::mem::take(&mut writer.staged);
        let entries = staged
            .iter()
            .map(|(block, _)| block)
            .chain([&info])
            .flat_map(|block| block.block.columns.iter().map(|(id, n, sum)| (id.clone(), *n, (*sum).into())))
            .collect::<Vec<Entry>>();
        // `reserve` already checked a lone block; staged blocks are checked
        // here, in order, as each one follows the block recorded before it.
        let shared = !staged.is_empty();
        let mut reservation = Some((pending, meta, entries));
        for block in staged.into_iter().map(|(block, _)| block).chain([info]) {
            if shared {
                writer.check(&block)?;
            }
            writer = writer.record(block, reservation.take())?;
        }
        Ok(writer)
    }
}
