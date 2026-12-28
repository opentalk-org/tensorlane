//! Closed remote subscriptions retain projected checksums, never payloads.
//! A temporary block has no object location, so eviction must fail the attempt.
use crate::assignment::*;
use tl_core::Hash;
use tl_stream::{DeferredColumn, DeferredProjection};

#[derive(Default)]
pub(super) struct Pages {
    pub(super) shared: Map<usize, tl_core::Set<String>>,
    pub(super) pool: tl_pack::Pool,
    pub(super) pipe: Option<tl_stream::FeedLink>,
    /// Each block's rows and columns, with the column artifact only the owner knows.
    blocks: Vec<(usize, Vec<(Hash, DeferredColumn)>)>,
    pub(super) completion: Option<Vec<u32>>,
    sealed: bool,
}
pub(super) type Buffer = Arc<Mutex<Pages>>;

impl Pages {
    pub(super) fn queue(pool: tl_pack::Pool) -> Buffer {
        Arc::new(Mutex::new(Self { pool, ..Default::default() }))
    }
    pub(super) fn push(&mut self, info: &ReceivedBlock) -> Result<()> {
        if self.pipe.is_some() {
            return Ok(());
        }
        if self.sealed || (self.blocks.len() + 1).saturating_mul(info.block.columns.len().max(1)) > 65536 {
            return Err(invalid("temporary edge exceeds peer grant budget"));
        }
        let info = &info.block;
        let columns = info
            .ranges()
            .zip(&info.columns)
            .enumerate()
            .map(|(index, ((hash, r), (id, ..)))| {
                let files = info.links.iter().any(|(i, entries)| *i == index && !entries.is_empty());
                (id.0.clone(), DeferredColumn { hash, len: r.len(), cached: None, files })
            })
            .collect();
        self.blocks.push((info.rows as usize, columns));
        Ok(())
    }
    pub(super) fn seal(&mut self) {
        self.sealed = true;
    }
    /// The projection to send and the artifact of every column in it.
    pub(super) fn select(&self, column: Option<usize>) -> Result<(DeferredProjection, Vec<Hash>)> {
        if !self.sealed {
            return Err(invalid("temporary producer is not sealed"));
        }
        let mut artifacts = Vec::new();
        let pages = self
            .blocks
            .iter()
            .map(|(n, columns)| {
                let Some(i) = column else { return Ok((*n, None)) };
                let (id, item) = columns.get(i).cloned().ok_or(Error::PlanStale)?;
                artifacts.push(id);
                Ok((*n, Some(item)))
            })
            .collect::<Result<_>>()?;
        Ok((pages, artifacts))
    }
}

/// The pages a producer's remote subscribers may read, by output port.
#[derive(Default)]
pub(super) struct Outbox {
    pub(super) ports: Map<String, Buffer>,
    pub(super) pool: tl_pack::Pool,
}

impl Outbox {
    pub(super) fn with_sources(peer: Option<&peer::LiveInputs>) -> Result<Self> {
        let mut outbox = Self::default();
        if let Some(peer) = peer {
            for (_, pages) in peer.remote.values() {
                outbox.pool.inherit(&pages.lock().map_err(|_| Error::PlanStale)?.pool);
            }
        }
        Ok(outbox)
    }

    pub(super) fn queue(&mut self, port: &str) -> deferred::Buffer {
        self.ports.entry(port.to_owned()).or_insert_with(|| deferred::Pages::queue(self.pool.clone())).clone()
    }

    pub(super) fn seal(&self) -> Result<()> {
        for pages in self.ports.values() {
            pages.lock().map_err(|_| Error::PlanStale)?.seal();
        }
        Ok(())
    }

    pub(super) fn outgoing(&self) -> Result<Option<tl_stream::FeedLink>> {
        let Some(pages) = self.ports.get("") else { return Ok(None) };
        Ok(pages.lock().map_err(|_| Error::PlanStale)?.pipe.clone())
    }
}
