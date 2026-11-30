//! `count=N` rank groups (core-model §5 "`count=N`"): N ranks of one stream call, all granted or
//! none. Input row j in table order goes to rank `j mod N`, each rank is a chain of its own
//! (`[block_r, m, i]`), and group link m closes once every rank closed link m; its key is over the
//! ranks' link keys in rank order. Any rank's death restarts all N after the last group link, so
//! ranks meet again in their collectives. The environment of rank r is `rank_env`.
#![allow(dead_code)] // Wired by N-cell's `engine::build` (request R3).

use crate::chain::Start;
use crate::engine::{self, Driver, InputSpec};
use crate::range::{Event, Host, Out, Range, Sink, Spec};
use arrow_array::UInt32Array;
use fg_logic::keys::{bucket_key, group_key};
use fg_logic::loops::group_links;
use fg_model::ids::Key;
use fg_model::part::LinkRecord;
use fg_model::record::{ChainKind, ChainStatus};
use fg_model::{Error, Result};
use futures::future::BoxFuture;
use lance::deps::datafusion::arrow::compute::take_record_batch;
use std::sync::Arc;

/// `RANK`, `WORLD_SIZE`, `LOCAL_RANK`, `PEERS`, `MASTER_ADDR` and `MASTER_PORT` of rank `r`;
/// `peers` are the ranks' hosts in rank order, and rank 0's is the master.
pub(crate) fn rank_env(r: u32, peers: &[String], local: u32, port: u16) -> Vec<(String, String)> {
    let master = peers.first().cloned().unwrap_or_default();
    [
        ("RANK", r.to_string()),
        ("WORLD_SIZE", peers.len().to_string()),
        ("LOCAL_RANK", local.to_string()),
        ("PEERS", peers.join(",")),
        ("MASTER_ADDR", master),
        ("MASTER_PORT", port.to_string()),
    ]
    .map(|(k, v)| (k.to_owned(), v))
    .to_vec()
}

/// The ranks of one group call.
pub(crate) struct Group {
    spec: Spec,
    /// The group's call key (`keys::group_key`), which N enters.
    pub call_key: Key,
    ranks: Vec<Range>,
    /// Input rows routed so far: the next row's j.
    next: u64,
    /// Group links closed.
    pub closed: u64,
    restarts: Vec<u32>,
}

impl Group {
    /// `blocks[r]` is rank r's block; `starts` the ranks' stored decisions (by rank call key),
    /// all from the same group link.
    pub fn new(spec: Spec, host: Arc<dyn Host>, call: &Key, blocks: &[i64], starts: Vec<Start>) -> Group {
        let n = blocks.len() as u32;
        let call_key = group_key(call, n);
        let spec = Spec { kind: ChainKind::Group, ..spec };
        let rank = |(r, &block): (usize, &i64)| {
            let key = bucket_key(&call_key, r as u32);
            let start = starts.iter().find(|s| s.call_key == key).cloned();
            Range::new(
                spec.clone(),
                host.clone(),
                start.unwrap_or(Start { call_key: key, block, ..Start::default() }),
            )
        };
        let ranks: Vec<Range> = blocks.iter().enumerate().map(rank).collect();
        let closed = ranks.iter().map(|r| r.chain.k).min().unwrap_or(0);
        Group { spec, call_key, ranks, next: 0, closed, restarts: vec![0; n as usize] }
    }

    /// Routes row j to rank `j mod N`; an end reaches every rank.
    pub async fn feed(&mut self, ev: Event, sink: &mut dyn Sink) -> Result<()> {
        let Event::Rows { input, batch, file } = ev else {
            for r in &mut self.ranks {
                r.feed(ev.clone(), sink).await?;
            }
            return self.settle(sink).await;
        };
        let n = self.ranks.len() as u64;
        for (r, range) in self.ranks.iter_mut().enumerate() {
            let take: Vec<u32> = (0..batch.num_rows() as u64)
                .filter(|i| (self.next + i) % n == r as u64)
                .map(|i| i as u32)
                .collect();
            if !take.is_empty() {
                let batch = take_record_batch(&batch, &UInt32Array::from(take))?;
                range.feed(Event::Rows { input, batch, file }, sink).await?;
            }
        }
        self.next += batch.num_rows() as u64;
        self.settle(sink).await
    }

    /// Closes group links every rank reached, and restarts all ranks when one restarted.
    async fn settle(&mut self, sink: &mut dyn Sink) -> Result<()> {
        let reached = self.ranks.iter().map(|r| r.chain.k).min().unwrap_or(0);
        while self.closed < reached {
            sink.put(Out::Link(self.link(self.closed)));
            self.closed += 1;
        }
        let restarted: Vec<u32> = self.ranks.iter().map(|r| r.restarts).collect();
        if restarted != self.restarts {
            self.restarts = restarted;
            if self.ranks.iter().any(|r| r.chain.k != self.closed) {
                return Err(Error::Failed(
                    "restarting a group past its own links needs feed rescans (R7)".into(),
                ));
            }
            for (r, range) in self.ranks.iter_mut().enumerate() {
                if self.restarts[r] == 0 {
                    range.restart(sink).await?;
                }
            }
        }
        if self.ranks.iter().any(|r| r.status == ChainStatus::Failed) {
            self.ranks.iter_mut().for_each(|r| r.status = ChainStatus::Failed);
        }
        Ok(())
    }

    /// Group link m: keyed over the ranks' link m keys in rank order (`loops::group_links`).
    fn link(&self, m: u64) -> LinkRecord {
        let ranks: Vec<Vec<Key>> = self.ranks.iter().map(|r| r.closed_key(m).into_iter().collect()).collect();
        let key = group_links(&ranks).first().copied().unwrap_or_default();
        let (call_key, prev_state, input_digest) = (self.call_key, Key::default(), Key::default());
        LinkRecord {
            call_key,
            k: m,
            key,
            prev_state,
            state: None,
            input_digest,
            read_version: self.spec.read_version,
            reads: vec![],
            rows: vec![],
        }
    }

    pub async fn round(&mut self, sink: &mut dyn Sink) -> Result<()> {
        for r in &mut self.ranks {
            r.round(sink).await?;
        }
        self.settle(sink).await
    }

    pub async fn finish(&mut self, sink: &mut dyn Sink) -> Result<()> {
        for r in &mut self.ranks {
            r.finish(sink).await?;
        }
        self.settle(sink).await
    }
}

impl Driver for Group {
    fn inputs(&self) -> Vec<InputSpec> {
        crate::range::inputs(&self.spec)
    }
    fn event<'a>(&'a mut self, ev: engine::Event, sink: &'a mut engine::Sink) -> BoxFuture<'a, Result<()>> {
        match crate::range::event(&self.spec, ev) {
            Some(ev) => Box::pin(self.feed(ev, sink)),
            None => Box::pin(std::future::ready(Ok(()))),
        }
    }
    fn round<'a>(&'a mut self, sink: &'a mut engine::Sink) -> BoxFuture<'a, Result<()>> {
        Box::pin(Group::round(self, sink))
    }
    fn finish<'a>(&'a mut self, sink: &'a mut engine::Sink) -> BoxFuture<'a, Result<()>> {
        Box::pin(Group::finish(self, sink))
    }
}
