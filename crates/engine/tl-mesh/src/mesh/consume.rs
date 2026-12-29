//! The consumer side of a shuffle.
use std::collections::VecDeque;
use std::sync::Arc;
use std::time::Duration;

use futures_util::stream;
use tl_core::{Error, Result, runtime};
use tl_types::{PeerId, StageId};
use tokio::task::JoinHandle;
use tokio::time::Instant;

use super::protocol::Request;
use super::shuffle::{Claim, Position};
use super::{CALL, Node};
use crate::credit::Credit;
use crate::payload::SpoolFrame;
use crate::spool::SpoolCursor;
use crate::wire::{Broken, Receiver, Wire, lost};
use crate::{FrameStream, StreamFrame, TransportTier};

/// How long a consumer tries to reach a producer again before its unit fails. A producer that answers may
/// take as long as it needs for the next payload.
const RECONNECT: Duration = Duration::from_secs(15);
const FIRST_DELAY: Duration = Duration::from_millis(50);
const MAX_DELAY: Duration = Duration::from_secs(1);

/// Read a partition from all of its producers, in their order.
pub(super) fn open(
    node: &Arc<Node>,
    consumer: u32,
    run_id: &str,
    stage: &str,
    partition: u32,
) -> Result<FrameStream> {
    let producers = node.shuffles.producers(run_id, stage)?;
    let remote = producers.iter().filter(|peer| **peer != node.config.peer_id).count().max(1) as u64;
    // All of them send ahead at once and share the window of this consumer.
    let share = |total: u64| (total / remote).max(1);
    let window = Credit { frames: share(node.window.frames), bytes: share(node.window.bytes) };
    let mut sources = VecDeque::new();
    for producer in producers {
        let position = Position { stage: stage.to_owned(), partition, consumer, from: 0 };
        sources.push_back(if producer == node.config.peer_id {
            node.shuffles.claim(run_id, &position, &producer, Claim::Always)?;
            let spool = node.shuffles.resume(run_id, &position)?;
            Source::Local { cursor: Some(spool.cursor(partition, consumer, 0)?), done: 0 }
        } else {
            let (node, run_id) = (node.clone(), run_id.to_owned());
            let mut remote = Remote {
                node,
                producer,
                run_id,
                position,
                window,
                link: Link::Down,
                failing: None,
                done: false,
            };
            remote.connect(Duration::ZERO);
            Source::Remote(Box::new(remote))
        });
    }
    let merged = Merged { stage: stage.to_owned(), partition, sources, seq: 0 };
    let frames = stream::unfold(Some(merged), |merged| async move {
        let mut merged = merged?;
        match merged.next().await {
            Ok(frame) => frame.map(|frame| (Ok(frame), Some(merged))),
            Err(error) => Some((Err(error), None)),
        }
    });
    Ok(Box::pin(frames))
}

struct Merged {
    stage: StageId,
    partition: u32,
    sources: VecDeque<Source>,
    seq: u64,
}

enum Source {
    /// Payloads of this process are shared, not copied.
    Local {
        cursor: Option<SpoolCursor>,
        done: u64,
    },
    Remote(Box<Remote>),
}

impl Merged {
    async fn next(&mut self) -> Result<Option<StreamFrame>> {
        loop {
            let last_source = self.sources.len() == 1;
            let Some(source) = self.sources.front_mut() else { return Ok(None) };
            let Some((frame, tier)) = source.next().await? else {
                self.sources.pop_front();
                continue;
            };
            let seq = self.seq;
            self.seq += 1;
            return Ok(Some(StreamFrame {
                stage: self.stage.clone(),
                partition: self.partition,
                seq,
                tier,
                payload: frame.payload,
                end_of_stream: frame.last && last_source,
            }));
        }
    }
}

impl Source {
    async fn next(&mut self) -> Result<Option<(SpoolFrame, TransportTier)>> {
        match self {
            Self::Remote(remote) => remote.next().await,
            Self::Local { cursor, done } => {
                let Some(cursor) = cursor else { return Ok(None) };
                // Asking for more releases what came before.
                cursor.ack(*done)?;
                let frame = cursor.next().await?;
                *done += 1;
                Ok(frame.map(|frame| (frame, TransportTier::InProcess)))
            }
        }
    }
}

impl Drop for Source {
    fn drop(&mut self) {
        // A consumer that stops early must not hold up the others. Its spool may have failed, which is fine.
        if let Self::Local { cursor, .. } = self
            && let Some(cursor) = cursor.take()
        {
            let _ = cursor.close();
        }
    }
}

/// One producer on another peer. Continues after the last delivered payload when the connection fails.
struct Remote {
    node: Arc<Node>,
    producer: PeerId,
    run_id: String,
    position: Position,
    window: Credit,
    link: Link,
    /// When the producer was lost, and how long to wait before the next attempt.
    failing: Option<(Instant, Duration)>,
    /// Nothing more is expected from the producer.
    done: bool,
}

enum Link {
    Down,
    Connecting(JoinHandle<Wire<(Receiver, TransportTier)>>),
    Up(Box<Receiver>, TransportTier, Instant),
}

impl Remote {
    /// Connect in the background, so that all producers of a partition start to send at once.
    fn connect(&mut self, delay: Duration) {
        let (node, producer, run_id) = (self.node.clone(), self.producer.clone(), self.run_id.clone());
        let Position { stage, partition, consumer, from } = self.position.clone();
        let window = self.window;
        let limit = self.failing.map_or_else(Instant::now, |(since, _)| since) + RECONNECT;
        self.link = Link::Connecting(tokio::spawn(async move {
            tokio::time::sleep(delay).await;
            // An unknown peer may be starting. Treat it like one that is unreachable.
            let peer = node.members.get(&producer).await.map_err(lost)?;
            let request = Request::Shuffle { stage, partition, consumer, from, window };
            node.stream(&peer, &run_id, &request, window, from, limit).await
        }));
    }

    async fn next(&mut self) -> Result<Option<(SpoolFrame, TransportTier)>> {
        loop {
            let broken = match &mut self.link {
                Link::Down => lost("not connected"),
                Link::Connecting(task) => match task.await.map_err(runtime)? {
                    Ok((receiver, tier)) => {
                        self.link = Link::Up(Box::new(receiver), tier, Instant::now());
                        continue;
                    }
                    Err(broken) => broken,
                },
                Link::Up(receiver, tier, _) => match receiver.recv().await {
                    Ok(None) => {
                        self.done = true;
                        return Ok(None);
                    }
                    Ok(Some(frame)) => {
                        self.position.from = frame.seq + 1;
                        self.failing = None;
                        return Ok(Some((frame, *tier)));
                    }
                    Err(broken) => broken,
                },
            };
            if let Broken::Failed(error) = broken {
                self.done = true;
                return Err(error);
            }
            // A connection that held for a while was a success, even if its producer had nothing to send.
            if matches!(&self.link, Link::Up(_, _, since) if since.elapsed() >= RECONNECT) {
                self.failing = None;
            }
            let (since, delay) = self.failing.unwrap_or((Instant::now(), FIRST_DELAY));
            if since.elapsed() >= RECONNECT {
                return Err(Error::from(broken).context(&format!("peer {:?}", self.producer)));
            }
            self.failing = Some((since, (delay * 2).min(MAX_DELAY)));
            self.connect(delay);
        }
    }
}

impl Drop for Remote {
    fn drop(&mut self) {
        if let Link::Connecting(task) = &self.link {
            task.abort();
        }
        // Dropping an open stream tells the producer that this consumer left. Without one it would keep
        // everything for a consumer that never comes back.
        if self.done || matches!(self.link, Link::Up(..)) {
            return;
        }
        let Ok(runtime) = tokio::runtime::Handle::try_current() else { return };
        let (node, producer, run_id) = (self.node.clone(), self.producer.clone(), self.run_id.clone());
        let Position { stage, partition, consumer, .. } = self.position.clone();
        runtime.spawn(async move {
            // The end of the run cleans up after a producer that cannot be reached.
            let _ = node.ask(&producer, &run_id, Request::Leave { stage, partition, consumer }, CALL).await;
        });
    }
}
