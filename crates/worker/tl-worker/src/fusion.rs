//! Chains of stages that hand their rows on in RAM, in small batches and without a round trip to a disk or
//! store.
use std::sync::Arc;

use arrow_array::RecordBatch;
use tl_columns::{concat_pages, visible_bytes};
use tl_core::{Result, invalid};
use tl_graph::{Schema, TargetPort};
use tl_types::WorkUnit;
use tokio::sync::mpsc;

use crate::exec::Blobs;
use crate::metrics::MetricCollector;

/// Contiguous cold `1->1`/filter/bounded `1->N` chain fused in-process in RAM.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FusedStage {
    pub stages: Vec<WorkUnit>,
    pub micro_batch_rows: usize,
    pub micro_batch_bytes: usize,
}

/// The most that a batch between two stages may hold, so that no stage waits for a large one. A single row
/// cannot be divided: it passes alone, whatever its size.
pub(crate) const MAX_ROWS: usize = 4096;
pub(crate) const MAX_BYTES: usize = 16 << 20;

/// Largest batch between two stages.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct MicroBatch {
    pub rows: usize,
    pub bytes: usize,
}

/// The reading end of a link: the output of the previous stage.
pub(crate) struct Upstream {
    pub target: TargetPort,
    pub schema: Schema,
    /// Blobs of the previous stage, if it reads or writes any.
    pub blobs: Option<Arc<Blobs>>,
    /// `None` marks the complete end.
    pub pages: mpsc::Receiver<Option<RecordBatch>>,
}

/// The writing end of a link. Rows go on as soon as the next stage can take them, and gather to larger batches
/// while it is busy.
pub(crate) struct Link {
    limit: MicroBatch,
    pages: mpsc::Sender<Option<RecordBatch>>,
    waiting: Vec<RecordBatch>,
    rows: usize,
    bytes: usize,
    metrics: MetricCollector,
}

/// Connect a stage with this output to the next one. One batch waits between them at most.
pub(crate) fn link(
    target: TargetPort,
    schema: Schema,
    blobs: Option<Arc<Blobs>>,
    limit: MicroBatch,
    metrics: MetricCollector,
) -> Result<(Link, Upstream)> {
    if limit.rows == 0 || limit.bytes == 0 {
        return Err(invalid("a micro-batch needs room for at least one row and one byte"));
    }
    let (sender, pages) = mpsc::channel(1);
    let link = Link { limit, pages: sender, waiting: Vec::new(), rows: 0, bytes: 0, metrics };
    Ok((link, Upstream { target, schema, blobs, pages }))
}

impl Link {
    pub async fn push(&mut self, batch: RecordBatch) -> Result<()> {
        let mut queue = vec![batch];
        while let Some(batch) = queue.pop() {
            let (rows, bytes) = (batch.num_rows(), visible_bytes(&batch));
            if rows > 1 && (rows > self.limit.rows || bytes > self.limit.bytes) {
                let half = rows.div_ceil(2).min(self.limit.rows);
                queue.push(batch.slice(half, rows - half));
                queue.push(batch.slice(0, half));
                continue;
            }
            if self.rows + rows > self.limit.rows || self.bytes + bytes > self.limit.bytes {
                self.flush().await?;
            }
            self.rows += rows;
            self.bytes += bytes;
            self.waiting.push(batch);
        }
        if self.pages.capacity() > 0 { self.flush().await } else { Ok(()) }
    }

    async fn flush(&mut self) -> Result<()> {
        if self.waiting.is_empty() {
            return Ok(());
        }
        let page =
            if self.waiting.len() == 1 { self.waiting.pop() } else { Some(concat_pages(&self.waiting)?) };
        self.waiting.clear();
        (self.rows, self.bytes) = (0, 0);
        // The next stage left. Either it failed, and its error stops the chain, or it has all that it needs.
        if self.pages.send(page).await.is_ok() {
            self.metrics.record_fused_batch();
        }
        Ok(())
    }

    /// Tell the next stage that it has everything. Without this it never ends.
    pub async fn finish(mut self) -> Result<()> {
        self.flush().await?;
        let _left = self.pages.send(None).await;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::{ArrayRef, Int64Array};

    use super::*;

    fn batch(range: std::ops::Range<i64>) -> RecordBatch {
        let column: ArrayRef = Arc::new(Int64Array::from_iter_values(range));
        RecordBatch::try_from_iter([("x", column)]).unwrap()
    }

    fn connect(rows: usize, bytes: usize) -> (Link, Upstream) {
        link(TargetPort::default(), Vec::new(), None, MicroBatch { rows, bytes }, MetricCollector::default())
            .unwrap()
    }

    #[tokio::test]
    async fn batches_are_cut_and_joined_to_the_limits() {
        for (rows, bytes, most) in [(4, 1 << 20, 4), (1000, 24, 3), (1, 1 << 20, 1)] {
            let (mut link, mut upstream) = connect(rows, bytes);
            let metrics = link.metrics.clone();
            let send = async move {
                for start in (0..30).step_by(10) {
                    link.push(batch(start..start + 10)).await.unwrap();
                }
                for start in 30..40 {
                    link.push(batch(start..start + 1)).await.unwrap();
                }
                link.finish().await.unwrap();
            };
            let receive = async {
                let mut pages = Vec::new();
                while let Some(Some(page)) = upstream.pages.recv().await {
                    assert!((1..=most).contains(&page.num_rows()));
                    pages.push(page);
                }
                pages
            };
            let ((), pages) = tokio::join!(send, receive);
            assert_eq!(metrics.snapshot().fused_batches, pages.len() as u64);
            assert_eq!(concat_pages(&pages).unwrap(), batch(0..40));
        }
    }

    #[tokio::test]
    async fn rows_go_on_at_once_when_the_next_stage_waits() {
        let (mut link, mut upstream) = connect(4096, 1 << 20);
        link.push(batch(0..1)).await.unwrap();
        assert_eq!(upstream.pages.recv().await.flatten().unwrap(), batch(0..1));
    }

    #[tokio::test]
    async fn a_row_above_the_limit_passes_alone() {
        let (mut link, mut upstream) = connect(4, 100);
        let texts: ArrayRef = Arc::new(arrow_array::StringArray::from(vec!["a", &"b".repeat(1000), "c"]));
        let rows = RecordBatch::try_from_iter([("x", texts)]).unwrap();
        let send = async {
            link.push(rows.clone()).await.unwrap();
            link.finish().await.unwrap();
        };
        let receive = async {
            let mut pages = Vec::new();
            while let Some(Some(page)) = upstream.pages.recv().await {
                pages.push(page);
            }
            pages
        };
        let ((), pages) = tokio::join!(send, receive);
        assert_eq!(pages.iter().map(RecordBatch::num_rows).collect::<Vec<_>>(), [1, 1, 1]);
        assert_eq!(concat_pages(&pages).unwrap(), rows);
    }

    #[test]
    fn empty_limits_are_rejected() {
        let limit = MicroBatch { rows: 0, bytes: 1 };
        assert!(link(TargetPort::default(), Vec::new(), None, limit, MetricCollector::default()).is_err());
    }
}
