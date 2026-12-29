//! One stage in several worker processes. Independent calls are divided among them, and their results come back in
//! the order of the input.
use futures_util::future::{join_all, try_join_all};
use tl_core::{Error, Result, runtime};
use tl_exec::{CheckedOutput, Emission, Invocation, Output, WorkerCall};
use tokio::sync::mpsc;

use super::call::Caller;

/// At least one caller, each with a process of its own.
pub(super) struct Replicas<'a> {
    pub first: Caller<'a>,
    pub others: Vec<Caller<'a>>,
}

/// What a replica passes on, in this order.
enum Page {
    Rows(Emission),
    /// Rows without a result, by their position among all calls. The checker of the whole call has to know them
    /// before the rows behind them.
    Gaps(Vec<(u32, String)>),
}

/// Passes on what one replica delivers. A slow consumer holds it back after one page.
struct Forward {
    pages: mpsc::Sender<Page>,
    /// Position of its first call among all of them.
    start: u64,
    missing: Option<Vec<(u32, String)>>,
    /// Failed rows that were passed on.
    told: usize,
    tagged: bool,
}

impl Forward {
    async fn send(&self, page: Page) -> Result<()> {
        self.pages.send(page).await.map_err(|_| runtime("nobody takes the output of a replica"))
    }

    /// Pass on the rows that failed since the last time, whose numbers are `offset` too low.
    async fn tell(&mut self, offset: u64) -> Result<()> {
        let new = self.missing.as_ref().and_then(|gaps| gaps.get(self.told..)).unwrap_or_default();
        if new.is_empty() {
            return Ok(());
        }
        let offset = u32::try_from(offset).map_err(runtime)?;
        let moved = new.iter().map(|(row, text)| Some((row.checked_add(offset)?, text.clone())));
        let gaps = moved.collect::<Option<Vec<_>>>().ok_or_else(|| runtime("too many rows for one call"))?;
        self.told += gaps.len();
        self.send(Page::Gaps(gaps)).await
    }
}

impl Output for Forward {
    fn missing(&mut self) -> Option<&mut Vec<(u32, String)>> {
        self.missing.as_mut()
    }

    fn completion_order(&self) -> bool {
        self.tagged
    }

    async fn emit(&mut self, mut item: Emission) -> Result<()> {
        // The gaps of calls that ended count from the start of the replica, as its rows do.
        self.tell(self.start).await?;
        // The checker of the whole call names the groups.
        item.group = None;
        item.parent = item.parent.map(|parent| parent + self.start);
        self.send(Page::Rows(item)).await
    }
}

impl Replicas<'_> {
    async fn divided(
        &mut self,
        input: Invocation<'_>,
        output: &mut CheckedOutput<'_, impl Output>,
        tagged: bool,
    ) -> Result<()> {
        let mut parts = input.split(output.scopes(), 1 + self.others.len())?;
        let retained = output.missing().is_some();
        let mut failure = None;
        loop {
            let (mut calls, mut pages) = (Vec::new(), Vec::new());
            // Tagged rows say where they belong, so all replicas can share one way.
            let mut shared = None;
            for caller in std::iter::once(&mut self.first).chain(&mut self.others) {
                let Some(part) = parts.next().transpose()? else { break };
                let known = shared.clone();
                let sender = known.unwrap_or_else(|| {
                    let (sender, receiver) = mpsc::channel(1);
                    pages.push(receiver);
                    sender
                });
                shared = tagged.then(|| sender.clone());
                let start = part.start as u64;
                let missing = retained.then(Vec::new);
                let mut sink = Forward { pages: sender, start, missing, told: 0, tagged };
                calls.push(async move {
                    let result = part.invoke(caller, &mut sink).await;
                    if let Err(Error::Call(_)) = &result
                        && sink.missing.as_ref().is_some_and(|gaps| !gaps.is_empty())
                    {
                        // The end of the part has moved them to their places.
                        sink.tell(0).await?;
                        return Ok(result.err());
                    }
                    result.map(|()| None)
                });
            }
            drop(shared);
            if calls.is_empty() {
                return failure.map_or(Ok(()), Err);
            }
            let deliver = async {
                for mut pages in pages {
                    while let Some(page) = pages.recv().await {
                        match page {
                            Page::Rows(item) => output.emit(item).await?,
                            Page::Gaps(gaps) => output.missing().ok_or(Error::PlanStale)?.extend(gaps),
                        }
                    }
                }
                Ok(())
            };
            let (errors, ()) = tokio::try_join!(try_join_all(calls), deliver)?;
            failure = failure.or(errors.into_iter().flatten().next());
        }
    }
}

impl WorkerCall for Replicas<'_> {
    fn compute_sample(&mut self) -> Option<(u64, bool)> {
        let samples = std::iter::once(&mut self.first).chain(&mut self.others);
        samples.filter_map(WorkerCall::compute_sample).max()
    }

    fn parallelism(&self) -> usize {
        1 + self.others.len()
    }

    async fn call(
        &mut self,
        input: Invocation<'_>,
        output: &mut CheckedOutput<'_, impl Output>,
    ) -> Result<()> {
        let width = input.width().map_or(1, u64::from);
        let tagged = output.completion_order() && output.missing().is_some();
        // A sink that takes rows as they get ready cannot say which are missing, and a live cursor has one reader.
        let shared = output.completion_order() && !tagged || input.streaming();
        if self.others.is_empty() || output.scopes() <= width || shared {
            return self.first.call(input, output).await;
        }
        self.divided(input, output, tagged).await
    }

    fn cancelled(&self) -> bool {
        self.first.cancelled()
    }

    async fn close(&mut self) -> Result<Option<Vec<u8>>> {
        // An operation keeps one idle process.
        join_all(self.others.iter_mut().map(Caller::discard)).await;
        self.first.close().await
    }
}
