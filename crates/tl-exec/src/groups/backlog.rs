//! A skewed key after the first live invocation can exceed one worker
//! frame. Give each of the earliest deferred keys independent cursors.
//! Later keys keep the ordinary packed representation, in encounter order.
use super::{Binding, Pages, Pending, keyed};
use crate::{Lag, Output, WorkerCall, cursors};
use arrow_array::RecordBatch;
use std::ops::Range;
use std::sync::{Arc, Mutex};
use tl_core::{Map, Result, invalid};

const MAX_DEFERRED_KEYS: usize = 4096;
const MAX_MARKER_BYTES: usize = 8 << 20;

#[derive(Default)]
pub(super) struct Backlog {
    order: Map<Vec<u8>, usize>,
    markers: Vec<Vec<RecordBatch>>,
    used: usize,
    /// Set once a key did not fit. Its group runs after every queue here, so
    /// a key seen later must not get a queue even if it is small enough.
    full: bool,
}

impl Backlog {
    pub(super) fn active(&self) -> bool {
        self.full || !self.markers.is_empty()
    }

    fn group(&mut self, encoded: &[u8], keys: &[RecordBatch], row: u64) -> Result<Option<usize>> {
        if let Some(&known) = self.order.get(encoded) {
            return Ok(Some(known));
        }
        let index = self.order.len();
        if self.full || index >= MAX_DEFERRED_KEYS {
            self.full = true;
            return Ok(None);
        }
        let marker = keyed::select(keys, vec![row])?;
        let next_used = marker.iter().fold(self.used.saturating_add(encoded.len()), |used, p| {
            used.saturating_add(p.get_array_memory_size()).saturating_add(256)
        });
        if next_used > MAX_MARKER_BYTES {
            self.full = true;
            return Ok(None);
        }
        self.used = next_used;
        self.order.insert(encoded.to_vec(), index);
        self.markers.push(marker);
        Ok(Some(index))
    }

    /// The caller already detached these batches from publisher credit.
    /// Slots 0..width belong to the still live first key.
    pub(super) async fn enqueue(
        &mut self,
        pages: &[RecordBatch],
        keys: usize,
        fields: &[Range<usize>],
        lag: &mut dyn Lag,
    ) -> Result<Vec<u64>> {
        let columns = pages[..keys].iter().map(|p| p.column(0).clone()).collect::<Vec<_>>();
        let mut encoded = Vec::new();
        let mut queues: Map<usize, Vec<u64>> = Map::new();
        let mut rest = Vec::new();
        for row in 0..pages[0].num_rows() {
            keyed::key(&columns, row, &mut encoded)?;
            match self.group(&encoded, &pages[..keys], row as u64)? {
                Some(group) => queues.entry(group).or_default().push(row as u64),
                None => rest.push(row as u64),
            }
        }
        for (group, indices) in queues {
            let values = keyed::select(&pages[keys..], indices)?;
            for (i, range) in fields.iter().enumerate() {
                let page = cursors::batch(values[range.clone()].to_vec())?;
                lag.push((group + 1) * fields.len() + i, page).await?;
            }
        }
        Ok(rest)
    }

    pub(super) async fn drain(
        self,
        lag: Box<dyn Lag>,
        binding: &Arc<Binding<'_>>,
        shared: &Pages,
        mut start: u64,
        worker: &mut impl WorkerCall,
        output: &mut impl Output,
    ) -> Result<u64> {
        let args = cursors::collections(binding.call).collect::<Vec<_>>();
        let domain = args.first().ok_or_else(|| invalid("missing deferred domain"))?.1;
        let mut reader = Reader(lag);
        for (group, marker) in self.markers.into_iter().enumerate() {
            let mut pages = shared.clone();
            let names = marker.iter().map(|m| m.schema_ref().field(0).name().clone()).collect::<Vec<_>>();
            let mut key = Pending::default();
            key.append(&names, &marker, 0, 1, 0)?;
            pages.extend(key.finish(domain)?);
            let state = Arc::new(Mutex::new(Some(reader)));
            let mut cursors = cursors::Cursors::default();
            let begin = (group + 1) * args.len();
            for (i, (slot, _, _, names)) in args.iter().enumerate() {
                let stream = cursors::projection(state.clone(), begin + i);
                cursors.insert(&mut pages, slot, names.clone(), stream, None);
            }
            let mut call = binding.projected(pages);
            call.cursors = cursors;
            if call.invoke_at(worker, output, start).await? != 1 {
                return Err(invalid("incomplete deferred group"));
            }
            reader = cursors::release(state)?;
            for i in begin..begin + args.len() {
                reader.0.discard(i);
            }
            start = start.checked_add(1).ok_or_else(|| invalid("group count overflow"))?;
        }
        Ok(start)
    }
}

struct Reader(Box<dyn Lag>);

impl cursors::Partition for Reader {
    async fn next(&mut self, index: usize) -> Result<Option<RecordBatch>> {
        self.0.pop(index).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{ArrayRef, StringArray};

    #[test]
    fn a_key_after_a_refused_one_never_overtakes_it() -> Result<()> {
        // Regression: a small key that still fit got its own queue and ran
        // before the larger keys refused earlier.
        let names = ["a".repeat(3 << 20), "b".repeat(3 << 20), "c".into(), "a".repeat(3 << 20)];
        let column: ArrayRef = Arc::new(StringArray::from_iter_values(&names));
        let keys = [RecordBatch::try_from_iter([("k", column)]).unwrap()];
        let mut backlog = Backlog::default();
        let mut queues = Vec::new();
        for (row, name) in names.iter().enumerate() {
            queues.push(backlog.group(name.as_bytes(), &keys, row as u64)?);
        }
        assert_eq!(queues, [Some(0), None, None, Some(0)]);
        Ok(())
    }

    #[test]
    fn a_first_key_that_does_not_fit_still_closes_the_backlog() -> Result<()> {
        let column: ArrayRef = Arc::new(StringArray::from_iter_values(["a".repeat(9 << 20)]));
        let keys = [RecordBatch::try_from_iter([("k", column)]).unwrap()];
        let mut backlog = Backlog::default();
        assert_eq!(backlog.group(b"a", &keys, 0)?, None);
        assert!(backlog.active());
        Ok(())
    }
}
