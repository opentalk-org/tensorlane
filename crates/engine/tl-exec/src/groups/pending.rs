//! Pages held until their group is complete. A page may be a small slice of a
//! buffer it shares with many others, and each is charged for the whole of
//! it. Pages are joined into a buffer of their own before that charge can
//! exhaust the budget, so the budget bounds the group's data.
use super::*;
use arrow_data::ArrayData;
use std::sync::atomic::Ordering;
use tl_core::Error;

/// Charge held by one slot before its pages are checked for shared buffers.
const RECHECK: usize = 4 << 20;

/// The buffers a page keeps alive, each once: all buffers of a worker frame
/// or a stored block are often slices of a single one.
fn charge(page: &RecordBatch) -> usize {
    fn visit(data: &ArrayData, seen: &mut Set<usize>) -> usize {
        let nulls = data.nulls().map(|n| n.buffer());
        let own = data.buffers().iter().chain(nulls).map(|buffer| {
            let start = buffer.data_ptr().as_ptr() as usize;
            if seen.insert(start) { buffer.capacity() } else { 0 }
        });
        let own = own.fold(0, usize::saturating_add);
        data.child_data().iter().map(|child| visit(child, seen)).fold(own, usize::saturating_add)
    }
    let mut seen = Set::new();
    page.columns().iter().map(|column| visit(&column.to_data(), &mut seen)).fold(256, usize::saturating_add)
}

/// The bytes that the rows of a slice hold. Arrow counts for a slice of a list
/// the values of every row it was cut from.
fn own(data: &ArrayData) -> usize {
    let DataType::List(_) = data.data_type() else {
        if let DataType::Struct(_) = data.data_type() {
            return data.child_data().iter().map(own).fold(0, usize::saturating_add);
        }
        return data.get_slice_memory_size().unwrap_or(usize::MAX);
    };
    let offsets = &data.buffers()[0].typed_data::<i32>()[data.offset()..=data.offset() + data.len()];
    let (start, end) = (offsets[0] as usize, offsets[data.len()] as usize);
    own(&data.child_data()[0].slice(start, end - start)).saturating_add(size_of_val(offsets))
}

pub(super) fn join(parts: &[RecordBatch], host: Option<&Join>) -> Result<RecordBatch> {
    match host {
        Some(join) => join(parts),
        None => arrow_select::concat::concat_batches(&parts[0].schema(), parts).map_err(runtime),
    }
}

/// Joins each run of pages that hold little of the buffers they keep alive,
/// and returns by how much that lowers their charge. Other pages stay as they
/// are, so data that was joined before is not copied again. Pages before
/// `settled` were seen by an earlier pass, which keeps the total work linear.
fn compact(parts: &mut Vec<RecordBatch>, settled: &mut usize, host: Option<&Join>) -> Result<usize> {
    let sparse = |page: &RecordBatch| {
        let sizes = page.columns().iter().map(|column| own(&column.to_data()));
        sizes.fold(0, usize::saturating_add) < charge(page) / 2
    };
    let mut freed = 0usize;
    let recent = parts.split_off(*settled);
    for run in recent.chunk_by(|a, b| sparse(a) && sparse(b)) {
        if !sparse(&run[0]) {
            parts.extend_from_slice(run);
            continue;
        }
        let page = match run {
            [page] => {
                let rows = arrow_array::UInt32Array::from_iter_values(0..page.num_rows() as u32);
                arrow_select::take::take_record_batch(page, &rows).map_err(runtime)?
            }
            _ => join(run, host)?,
        };
        let before = run.iter().map(charge).fold(0, usize::saturating_add);
        let after = charge(&page);
        if after < before {
            freed += before - after;
            parts.push(page);
        } else {
            parts.extend_from_slice(run);
        }
    }
    // The last page can still be a small one that joins its successors.
    *settled = parts.len().saturating_sub(1);
    Ok(freed)
}

/// The pages of one slot, charged to a budget shared by all slots.
#[derive(Default)]
pub(in crate::groups) struct Retained {
    pages: Vec<RecordBatch>,
    settled: usize,
    held: usize,
    checked: usize,
    join: Option<Join>,
}

const OVERFLOW: &str = "collection input exceeds frame capacity";

/// Whether a read stopped at `INPUT_BYTES`, before any call saw its rows.
pub(in crate::groups) fn overflowed(error: &Error) -> bool {
    matches!(error, Error::Runtime(message) if message == OVERFLOW)
}

impl Retained {
    pub(in crate::groups) fn new(join: Option<Join>) -> Self {
        Self { join, ..Self::default() }
    }

    /// All rows as one page, or none if no page arrived.
    pub(in crate::groups) fn finish(mut self) -> Result<Option<RecordBatch>> {
        if self.pages.len() < 2 {
            return Ok(self.pages.pop());
        }
        join(&self.pages, self.join.as_ref()).map(Some)
    }

    pub(in crate::groups) fn push(
        &mut self,
        page: RecordBatch,
        extra: usize,
        remaining: &AtomicUsize,
    ) -> Result<()> {
        // An empty page only carries the schema until a page with rows does.
        if page.num_rows() == 0 && !self.pages.is_empty() {
            return Ok(());
        }
        if self.pages.first().is_some_and(|p| p.num_rows() == 0) {
            self.pages.clear();
            self.settled = 0;
            remaining.fetch_add(std::mem::take(&mut self.held), Ordering::Relaxed);
        }
        let bytes = charge(&page);
        let take = || {
            let cost = bytes.saturating_add(extra);
            remaining.try_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_sub(cost)).is_ok()
        };
        if !take() {
            self.release(remaining)?;
            if !take() {
                return Err(runtime(OVERFLOW));
            }
        }
        self.pages.push(page);
        self.held = self.held.saturating_add(bytes);
        if self.held.saturating_sub(self.checked) > RECHECK.max(self.checked) {
            self.release(remaining)?;
        }
        Ok(())
    }

    fn release(&mut self, remaining: &AtomicUsize) -> Result<()> {
        let freed = compact(&mut self.pages, &mut self.settled, self.join.as_ref())?.min(self.held);
        self.held -= freed;
        self.checked = self.held;
        remaining.fetch_add(freed, Ordering::Relaxed);
        Ok(())
    }
}

#[derive(Default)]
pub(in crate::groups) struct Pending {
    pub(in crate::groups) rows: usize,
    pub(in crate::groups) bytes: usize,
    columns: Map<SlotKey, (Vec<RecordBatch>, usize)>,
    join: Option<Join>,
}

impl Pending {
    pub(in crate::groups) fn new(join: Option<Join>) -> Self {
        Self { join, ..Self::default() }
    }

    pub(in crate::groups) fn append(
        &mut self,
        names: &[SlotKey],
        pages: &[RecordBatch],
        start: usize,
        len: usize,
        reserved: usize,
    ) -> Result<()> {
        for (name, page) in names.iter().zip(pages) {
            let slice = page.slice(start, len);
            self.bytes = self.bytes.saturating_add(charge(&slice));
            self.columns.entry(name.clone()).or_default().0.push(slice);
            if self.bytes.saturating_add(reserved) > INPUT_BYTES {
                for (parts, settled) in self.columns.values_mut() {
                    self.bytes = self.bytes.saturating_sub(compact(parts, settled, self.join.as_ref())?);
                }
                if self.bytes.saturating_add(reserved) > INPUT_BYTES {
                    return Err(runtime("group exceeds input budget of 128 MiB"));
                }
            }
        }
        self.rows += len;
        Ok(())
    }

    pub(in crate::groups) fn finish(&mut self, domain: &str) -> Result<Map<SlotKey, RecordBatch>> {
        let options = RecordBatchOptions::new().with_row_count(Some(self.rows));
        let length = RecordBatch::try_new_with_options(Arc::new(Schema::empty()), Vec::new(), &options)
            .map_err(runtime)?;
        let mut batches = Map::from([(domain.to_owned(), length)]);
        for (name, (mut parts, _)) in std::mem::take(&mut self.columns) {
            let batch =
                if parts.len() == 1 { parts.pop().unwrap() } else { join(&parts, self.join.as_ref())? };
            batches.insert(name, batch);
        }
        self.rows = 0;
        self.bytes = 0;
        Ok(batches)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{ArrayRef, Int64Array, StringArray};

    /// Two rows per page, all of them slices of one large batch.
    fn slices(rows: usize) -> impl Iterator<Item = RecordBatch> {
        let numbers: ArrayRef = Arc::new(Int64Array::from_iter_values(0..rows as i64));
        let names: ArrayRef = Arc::new(StringArray::from_iter_values((0..rows).map(|i| format!("n{i}"))));
        let batch = RecordBatch::try_from_iter([("v", numbers), ("n", names)]).unwrap();
        (0..rows / 2).map(move |i| batch.slice(i * 2, 2))
    }

    #[test]
    fn slices_of_a_shared_buffer_are_charged_for_their_own_rows() {
        // Regression: 30,000 pages of a few rows each exhausted 128 MiB while
        // their columns held 240 KB, so a small group input failed the run.
        let budget = AtomicUsize::new(INPUT_BYTES);
        let mut retained = Retained::default();
        for page in slices(60_000) {
            retained.push(page, 0, &budget).unwrap();
        }
        let whole = concat(&retained.pages);
        assert_eq!(whole, concat(&slices(60_000).collect::<Vec<_>>()));
        assert!(INPUT_BYTES - budget.into_inner() < 32 << 20);

        let mut pending = Pending::default();
        for page in slices(60_000) {
            pending.append(&["v".into()], &[page.project(&[0]).unwrap()], 0, 2, 0).unwrap();
        }
        assert_eq!(pending.finish("").unwrap()["v"], whole.project(&[0]).unwrap());
    }

    #[test]
    fn small_slices_are_joined_beside_a_full_page() {
        // Regression: once full pages took half the budget, slices that held
        // almost nothing were never joined and exhausted the rest.
        let large: ArrayRef = Arc::new(Int64Array::from_iter_values(0..9 << 20));
        let large = RecordBatch::try_from_iter([("v", large)]).unwrap();
        let shared: ArrayRef = Arc::new(Int64Array::from_iter_values(0..1 << 19));
        let shared = RecordBatch::try_from_iter([("v", shared)]).unwrap();
        let pages = || std::iter::once(large.clone()).chain((0..200).map(|i| shared.slice(i, 1)));
        let budget = AtomicUsize::new(INPUT_BYTES);
        let mut retained = Retained::default();
        let mut pending = Pending::default();
        for page in pages() {
            pending.append(&["v".into()], std::slice::from_ref(&page), 0, page.num_rows(), 0).unwrap();
            retained.push(page, 0, &budget).unwrap();
        }
        let whole = concat(&pages().collect::<Vec<_>>());
        assert_eq!(pending.finish("").unwrap()["v"], whole);
        assert_eq!(retained.finish().unwrap().unwrap(), whole);
    }

    #[test]
    fn columns_of_one_frame_are_charged_once() {
        // Regression: the offsets and the values of a live text page are
        // slices of one mapped frame, which counted twice.
        let bytes = arrow_buffer_frame(1 << 20);
        assert!(charge(&bytes) < (1 << 20) + 4096, "{}", charge(&bytes));
    }

    /// Offsets and values as two slices of a single allocation.
    fn arrow_buffer_frame(len: usize) -> RecordBatch {
        let mut frame = [0i32, len as i32].iter().flat_map(|n| n.to_le_bytes()).collect::<Vec<_>>();
        frame.resize(8 + len, b'x');
        let frame = arrow_array::Array::to_data(&arrow_array::UInt8Array::from(frame)).buffers()[0].clone();
        let data = ArrayData::builder(arrow_schema::DataType::Utf8)
            .len(1)
            .add_buffer(frame.slice_with_length(0, 8))
            .add_buffer(frame.slice_with_length(8, len))
            .build()
            .unwrap();
        RecordBatch::try_from_iter([("v", arrow_array::make_array(data))]).unwrap()
    }

    #[test]
    fn empty_pages_cost_nothing_beyond_the_first() {
        // Regression: each empty page kept its charge, so a stream with many
        // of them exhausted the budget without holding a row.
        let page = slices(2).next().unwrap();
        let budget = AtomicUsize::new(INPUT_BYTES);
        let mut retained = Retained::default();
        for _ in 0..1000 {
            retained.push(page.slice(0, 0), 0, &budget).unwrap();
        }
        let first = INPUT_BYTES - budget.load(Ordering::Relaxed);
        assert!(first > 0 && first <= charge(&page), "{first}");
        retained.push(page.clone(), 0, &budget).unwrap();
        for _ in 0..1000 {
            retained.push(page.slice(0, 0), 0, &budget).unwrap();
        }
        assert_eq!(INPUT_BYTES - budget.load(Ordering::Relaxed), charge(&page));
        assert_eq!(retained.finish().unwrap().unwrap(), page);
    }

    #[test]
    fn an_input_that_cannot_fit_still_fails() {
        let page = || {
            let column: ArrayRef = Arc::new(Int64Array::from_iter_values(0..1 << 20));
            RecordBatch::try_from_iter([("v", column)]).unwrap()
        };
        let budget = AtomicUsize::new(INPUT_BYTES);
        let mut retained = Retained::default();
        let failed = (0..17).find_map(|_| retained.push(page(), 0, &budget).err()).unwrap();
        assert!(failed.to_string().contains("exceeds frame capacity"));
        let mut pending = Pending::default();
        let failed = (0..17).find_map(|_| pending.append(&["v".into()], &[page()], 0, 1 << 20, 0).err());
        assert!(failed.unwrap().to_string().contains("128 MiB"));
    }

    fn concat(pages: &[RecordBatch]) -> RecordBatch {
        arrow_select::concat::concat_batches(&pages[0].schema(), pages).unwrap()
    }
}
