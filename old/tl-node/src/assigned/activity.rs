//! One assignment can stream many inputs concurrently on different
//! executor threads. Capture counters before handing those streams off.
use super::{Arc, AtomicU64, Frames, Ordering, RecordBatch, stream};
use arrow_array::Array;
use futures::{StreamExt, TryStreamExt};
use std::time::Instant;
use tl_work::CallActivity;

// Use only visible payload bytes, never buffer capacity. Descriptor
// references may already be durable and do not imply another file upload.
fn value_bytes(column: &arrow_array::ArrayRef) -> u64 {
    use arrow_array::cast::AsArray;
    use arrow_schema::DataType as D;
    if let Some(mask) = column.nulls().filter(|mask| mask.null_count() > 0) {
        return mask.valid_slices().map(|(start, end)| value_bytes(&column.slice(start, end - start))).sum();
    }
    let n = column.len();
    let span = |a: &[i32]| (a[n] - a[0]) as u64;
    let wide = |a: &[i64]| (a[n] - a[0]) as u64;
    match column.data_type() {
        D::Utf8 => span(column.as_string::<i32>().value_offsets()),
        D::Binary => span(column.as_binary::<i32>().value_offsets()),
        D::LargeUtf8 => wide(column.as_string::<i64>().value_offsets()),
        D::LargeBinary => wide(column.as_binary::<i64>().value_offsets()),
        D::FixedSizeList(_, _) => value_bytes(column.as_fixed_size_list().values()),
        D::List(_) => {
            let array = column.as_list::<i32>();
            let offsets = array.value_offsets();
            value_bytes(&array.values().slice(offsets[0] as usize, span(offsets) as usize))
        }
        D::Struct(_) => column.as_struct().columns().iter().map(value_bytes).sum(),
        D::Boolean => n.div_ceil(8) as u64,
        ty => n as u64 * ty.primitive_width().unwrap_or(0) as u64,
    }
}

#[derive(Default)]
struct Counters {
    fetched: AtomicU64,
    bytes_in: AtomicU64,
    bytes_out: AtomicU64,
    wait: AtomicU64,
    transfer: AtomicU64,
    blob: AtomicU64,
    ram: AtomicU64,
    vram: AtomicU64,
}
tokio::task_local! { static CURRENT: Arc<Counters>; }

pub(crate) async fn scope<T>(work: impl Future<Output = T>) -> T {
    CURRENT.scope(Arc::default(), work).await
}

// A stream may move to another task. Keep the counter live until the
// last reader releases it without tying it to a process or owner lifetime.
type Active = Vec<(tl_run::RunId, std::sync::Weak<Counters>)>;
static ACTIVE: std::sync::Mutex<Active> = std::sync::Mutex::new(Vec::new());

pub(super) fn register(run: &str) -> tl_core::Result<()> {
    let mut active = ACTIVE.lock().map_err(tl_core::runtime)?;
    active.retain(|(_, c)| c.strong_count() != 0);
    active.push((run.to_owned(), CURRENT.try_with(Arc::downgrade).map_err(tl_core::runtime)?));
    Ok(())
}

pub(crate) fn fetched() -> tl_core::Result<tl_core::Map<tl_run::RunId, u64>> {
    let mut rows = tl_core::Map::new();
    for (run, counters) in ACTIVE.lock().map_err(tl_core::runtime)?.iter() {
        if let Some(c) = counters.upgrade() {
            let count = rows.entry(run.clone()).or_insert(0_u64);
            *count = count.saturating_add(c.fetched.load(Ordering::Relaxed));
        }
    }
    Ok(rows)
}

pub(super) fn input(frames: Frames) -> Frames {
    let Ok(activity) = CURRENT.try_with(Arc::clone) else { return frames };
    stream::try_unfold((frames, activity), |(mut frames, activity)| async move {
        let start = Instant::now();
        let next = frames.try_next().await?;
        elapsed(start, &activity.wait);
        let Some(frame) = next else { return Ok(None) };
        let size = frame.columns().iter().map(value_bytes).sum::<u64>();
        activity.fetched.fetch_add(frame.num_rows() as u64, Ordering::Relaxed);
        activity.bytes_in.fetch_add(size, Ordering::Relaxed);
        Ok(Some((frame, (frames, activity))))
    })
    .boxed()
}

pub(super) fn wait_ns() -> u64 {
    CURRENT.try_with(|c| c.wait.load(Ordering::Relaxed)).unwrap_or(0)
}

pub(super) fn output(frame: &RecordBatch) -> u64 {
    let size = frame.columns().iter().map(value_bytes).sum::<u64>();
    let _ = CURRENT.try_with(|c| c.bytes_out.fetch_add(size, Ordering::Relaxed));
    size
}

fn elapsed(start: Instant, counter: &AtomicU64) {
    counter.fetch_add(start.elapsed().as_nanos() as u64, Ordering::Relaxed);
}

pub(crate) async fn transfer<T>(work: impl Future<Output = T>) -> T {
    let start = Instant::now();
    let result = work.await;
    let _ = CURRENT.try_with(|c| elapsed(start, &c.transfer));
    result
}

pub(crate) async fn blob<T>(work: impl Future<Output = T>) -> T {
    let start = Instant::now();
    let result = work.await;
    let _ = CURRENT.try_with(|c| elapsed(start, &c.blob));
    result
}

pub(crate) fn peaks(ram: u64, vram: Option<u64>) {
    let _ = CURRENT.try_with(|c| {
        c.ram.fetch_max(ram, Ordering::Relaxed);
        if let Some(bytes) = vram {
            c.vram.fetch_max(bytes, Ordering::Relaxed);
        }
    });
}

pub(super) fn snapshot(op: &tl_graph::OpNode) -> Option<CallActivity> {
    use tl_graph::{InputSpec, OpKind};
    let read = |counter: &AtomicU64| counter.load(Ordering::Relaxed);
    let sampled = |counter: &AtomicU64| match read(counter) {
        0 => None,
        n => Some(n),
    };
    CURRENT
        .try_with(|c| CallActivity {
            bytes_in: read(&c.bytes_in),
            bytes_out: (!matches!(op.kind, OpKind::Input(InputSpec::Inline(_)))).then(|| read(&c.bytes_out)),
            wait_ns: read(&c.wait),
            transfer_ns: read(&c.transfer),
            blob_ns: read(&c.blob),
            peak_ram_bytes: sampled(&c.ram),
            peak_vram_bytes: sampled(&c.vram),
        })
        .ok()
}
