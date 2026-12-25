//! Signed windows over back-to-back extents of one object. Blocks written
//! together share an object, and a scan granted one signed range per block
//! paid a request per block (parity B1h: 489 GETs over 2 objects). The owner
//! signs one window over each run of exactly adjacent granted extents, so it
//! never covers a byte outside them; each member keeps its own range and
//! checksum. A worker fetches the window once and slices every member.
use super::ReadGrant;
use bytes::Bytes;
use std::{
    collections::VecDeque,
    ops::Range,
    sync::{Arc, LazyLock, Mutex},
};
use tl_core::{Error, Map, Result};
use tl_storage::ObjectStore;
use tokio::sync::OnceCell;

/// A window is one ordinary GET: large enough to amortize a round trip,
/// small enough that a few in memory stay cheap.
const WINDOW: u64 = 8 << 20;
/// Windows a worker keeps for members still to be sliced. Scans read members
/// in order, a few blocks ahead, so they need the current window and its successor.
const RETAINED: usize = 4;

/// Signs a window for each run of at least two adjacent extents and records
/// it in `windows` by id. Members keep their own signed range as well, so a
/// part of the grants that holds only some members reads those alone.
pub fn coalesce_grants<'a>(
    store: &impl ObjectStore,
    grants: impl Iterator<Item = &'a mut ReadGrant>,
    windows: &mut Map<String, String>,
) -> Result<()> {
    let mut members: Vec<&mut ReadGrant> =
        grants.filter(|g| g.object.is_some() && g.window.is_none()).collect();
    members.sort_by(|a, b| (&a.object, &a.etag, a.range.start).cmp(&(&b.object, &b.etag, b.range.start)));
    let extents =
        members.iter().map(|g| (g.object.as_deref(), g.etag.as_str(), g.range.clone())).collect::<Vec<_>>();
    for run in runs(&extents) {
        if run.len() < 2 {
            continue;
        }
        let window = members[run.start].range.start..members[run.end - 1].range.end;
        let key = members[run.start].object.clone().ok_or(Error::PlanStale)?;
        let url = store.r2()?.read_url(&key, &members[run.start].etag, &window)?;
        let id = blake3::hash(url.as_bytes()).to_hex()[..16].to_string();
        for member in &mut members[run] {
            member.window = Some((id.clone(), window.clone()));
        }
        windows.insert(id, url);
    }
    Ok(())
}

/// Index runs of exactly adjacent extents of one object generation, each at
/// most `WINDOW` bytes. `extents` are sorted by object, tag and offset.
fn runs(extents: &[(Option<&str>, &str, Range<u64>)]) -> Vec<Range<usize>> {
    let mut out: Vec<Range<usize>> = Vec::new();
    for (i, (object, tag, range)) in extents.iter().enumerate() {
        if let Some(run) = out.last_mut() {
            let (first, last) = (&extents[run.start], &extents[i - 1]);
            if first.0 == *object
                && first.1 == *tag
                && last.2.end == range.start
                && range.end - first.2.start <= WINDOW
            {
                run.end = i + 1;
                continue;
            }
        }
        out.push(i..i + 1);
    }
    out
}

type Cell = Arc<OnceCell<Bytes>>;
static WINDOWS: LazyLock<Mutex<VecDeque<(String, Cell)>>> = LazyLock::new(Default::default);

/// Fetches the window `url` names once for all members asking for it.
pub(super) async fn fetch<F: Future<Output = Result<Bytes>>>(
    url: &str,
    read: impl FnOnce() -> F,
) -> Result<Bytes> {
    let cell = {
        let mut windows = WINDOWS.lock().map_err(|_| Error::PlanStale)?;
        match windows.iter().find(|(held, _)| held == url) {
            Some((_, cell)) => cell.clone(),
            None => {
                if windows.len() == RETAINED {
                    windows.pop_front();
                }
                let cell = Cell::default();
                windows.push_back((url.to_owned(), cell.clone()));
                cell
            }
        }
    };
    cell.get_or_try_init(read).await.cloned()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn runs_join_only_exactly_adjacent_extents_of_one_generation() {
        let e = |object, tag, range: Range<u64>| (Some(object), tag, range);
        let extents = [
            e("a", "1", 0..10),
            e("a", "1", 10..20),
            // A gap: the bytes between may belong to an ungranted column.
            e("a", "1", 21..30),
            e("a", "2", 30..40),
            e("b", "1", 40..50),
            // Joined, the run would span one byte more than a window.
            e("b", "1", 50..WINDOW + 41),
        ];
        assert_eq!(runs(&extents), vec![0..2, 2..3, 3..4, 4..5, 5..6]);
    }

    #[tokio::test]
    async fn concurrent_members_fetch_a_window_once() {
        let fetches = std::sync::atomic::AtomicUsize::new(0);
        let read = || async {
            fetches.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            tokio::task::yield_now().await;
            Ok(Bytes::from_static(b"window"))
        };
        let all = futures::future::join_all((0..8).map(|_| fetch("test://window-once", read))).await;
        assert!(all.iter().all(|w| w.as_deref() == Ok(&b"window"[..])));
        assert_eq!(fetches.load(std::sync::atomic::Ordering::SeqCst), 1);
    }
}
