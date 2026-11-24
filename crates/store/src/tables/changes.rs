//! Edits of editable tables as they happen, for jobs that list a table and read it live
//! (design §3.4): each edit is a version plus the `_id`s it wrote or deleted. Readers ask for
//! the edits since the version they last read. The journal is bounded; a reader that falls
//! further behind than it, or before an edit too large to diff (`reset`), reads the table
//! again.

use std::collections::{HashMap, VecDeque};
use std::sync::Mutex;

use tokio::sync::watch;

const JOURNAL: usize = 4096;

#[derive(Clone, Debug, Default)]
pub struct Changes {
    /// Rows appended or updated.
    pub written: Vec<String>,
    pub deleted: Vec<String>,
    /// The version these changes lead to.
    pub version: u64,
}

struct Journal {
    edits: VecDeque<(u64, Vec<String>, Vec<String>)>,
    latest: watch::Sender<u64>,
    /// `since` a version before this one is `None`.
    floor: u64,
}

#[derive(Default)]
pub(crate) struct ChangeLog {
    tables: Mutex<HashMap<String, Journal>>,
}

impl ChangeLog {
    fn with<T>(&self, table: &str, f: impl FnOnce(&mut Journal) -> T) -> T {
        let mut tables = self.tables.lock().unwrap();
        let j = tables.entry(table.to_string()).or_insert_with(|| Journal {
            edits: VecDeque::new(),
            latest: watch::channel(0).0,
            floor: 0,
        });
        f(j)
    }

    pub(crate) fn record(
        &self,
        table: &str,
        version: u64,
        written: Vec<String>,
        deleted: Vec<String>,
    ) {
        self.with(table, |j| {
            // The same edit can arrive twice (forwarded, and found when catching up).
            if !j.edits.is_empty() && version <= *j.latest.borrow() {
                return;
            }
            j.edits.push_back((version, written, deleted));
            while j.edits.len() > JOURNAL {
                j.edits.pop_front();
            }
            j.latest.send_replace(version);
        });
    }

    /// An edit at `version` too large to record by `_id`.
    pub(crate) fn reset(&self, table: &str, version: u64) {
        self.with(table, |j| {
            if version <= *j.latest.borrow() {
                return;
            }
            j.edits.clear();
            j.floor = version;
            j.latest.send_replace(version);
        });
    }

    pub(crate) fn subscribe(&self, table: &str) -> watch::Receiver<u64> {
        self.with(table, |j| j.latest.subscribe())
    }

    /// Edits after `version`, merged; `None` if the journal no longer reaches back that far.
    pub(crate) fn since(&self, table: &str, version: u64) -> Option<Changes> {
        self.with(table, |j| {
            if version < j.floor
                || j.edits.front().is_some_and(|(v, _, _)| *v > version + 1) && version > 0
            {
                return None;
            }
            // Per id: whether its last edit wrote it, and when that state began (for order).
            let mut last: HashMap<&str, (bool, usize)> = HashMap::new();
            let mut seq = 0;
            let mut to = version;
            for (v, written, deleted) in j.edits.iter().filter(|(v, _, _)| *v > version) {
                let edits = written.iter().map(|id| (id, true));
                for (id, wrote) in edits.chain(deleted.iter().map(|id| (id, false))) {
                    let e = last.entry(id.as_str()).or_insert((!wrote, 0));
                    if e.0 != wrote {
                        *e = (wrote, seq);
                        seq += 1;
                    }
                }
                to = *v;
            }
            let mut ids: Vec<(&str, bool, usize)> =
                last.into_iter().map(|(id, (w, s))| (id, w, s)).collect();
            ids.sort_unstable_by_key(|(_, _, s)| *s);
            let mut out = Changes {
                version: to,
                ..Changes::default()
            };
            for (id, wrote, _) in ids {
                match wrote {
                    true => out.written.push(id.to_string()),
                    false => out.deleted.push(id.to_string()),
                }
            }
            Some(out)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn merges_edits_since_a_version() {
        let log = ChangeLog::default();
        log.record("t", 2, vec!["a".into()], vec![]);
        log.record("t", 3, vec!["b".into()], vec!["a".into()]);
        let c = log.since("t", 1).unwrap();
        assert_eq!(c.written, vec!["b".to_string()]);
        assert_eq!(c.deleted, vec!["a".to_string()]);
        assert_eq!(c.version, 3);
        assert!(log.since("t", 3).unwrap().written.is_empty());
    }

    #[test]
    fn a_reset_sends_earlier_readers_back_to_the_table() {
        let log = ChangeLog::default();
        log.record("t", 2, vec!["a".into()], vec![]);
        log.reset("t", 3);
        assert!(log.since("t", 2).is_none());
        assert_eq!(*log.subscribe("t").borrow(), 3);
        log.record("t", 4, vec!["b".into()], vec![]);
        assert_eq!(log.since("t", 3).unwrap().written, vec!["b".to_string()]);
    }

    #[test]
    fn merges_many_ids_in_linear_time() {
        let log = ChangeLog::default();
        let ids: Vec<String> = (0..200_000).map(|i| format!("r{i}")).collect();
        log.record("t", 2, ids.clone(), vec![]);
        log.record("t", 3, vec![], vec!["r5".into()]);
        let started = std::time::Instant::now();
        let c = log.since("t", 1).unwrap();
        assert!(started.elapsed() < std::time::Duration::from_secs(5));
        assert_eq!(c.written.len(), 199_999);
        assert_eq!(c.written[..2], ["r0".to_string(), "r1".to_string()]);
        assert_eq!(c.deleted, vec!["r5".to_string()]);
    }
}
