//! Edits of editable tables as they happen, for jobs that list a table and read it live
//! (design §3.4): each edit is a version plus the `_id`s it wrote or deleted. Readers ask for
//! the edits since the version they last read. The journal is bounded; a reader that falls
//! further behind than it reads the table again.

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

    pub(crate) fn subscribe(&self, table: &str) -> watch::Receiver<u64> {
        self.with(table, |j| j.latest.subscribe())
    }

    /// Edits after `version`, merged; `None` if the journal no longer reaches back that far.
    pub(crate) fn since(&self, table: &str, version: u64) -> Option<Changes> {
        self.with(table, |j| {
            if j.edits.front().is_some_and(|(v, _, _)| *v > version + 1) && version > 0 {
                return None;
            }
            let mut out = Changes {
                version,
                ..Changes::default()
            };
            for (v, written, deleted) in j.edits.iter().filter(|(v, _, _)| *v > version) {
                for id in written {
                    out.deleted.retain(|d| d != id);
                    if !out.written.contains(id) {
                        out.written.push(id.clone());
                    }
                }
                for id in deleted {
                    out.written.retain(|w| w != id);
                    if !out.deleted.contains(id) {
                        out.deleted.push(id.clone());
                    }
                }
                out.version = *v;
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
}
