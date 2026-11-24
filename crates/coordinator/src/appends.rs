//! Commit logs' rows for op caches and append-only system tables, joined into one Lance
//! commit per table over `WINDOW`. A commit's CPU goes mostly to the commit itself (its
//! manifest, data file and transaction), not to its rows, so the logs of several nodes cost
//! about one commit. A log is durable before its build, so the window delays only its reply
//! and when its rows become visible.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use arrow_array::RecordBatch;
use fg_core::{Error, Result};
use fg_store::partitions::{Mark, marks_property};
use fg_store::tables::Tables;
use tokio::sync::oneshot;

/// How long the first log's rows for a table wait for other logs' rows.
pub(crate) const WINDOW: Duration = Duration::from_millis(100);

/// Whether a table takes only appends of new rows from commit logs.
pub(crate) fn append_only(table: &str) -> bool {
    table.starts_with("cache:") || fg_store::system::APPENDED_TABLES.contains(&table)
}

/// The logs' rows waiting for their table's next commit.
#[derive(Default)]
pub(crate) struct Appends {
    waiting: Mutex<HashMap<String, Vec<Waiting>>>,
}

struct Waiting {
    rows: Vec<RecordBatch>,
    mark: Mark,
    done: oneshot::Sender<Result<Appended>>,
}

/// What appending one log's rows made.
pub(crate) struct Appended {
    /// The version holding them (`None`: they were no rows).
    pub version: Option<u64>,
    /// They made a commit of their own or were its first rows: counts commits between
    /// compactions.
    pub first: bool,
}

impl Appends {
    /// Append one log's rows to `table` (`mark` names them in the commit) with the rows of
    /// other logs that arrive within `WINDOW` of the first.
    pub(crate) async fn append(
        self: &Arc<Self>,
        tables: &Arc<Tables>,
        table: &str,
        rows: Vec<RecordBatch>,
        mark: Mark,
    ) -> Result<Appended> {
        let (done, appended) = oneshot::channel();
        let first = {
            let mut waiting = self.waiting.lock().unwrap();
            let queue = waiting.entry(table.to_string()).or_default();
            queue.push(Waiting { rows, mark, done });
            queue.len() == 1
        };
        if first {
            let (me, tables, table) = (self.clone(), tables.clone(), table.to_string());
            tokio::spawn(async move {
                tokio::time::sleep(WINDOW).await;
                let joined = me.waiting.lock().unwrap().remove(&table);
                flush(&tables, &table, joined.unwrap_or_default()).await;
            });
        }
        appended
            .await
            .map_err(|_| Error::Storage(format!("the append to {table} was dropped")))?
    }
}

async fn flush(tables: &Tables, table: &str, joined: Vec<Waiting>) {
    let properties = marks_property(joined.iter().map(|w| (&w.mark, 0)));
    let rows: Vec<RecordBatch> = joined.iter().flat_map(|w| w.rows.clone()).collect();
    let joined = match tables.append_rows_with(table, rows, properties).await {
        Ok(version) => {
            for (i, w) in joined.into_iter().enumerate() {
                let _ = w.done.send(Ok(Appended {
                    version,
                    first: i == 0,
                }));
            }
            return;
        }
        Err(e) if joined.len() == 1 => {
            let _ = joined.into_iter().next().unwrap().done.send(Err(e));
            return;
        }
        Err(_) => joined,
    };
    // One log's rows (a column of another type, say) must not fail the others' logs.
    for w in joined {
        let properties = marks_property([(&w.mark, 0)]);
        let appended = tables
            .append_rows_with(table, w.rows, properties)
            .await
            .map(|version| Appended {
                version,
                first: true,
            });
        let _ = w.done.send(appended);
    }
}
