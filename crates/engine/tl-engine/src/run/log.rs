//! What a run tells about itself in the system tables `jobs`, `calls`, `errors` and `logs`.
use tl_core::{Error, Map, Result};
use tl_graph::{NodeId, OpNode, PersistMode};
use tl_tables::WriteRequest;
use tl_types::Gaps;

use super::units::{UnitRun, seconds};
use crate::engine::now_ms;
use crate::sql::{CallRow, ErrorRow, JobRow, LogRow, RowIds, SystemRow, Time, Work, call_id};

/// Failed rows of a run that are listed by themselves. A failing call usually fails the same way everywhere.
const MAX_ERRORS: usize = 10_000;
/// Units and printed lines of a run that are listed. All of them are in memory until the run ends.
pub(crate) const MAX_CALLS: usize = 100_000;
const MAX_LINES: usize = 100_000;
/// A message below the first size is only limited by the number of rows. All longer ones share the second.
const SHORT_TEXT: usize = 1 << 10;
const LONG_TEXTS: usize = 64 << 10;
/// What `errors` calls a failure of user code, which leaves other calls alone.
pub(crate) const CALL: &str = "Call";

/// The first rows of a table, and how many others there were.
struct Capped<T> {
    rows: Vec<T>,
    limit: usize,
    left: u64,
}

impl<T> Capped<T> {
    fn new(limit: usize) -> Self {
        Self { rows: Vec::new(), limit, left: 0 }
    }

    fn push(&mut self, row: impl FnOnce() -> T) {
        if self.rows.len() < self.limit { self.rows.push(row()) } else { self.left += 1 }
    }

    fn room(&self) -> usize {
        self.limit - self.rows.len()
    }
}

pub(crate) struct Log {
    calls: Capped<CallRow>,
    errors: Capped<ErrorRow>,
    lines: Capped<LogRow>,
    /// Bytes of long messages in `errors`.
    long: usize,
    /// All units, whether they are listed or not.
    work: Work,
}

impl Default for Log {
    fn default() -> Self {
        let (calls, errors) = (Capped::new(MAX_CALLS), Capped::new(MAX_ERRORS));
        Self { calls, errors, lines: Capped::new(MAX_LINES), long: 0, work: Work::default() }
    }
}

/// An operation: its name, and the ID behind it.
type Named<'a> = (&'a str, &'a NodeId);

fn kind(error: &Error) -> &'static str {
    if matches!(error, Error::Call(_)) { CALL } else { error.code() }
}

fn split_traceback(message: &str) -> (String, Option<String>) {
    match message.split_once('\n') {
        Some((message, traceback)) => (message.to_owned(), Some(traceback.to_owned())),
        None => (message.to_owned(), None),
    }
}

fn error_row(job: &str, name: &str, kind: &str, text: &str) -> ErrorRow {
    let (message, traceback) = split_traceback(text);
    ErrorRow {
        job: job.into(),
        op: name.into(),
        attempts: 1,
        error_type: kind.into(),
        message,
        traceback,
        time: Time(now_ms()),
        ..ErrorRow::default()
    }
}

impl Log {
    /// Note the units of a stage and what they printed.
    pub fn stage(&mut self, job: &str, name: &str, op: &OpNode, runs: &[UnitRun]) {
        for run in runs {
            let (status, rows_out) = match &run.outcome {
                Ok(receipt) if receipt.details.failures.is_empty() => ("succeeded", Some(receipt.rows)),
                Ok(receipt) => ("partial", Some(receipt.rows)),
                Err(_) => ("failed", None),
            };
            // Of a failed unit, only its times are known.
            let usage = run.outcome.as_ref().ok().and_then(|receipt| receipt.details.usage.clone());
            let usage = usage.unwrap_or_default();
            self.work.calls += 1;
            self.work.rows += rows_out.unwrap_or_default();
            self.calls.push(|| CallRow {
                id: call_id(job, &op.id.0, run.partition),
                job: job.into(),
                op: name.into(),
                op_hash: op.op_hash.clone(),
                call_key: run.call_key.clone(),
                worker: run.worker.clone(),
                attempt: u64::from(run.attempt),
                status: status.into(),
                rows_in: run.rows.as_ref().map(|rows| rows.end - rows.start),
                rows_out,
                worker_s: run.worker_s,
                wait_s: run.wait_s,
                rows_cached: usage.rows_cached,
                blob_s: usage.blob_us.map(seconds),
                transfer_s: usage.transfer_us.map(seconds),
                bytes_in: usage.bytes_in,
                bytes_out: usage.bytes_out,
                peak_ram_bytes: usage.peak_ram_bytes,
                peak_vram_bytes: usage.peak_vram_bytes,
            });
            for line in &run.logs {
                self.lines.push(|| LogRow {
                    job: job.into(),
                    op: name.into(),
                    worker: run.worker.clone(),
                    process: line.process.clone(),
                    stream: line.stream.clone(),
                    line: line.line.clone(),
                    time: Time(line.time_ms),
                });
            }
        }
    }

    /// What all units did, also those that `calls` has no room for.
    pub fn work(&self) -> Work {
        self.work
    }

    fn error(&mut self, row: ErrorRow) {
        let bytes = row.message.len() + row.traceback.as_ref().map_or(0, String::len);
        let long = if bytes > SHORT_TEXT { bytes } else { 0 };
        if self.long > LONG_TEXTS {
            self.errors.left += 1;
        } else if self.long + long > LONG_TEXTS {
            let start = row.message.floor_char_boundary(SHORT_TEXT);
            let start = &row.message[..start];
            let message = format!("failed assignment diagnostics exceed run limit: {start}");
            self.errors.push(|| ErrorRow { error_type: "Runtime".into(), message, traceback: None, ..row });
        } else {
            self.errors.push(|| row);
        }
        self.long += long;
    }

    /// Note every call without a result. `ids` names the rows that the calls got.
    pub fn gaps(
        &mut self,
        job: &str,
        (name, id): Named<'_>,
        gaps: &Gaps,
        runs: &[UnitRun],
        ids: Option<&RowIds>,
    ) -> Result<()> {
        let listed = gaps.rows.len().min(self.errors.room());
        self.errors.left += (gaps.rows.len() - listed) as u64;
        let mut names = ids.map(|ids| ids.names(&gaps.rows[..listed])).transpose()?.into_iter().flatten();
        let mut tried = Map::new();
        for run in runs {
            match &run.outcome {
                Ok(receipt) => {
                    tried.extend(receipt.details.failures.iter().map(|(row, _)| (*row, (run, CALL))));
                }
                Err(error) => {
                    let rows = run.rows.clone().unwrap_or_default();
                    let lost = gaps.rows[..listed].iter().filter(|row| rows.contains(row));
                    tried.extend(lost.map(|row| (*row, (run, kind(error)))));
                }
            }
        }
        for (row, text) in gaps.rows[..listed].iter().zip(&gaps.messages) {
            let (run, kind) = tried.get(row).map_or((None, CALL), |(run, kind)| (Some(run), *kind));
            self.error(ErrorRow {
                _id: names.next(),
                call: run.map(|run| call_id(job, &id.0, run.partition)),
                attempts: run.map_or(1, |run| u64::from(run.attempt)),
                ..error_row(job, name, kind, text)
            });
        }
        Ok(())
    }

    /// Note the units that failed as a whole. Returns whether there was one.
    pub fn lost(&mut self, job: &str, (name, id): Named<'_>, runs: &[UnitRun]) -> bool {
        let mut found = false;
        for run in runs {
            let Err(error) = &run.outcome else { continue };
            found = true;
            self.error(ErrorRow {
                call: Some(call_id(job, &id.0, run.partition)),
                attempts: u64::from(run.attempt),
                ..error_row(job, name, kind(error), &error.to_string())
            });
        }
        found
    }

    /// Note failures of an earlier run that this one leaves alone. Without `ids`, the whole operation failed.
    pub fn skipped(&mut self, job: &str, name: &str, gaps: &Gaps, ids: &[String]) {
        let kind = if gaps.fatal { "Runtime" } else { CALL };
        if gaps.rows.is_empty() {
            self.error(error_row(job, name, kind, &gaps.message));
        }
        let mut ids = ids.iter().cloned();
        for text in &gaps.messages {
            self.error(ErrorRow { _id: ids.next(), ..error_row(job, name, kind, text) });
        }
    }

    /// Note a failure that belongs to no unit.
    pub fn failure(&mut self, job: &str, name: &str, error: &Error) {
        self.error(error_row(job, name, kind(error), &error.to_string()));
    }

    /// The tables that have rows.
    pub fn tables(&self, scope: &str, job: JobRow) -> Result<Vec<(&'static str, WriteRequest)>> {
        let left = [("calls", self.calls.left), ("errors", self.errors.left), ("logs", self.lines.left)];
        let notes = left.into_iter().filter(|(_, left)| *left > 0).map(|(table, left)| LogRow {
            job: job.id.clone(),
            process: "engine".into(),
            stream: "stderr".into(),
            line: format!("the table {table} leaves out {left} more rows of this run"),
            time: Time(now_ms()),
            ..LogRow::default()
        });
        let lines: Vec<_> = self.lines.rows.iter().cloned().chain(notes).collect();
        let parts = [
            table(scope, &[job])?,
            table(scope, &self.calls.rows)?,
            table(scope, &self.errors.rows)?,
            table(scope, &lines)?,
        ];
        Ok(parts.into_iter().flatten().collect())
    }
}

fn table<T: SystemRow>(scope: &str, rows: &[T]) -> Result<Option<(&'static str, WriteRequest)>> {
    if rows.is_empty() {
        return Ok(None);
    }
    let (scope, schema) = (scope.to_owned(), T::schema());
    let request =
        WriteRequest { scope, schema, persist: PersistMode::Stored, batches: vec![T::batch(rows)?] };
    Ok(Some((T::TABLE, request)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn long_logs_are_cut_and_say_so() {
        let mut log = Log { errors: Capped::new(2), ..Log::default() };
        (0..5).for_each(|_| log.failure("job", "op", &tl_core::runtime("no")));
        let tables = log.tables("main", JobRow { id: "job".into(), ..JobRow::default() }).unwrap();
        let rows: Vec<_> = tables.iter().map(|(name, table)| (*name, table.batches[0].num_rows())).collect();
        assert_eq!(rows, [("jobs", 1), ("errors", 2), ("logs", 1)]);
    }

    #[test]
    fn long_messages_share_a_limit_and_short_ones_do_not() {
        let mut log = Log::default();
        for text in ["a", "b", "c"] {
            log.failure("job", "op", &Error::Call(text.repeat(30_000)));
        }
        (0..1000).for_each(|_| log.failure("job", "op", &Error::Call("short".repeat(200))));
        let kinds: Vec<_> = log.errors.rows.iter().map(|row| row.error_type.as_str()).collect();
        assert_eq!(kinds, [CALL, CALL, "Runtime"]);
        assert!(
            log.errors.rows[2].message.starts_with("failed assignment diagnostics exceed run limit: ccc")
        );
        assert_eq!(log.errors.left, 1000, "nothing is listed behind the note");
        let mut short = Log::default();
        (0..1000).for_each(|_| short.failure("job", "op", &Error::Call("short".repeat(200))));
        assert_eq!(short.errors.rows.len(), 1000);
    }
}
