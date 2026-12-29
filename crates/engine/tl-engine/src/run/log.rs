//! What a run tells about itself in the system tables `jobs`, `calls`, `errors` and `logs`.
use tl_core::{Error, Result};
use tl_graph::{OpNode, PersistMode};
use tl_tables::WriteRequest;

use super::units::UnitRun;
use crate::engine::now_ms;
use crate::sql::{CallRow, ErrorRow, JobRow, LogRow, RowIds, SystemRow, Time, call_id};

/// Failed rows of a run that are listed by themselves. A failing call usually fails the same way everywhere.
const MAX_ERRORS: usize = 10_000;
/// Units and printed lines of a run that are listed. All of them are in memory until the run ends.
const MAX_CALLS: usize = 100_000;
const MAX_LINES: usize = 100_000;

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
}

pub(crate) struct Log {
    calls: Capped<CallRow>,
    errors: Capped<ErrorRow>,
    lines: Capped<LogRow>,
}

impl Default for Log {
    fn default() -> Self {
        Self { calls: Capped::new(MAX_CALLS), errors: Capped::new(MAX_ERRORS), lines: Capped::new(MAX_LINES) }
    }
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
    /// Note the units of a stage. `ids` names the rows that its calls got.
    pub fn stage(
        &mut self,
        job: &str,
        name: &str,
        op: &OpNode,
        runs: &[UnitRun],
        ids: Option<&RowIds>,
    ) -> Result<()> {
        for run in runs {
            let id = call_id(job, &op.id.0, run.partition);
            let (status, rows_out) = match &run.outcome {
                Ok(receipt) if receipt.details.failures.is_empty() => ("succeeded", Some(receipt.rows)),
                Ok(receipt) => ("partial", Some(receipt.rows)),
                Err(_) => ("failed", None),
            };
            // Executors do not measure the rest.
            self.calls.push(|| CallRow {
                id: id.clone(),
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
                ..CallRow::default()
            });
            let of_call = |row| ErrorRow { call: Some(id.clone()), attempts: u64::from(run.attempt), ..row };
            match &run.outcome {
                Err(error) => {
                    self.errors.push(|| of_call(error_row(job, name, error.code(), &error.to_string())))
                }
                Ok(receipt) => {
                    let failures = &receipt.details.failures;
                    let room = failures.len().min(self.errors.limit - self.errors.rows.len());
                    let rows: Vec<_> = failures[..room].iter().map(|(row, _)| *row).collect();
                    let mut names = ids.map(|ids| ids.names(&rows)).transpose()?.into_iter().flatten();
                    for (_, text) in failures {
                        self.errors.push(|| ErrorRow {
                            _id: names.next(),
                            ..of_call(error_row(job, name, "Call", text))
                        });
                    }
                }
            }
            for line in run.outcome.iter().flat_map(|receipt| &receipt.details.logs) {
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
        Ok(())
    }

    /// Note a failure that belongs to no unit.
    pub fn failure(&mut self, job: &str, name: &str, error: &Error) {
        self.errors.push(|| error_row(job, name, error.code(), &error.to_string()));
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
}
