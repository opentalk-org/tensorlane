//! What a run wrote about itself, read back from its commit without a query.
use arrow_array::cast::AsArray;
use arrow_array::types::{Int64Type, TimestampMicrosecondType};
use arrow_array::{Array, RecordBatch};
use futures_util::TryStreamExt;
use tl_core::{Map, Result, invalid, runtime};
use tl_run::RunId;
use tl_types::{Commit, TargetKey};

use super::schema::{CallRow, ErrorRow, JobRow, SystemRow, schema};
use crate::engine::LocalEngine;
use crate::rows::scan;

/// The row of `jobs` of one run.
#[derive(Clone, Debug, Default)]
pub(crate) struct JobRecord {
    pub id: RunId,
    /// Names of its targets, separated by commas.
    pub name: String,
    pub status: String,
    pub submitted_s: u64,
    pub parent_job: Option<RunId>,
    pub git_sha: Option<String>,
    pub run_message: Option<String>,
    pub targets: Vec<TargetKey>,
    pub options: Map<String, String>,
}

/// One row of `errors`.
pub(crate) struct ErrorRecord {
    pub op: String,
    pub call: Option<String>,
    pub attempts: u64,
    pub error_type: String,
    pub message: String,
    /// The failed row, or `None` for a failure of a whole call.
    pub row: Option<String>,
}

/// Units that one worker ran, and the rows that they made.
#[derive(Clone, Copy, Default)]
pub(crate) struct Work {
    pub calls: u64,
    pub rows: u64,
}

struct Cells<'a>(&'a RecordBatch);

impl Cells<'_> {
    fn text(&self, column: usize, row: usize) -> Option<String> {
        let column = self.0.column(column);
        if column.is_null(row) {
            return None;
        }
        let text = column.as_string_opt::<i32>().map(|column| column.value(row).to_owned());
        text.or_else(|| column.as_string_view_opt().map(|column| column.value(row).to_owned()))
    }

    fn number(&self, column: usize, row: usize) -> Option<u64> {
        let column = self.0.column(column);
        if column.is_null(row) {
            return None;
        }
        let numbers = column.as_primitive_opt::<Int64Type>().map(|column| column.value(row));
        let times = || column.as_primitive_opt::<TimestampMicrosecondType>().map(|column| column.value(row));
        numbers.or_else(times).and_then(|value| u64::try_from(value).ok())
    }
}

impl LocalEngine {
    /// Give `columns` of each row of a table of the run behind `commit` to `each`, until that returns `false`.
    async fn recorded(
        &self,
        commit: &Commit,
        table: &str,
        columns: &[&str],
        mut each: impl FnMut(&Cells<'_>, usize) -> bool + Send,
    ) -> Result<()> {
        let Some(root) = commit.sys_tables.get(table) else { return Ok(()) };
        let fields = schema(table).unwrap_or_default();
        let place = |name: &&str| {
            let place = fields.iter().position(|field| field.name == *name);
            place.ok_or_else(|| invalid(format!("the table {table} of a run has no column {name}")))
        };
        let places = columns.iter().map(place).collect::<Result<Vec<_>>>()?;
        let mut pages = scan(&self.tables_of(commit), root, &fields, Some(places)).await?;
        while let Some(page) = pages.try_next().await? {
            for row in 0..page.num_rows() {
                if !each(&Cells(&page), row) {
                    return Ok(());
                }
            }
        }
        Ok(())
    }

    /// The run that made a commit, or `None` if the commit does not describe one, as after an edit.
    pub(crate) async fn job_record(&self, commit: &Commit) -> Result<Option<JobRecord>> {
        let columns = [
            "id",
            "name",
            "status",
            "submitted",
            "parent_job",
            "git_sha",
            "run_message",
            "targets",
            "options",
        ];
        let (mut found, mut asked) = (None, (String::new(), String::new()));
        self.recorded(commit, JobRow::TABLE, &columns, |cells, row| {
            asked = (cells.text(7, row).unwrap_or_default(), cells.text(8, row).unwrap_or_default());
            found = Some(JobRecord {
                id: cells.text(0, row).unwrap_or_default(),
                name: cells.text(1, row).unwrap_or_default(),
                status: cells.text(2, row).unwrap_or_default(),
                submitted_s: cells.number(3, row).unwrap_or_default() / 1_000_000,
                parent_job: cells.text(4, row),
                git_sha: cells.text(5, row),
                run_message: cells.text(6, row),
                ..JobRecord::default()
            });
            false
        })
        .await?;
        if let Some(job) = &mut found {
            job.targets = serde_json::from_str(&asked.0).map_err(runtime)?;
            job.options = serde_json::from_str(&asked.1).map_err(runtime)?;
        }
        Ok(found)
    }

    /// What each worker did for the run behind a commit.
    pub(crate) async fn work_records(&self, commit: &Commit) -> Result<Map<String, Work>> {
        let mut found = Map::<String, Work>::new();
        self.recorded(commit, CallRow::TABLE, &["worker", "rows_out"], |cells, row| {
            let work = found.entry(cells.text(0, row).unwrap_or_default()).or_default();
            work.calls += 1;
            work.rows += cells.number(1, row).unwrap_or_default();
            true
        })
        .await?;
        Ok(found)
    }

    /// The first reason that a run gives for its failure.
    pub(crate) async fn first_error(&self, commit: &Commit) -> Result<Option<String>> {
        let mut found = None;
        self.recorded(commit, ErrorRow::TABLE, &["message"], |cells, row| {
            found = cells.text(0, row);
            false
        })
        .await?;
        Ok(found)
    }

    /// The first `limit` failures of the run behind a commit.
    pub(crate) async fn error_records(&self, commit: &Commit, limit: usize) -> Result<Vec<ErrorRecord>> {
        let columns = ["op", "call", "attempts", "error_type", "message", "_id"];
        let mut found = Vec::new();
        self.recorded(commit, ErrorRow::TABLE, &columns, |cells, row| {
            found.push(ErrorRecord {
                op: cells.text(0, row).unwrap_or_default(),
                call: cells.text(1, row),
                attempts: cells.number(2, row).unwrap_or_default(),
                error_type: cells.text(3, row).unwrap_or_default(),
                message: cells.text(4, row).unwrap_or_default(),
                row: cells.text(5, row),
            });
            found.len() < limit
        })
        .await?;
        Ok(found)
    }
}
