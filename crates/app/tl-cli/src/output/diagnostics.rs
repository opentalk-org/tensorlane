//! Keep row identifiers with their own diagnostic when aggregating a run.
//! A non-isolated failure has no known row identifier.
use std::borrow::Cow;
use tl_api::RunInfo;
use tl_core::Map;

#[derive(clap::Args, Default)]
pub struct Detail {
    #[arg(long)]
    pub(crate) workers: bool,
    #[arg(long)]
    pub(crate) errors: bool,
    /// Group recorded failures by a diagnostic column.
    #[arg(long, value_parser = ["op", "message", "call", "worker", "attempts", "error_type", "_id", "job", "traceback"])]
    pub(crate) group_by: Option<String>,
}

#[derive(serde::Serialize)]
pub(crate) struct Row<'a> {
    job: &'a str,
    pub op: Option<&'a str>,
    call: Option<&'a str>,
    worker: Option<&'a str>,
    attempts: Option<u64>,
    error_type: Option<&'a str>,
    pub message: Cow<'a, str>,
    /// A worker's call sites, one per line, as in the `errors` table.
    traceback: Option<Cow<'a, str>>,
    #[serde(rename = "_id")]
    pub id: Option<&'a str>,
}

impl Detail {
    /// What a person who watches a run wants to see besides.
    pub(crate) fn watched(&mut self) {
        self.workers = true;
        self.group_by.get_or_insert_with(|| "op".into());
    }

    pub(crate) fn failures<'a>(&self, info: &'a RunInfo) -> Vec<Row<'a>> {
        let mut rows = Vec::new();
        if self.errors || self.group_by.is_some() {
            let job = &info.progress.run;
            let mut assignments: Vec<_> =
                info.failures.iter().flat_map(|(op, list)| list.iter().map(move |a| (op, a))).collect();
            assignments.sort_by_key(|(_, a)| a.sequence);
            for (op, assignment) in assignments {
                for (id, message) in &assignment.rows {
                    let (message, traceback) = tl_core::traceback(message);
                    rows.push(Row {
                        job,
                        op: Some(op),
                        call: assignment.call.as_deref(),
                        worker: assignment.worker.as_deref(),
                        attempts: assignment.attempts,
                        error_type: assignment.error_type.as_deref(),
                        message: Cow::Borrowed(message),
                        traceback: traceback.map(Cow::Borrowed),
                        id: id.as_deref(),
                    });
                }
            }
            if rows.is_empty()
                && let Some(error) = &info.error
            {
                let text = error.to_string();
                let (message, traceback) = tl_core::traceback(&text);
                rows.push(Row {
                    job,
                    op: info.failed_node.as_deref(),
                    call: None,
                    worker: None,
                    attempts: None,
                    error_type: Some(error.code()),
                    message: Cow::Owned(message.to_owned()),
                    traceback: traceback.map(|t| Cow::Owned(t.to_owned())),
                    id: None,
                });
            }
        }
        rows
    }

    pub(crate) fn groups(&self, rows: &[Row<'_>]) -> Option<Map<String, u64>> {
        let column = self.group_by.as_deref()?;
        let mut groups = Map::new();
        for row in rows {
            let attempts = row.attempts.map(|a| a.to_string());
            let value = match column {
                "op" => row.op,
                "worker" => row.worker,
                "call" => row.call,
                "attempts" => attempts.as_deref(),
                "error_type" => row.error_type,
                "_id" => row.id,
                "message" => Some(row.message.as_ref()),
                "job" => Some(row.job),
                "traceback" => row.traceback.as_deref(),
                _ => unreachable!("clap validates the grouping"),
            };
            *groups.entry(value.unwrap_or("(unknown)").to_owned()).or_default() += 1;
        }
        Some(groups)
    }
}
