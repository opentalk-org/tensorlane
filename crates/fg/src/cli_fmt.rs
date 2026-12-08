//! Formatting CLI replies, exit codes, and SQL query rows (`table`, `csv`, `json`).

use fg_model::record::JobState;
use fg_model::rpc::{GcReport, Reply, Rpc};
use fg_model::{Error, Result};
use serde::Serialize;

fn json(v: &impl Serialize) -> String {
    serde_json::to_string(v).expect("plain data serializes")
}

/// `fg wait` and `fg status` as JSON: the job (for `wait`), its state and its error.
#[derive(Serialize)]
struct Ended<'a> {
    #[serde(skip_serializing_if = "Option::is_none")]
    job: Option<String>,
    status: String,
    error: Option<&'a str>,
}

fn state(s: JobState) -> String {
    format!("{s:?}").to_lowercase()
}

/// `fg wait`'s exit code (docs/contract/cli.md).
pub(crate) fn exit_code(s: JobState) -> i32 {
    match s {
        JobState::Succeeded => 0,
        JobState::Failed | JobState::Cancelled => 1,
        JobState::Queued | JobState::Running => 2,
        JobState::Partial => 3,
    }
}

/// The reply as printed, and the exit code.
pub(crate) fn print(rpc: &Rpc, reply: &Reply) -> (String, i32) {
    match (rpc, reply) {
        (Rpc::Wait { job, .. }, Reply::State(s)) => {
            (json(&Ended { job: Some(job.to_string()), status: state(*s), error: None }), exit_code(*s))
        }
        (_, Reply::Status { state: s, error }) => {
            (json(&Ended { job: None, status: state(*s), error: error.as_deref() }), 0)
        }
        (_, Reply::State(s)) => (state(*s), 0),
        (_, Reply::Job(job)) => (job.to_string(), 0),
        (_, Reply::Token { id, secret }) => (json(&serde_json::json!({"id": id, "secret": secret})), 0),
        (_, Reply::Gc(r)) => (gc(r), 0),
        (_, Reply::Doctor(checks)) => {
            let line = |c: &fg_model::rpc::Check| {
                format!("{} {}: {}", ["FAIL", "ok"][c.ok as usize], c.name, c.detail)
            };
            let ok = checks.iter().all(|c| c.ok);
            (checks.iter().map(line).collect::<Vec<_>>().join("\n"), (!ok) as i32)
        }
        (_, Reply::Json(text) | Reply::Diagram(text)) => (text.clone(), 0),
        (_, Reply::Done) => (String::new(), 0),
        (_, other) => (format!("{other:?}"), 0),
    }
}

/// `FG_SQL_FORMAT` (`table`, `csv` or `json`; default `table`).
#[derive(Clone, Copy, PartialEq, Debug)]
pub(crate) enum Format {
    Table,
    Csv,
    Json,
}

impl Format {
    pub(crate) fn from_env(value: Option<&str>) -> Result<Format> {
        match value.unwrap_or("table") {
            "table" => Ok(Format::Table),
            "csv" => Ok(Format::Csv),
            "json" => Ok(Format::Json),
            other => Err(Error::Invalid(format!("FG_SQL_FORMAT={other:?}: use table, csv or json"))),
        }
    }
}

/// Query rows as text: JSON lines with null keys kept, CSV with a header, or aligned columns.
pub(crate) fn rows(format: Format, batches: &[fg_embed::RecordBatch]) -> Result<String> {
    let mut lines = vec![];
    let mut w = arrow_json::WriterBuilder::new()
        .with_explicit_nulls(true)
        .build::<_, arrow_json::writer::LineDelimited>(&mut lines);
    batches.iter().try_for_each(|b| w.write(b))?;
    w.finish()?;
    let text = String::from_utf8(lines).map_err(|e| Error::Failed(format!("rows: {e}")))?;
    if format == Format::Json {
        return Ok(text.trim_end().to_owned());
    }
    let names: Vec<String> = match batches.first() {
        Some(b) => b.schema().fields().iter().map(|f| f.name().clone()).collect(),
        None => return Ok(String::new()),
    };
    let cell = |v: &serde_json::Value| match v {
        serde_json::Value::Null => None,
        serde_json::Value::String(s) => Some(s.clone()),
        v => Some(v.to_string()),
    };
    let mut table = vec![names.clone()];
    for line in text.lines() {
        let row: serde_json::Map<String, serde_json::Value> =
            serde_json::from_str(line).map_err(|e| Error::Failed(format!("rows: {e}")))?;
        let null = if format == Format::Csv { "" } else { "NULL" };
        table.push(names.iter().map(|n| row.get(n).and_then(cell).unwrap_or_else(|| null.into())).collect());
    }
    Ok(match format {
        Format::Csv => table
            .iter()
            .map(|r| r.iter().map(|c| csv_cell(c)).collect::<Vec<_>>().join(","))
            .collect::<Vec<_>>()
            .join("\n"),
        _ => {
            let widths: Vec<usize> = (0..names.len())
                .map(|i| table.iter().map(|r| r[i].chars().count()).max().unwrap_or(0))
                .collect();
            let line = |r: &Vec<String>| {
                let cells = r.iter().zip(&widths).map(|(c, w)| format!("{c:<w$}"));
                cells.collect::<Vec<_>>().join("  ").trim_end().to_owned()
            };
            table.iter().map(line).collect::<Vec<_>>().join("\n")
        }
    })
}

fn csv_cell(c: &str) -> String {
    match c.contains([',', '"', '\n', '\r']) {
        true => format!("\"{}\"", c.replace('"', "\"\"")),
        false => c.to_owned(),
    }
}

fn gc(r: &GcReport) -> String {
    let mut out = format!(
        "collected {} jobs, forgot {}, removed {} versions ({} bytes), {} cache entries, {} blobs, \
         {} copies, {} workers",
        r.jobs_collected,
        r.jobs_forgotten,
        r.versions_removed,
        r.bytes_removed,
        r.cache_entries_removed,
        r.blobs_removed,
        r.copies_removed,
        r.workers_removed
    );
    for c in &r.columns_dropped {
        out += &format!("\ndropped column {c}");
    }
    out
}
