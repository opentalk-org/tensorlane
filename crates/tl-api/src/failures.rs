//! How a run, a row or a request failed.
use crate::Operation;
use serde::{Deserialize, Serialize};
use tl_core::Error;
use tl_run::RunId;

/// A failed request, as every SDK reports it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Fault {
    /// `Error::code`.
    pub code: String,
    pub message: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retry_after_ms: Option<u64>,
    #[serde(flatten)]
    pub about: About,
}

/// What a failure is about, where that is known.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct About {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub table: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub column: Option<String>,
    /// The operation of the pipeline whose code failed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub operation: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run: Option<RunId>,
}

impl About {
    /// What a request names itself.
    pub fn request(operation: &Operation) -> Self {
        let mut about = Self::default();
        match operation {
            Operation::Edit(edit) => about.table = Some(format!("{}:{}", edit.path, edit.name)),
            Operation::Subscribe(request) => about.table = Some(request.table.clone()),
            Operation::Observe { run, .. } => about.run = run.clone(),
            Operation::CancelRun(run) => about.run = Some(run.clone()),
            Operation::Retry(retry) => about.run = retry.run.clone(),
            _ => {}
        }
        about
    }
}

impl Fault {
    pub fn new(error: &Error, about: About) -> Self {
        let message = match error {
            Error::PlanStale => "the inputs changed since the plan".into(),
            Error::VersionGone(_) => {
                let text = error.to_string();
                text.strip_prefix("VersionGone: ").map(str::to_owned).unwrap_or(text)
            }
            _ => error.to_string(),
        };
        let about = located(&message, about);
        let retry_after_ms = if let Error::RateLimited(ms) = error { Some(*ms) } else { None };
        Fault { code: error.code().into(), message, retry_after_ms, about }
    }
}

/// Diagnostics of source start with where they apply, such as
/// `flow.tlane:clips.score: expected a number`.
fn located(message: &str, mut about: About) -> About {
    let Some((site, _)) = message.split_once(": ") else { return about };
    let Some((file, name)) = site.split_once(".tlane:") else { return about };
    let word = |text: &str| !text.is_empty() && text.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_');
    let (table, column) = name.split_once('.').map_or((name, None), |(table, column)| (table, Some(column)));
    if file.contains([' ', ':']) || !word(table) || !column.is_none_or(word) {
        return about;
    }
    about.table = Some(format!("{file}.tlane:{table}"));
    about.column = column.map(str::to_owned);
    about
}

/// Summary of a terminal run on a failed ref. Its ID can be passed to
/// Observe for the full diagnostic. Its commit is never a successful snapshot.
#[derive(Debug, Serialize, Deserialize)]
pub struct FailureEntry {
    pub run_id: RunId,
    pub status: String,
    pub created_at: u64,
    pub git_sha: String,
    pub run_message: String,
    pub retry_of: Option<RunId>,
    pub error: Option<String>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct FailurePage {
    pub branch: String,
    pub latest: Option<FailureEntry>,
    pub entries: Vec<FailureEntry>,
    pub next: Option<(RunId, String)>,
}

/// A failed assignment with each retained row diagnostic, or a single
/// diagnostic without a row identity when row-level recovery was unavailable.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Failure {
    /// Arrival order of the failed assignment within its run, across operations.
    pub sequence: u64,
    pub call: Option<String>,
    pub worker: Option<String>,
    pub attempts: Option<u64>,
    pub error_type: Option<String>,
    pub rows: Vec<(Option<String>, String)>,
}

#[test]
fn a_fault_names_the_table_and_column_its_message_starts_with() {
    let of = |message: &str| Fault::new(&tl_core::invalid(message), About::default()).about;
    let clips = Some("a/flow.tlane:clips".to_owned());
    assert_eq!(of("a/flow.tlane:clips: unknown type"), About { table: clips.clone(), ..About::default() });
    let column = About { table: clips, column: Some("score".into()), ..About::default() };
    assert_eq!(of("a/flow.tlane:clips.score: expected a number"), column);
    for unlocated in
        ["no table: flow.tlane:clips", "see flow.tlane:clips: it moved", "flow.tlane:$1.x: y", "flow.tlane"]
    {
        assert_eq!(of(unlocated), About::default(), "{unlocated}");
    }
    let known = About { run: Some("r".to_owned()), ..About::default() };
    let stale = Fault::new(&Error::PlanStale, known.clone());
    assert_eq!((stale.code.as_str(), stale.about), ("PlanStale", known));
}
