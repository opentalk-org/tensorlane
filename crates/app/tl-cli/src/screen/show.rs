//! `tl ui show`: what to open in a tab.
use std::path::{Path, PathBuf};

use clap::Args;
use serde_json::{Map, Value, json};
use tl_core::{Result, invalid};

use super::Who;
use crate::files;

/// What a window takes in one request.
const MAX_PAGE: u64 = 4 << 20;

const PAGES: [&str; 12] = [
    "graph", "app", "apps", "views", "view", "sql", "changes", "plan", "history", "fleet", "storage",
    "projects",
];
/// Pages that can open at a target.
const TARGETED: [&str; 4] = ["graph", "changes", "plan", "storage"];
/// Pages that replace the pipeline, and with it the drawer below it.
const WITHOUT_DRAWER: [&str; 6] = ["changes", "plan", "history", "fleet", "storage", "projects"];
const DRAWERS: [&str; 4] = ["info", "logs", "errors", "calls"];

#[derive(Args, Default)]
#[command(group = clap::ArgGroup::new("page").args(PAGES))]
#[command(group = clap::ArgGroup::new("drawer").args(DRAWERS))]
pub struct Show {
    /// A table (`file.tlane:name`), its column (`….cer`), an operation, a
    /// source file with optional lines (`ops/audio.py:115-140`) or an HTML page.
    #[arg(value_name = "TARGET")]
    target: Option<String>,
    /// Filter the table's rows with a SQL condition.
    #[arg(long = "where", value_name = "SQL", requires = "target")]
    condition: Option<String>,
    /// Sort the table's rows by a column.
    #[arg(long, value_name = "COLUMN", requires = "target")]
    sort: Option<String>,
    /// Sort from the largest value.
    #[arg(long, requires = "sort")]
    desc: bool,
    /// Open one row of the table by its `_id` or `_pos`.
    #[arg(long, value_name = "ID", requires = "target", conflicts_with_all = ["condition", "sort"])]
    row: Option<String>,
    /// Trace where the opened row came from.
    #[arg(long, requires = "row")]
    trace: bool,
    /// Show the target, one file's pipeline or the whole pipeline in the graph.
    #[arg(long)]
    graph: bool,
    /// Open an app of `tl.toml`, starting it if it is not running.
    #[arg(long, value_name = "NAME", conflicts_with_all = ["target", "run"])]
    app: Option<String>,
    /// The apps of `tl.toml`.
    #[arg(long)]
    apps: bool,
    /// The project's own pages.
    #[arg(long)]
    views: bool,
    /// Open one of the project's own pages (`views/<name>.html`).
    #[arg(long, value_name = "PATH", conflicts_with = "target")]
    view: Option<String>,
    /// Open a query tab and run this query, on `--run` if given.
    #[arg(long, value_name = "QUERY", conflicts_with = "target")]
    sql: Option<String>,
    /// Compare two runs: run, commit or branch names, `latest` or `local`.
    /// Give a target before this flag: up to two values after it name runs.
    #[arg(long, num_args = 0..=2, value_names = ["BEFORE", "AFTER"], conflicts_with = "run")]
    changes: Option<Vec<String>>,
    /// What a run of the target, or of the whole pipeline, would do.
    #[arg(long)]
    plan: bool,
    /// With --changes or --plan: the diffs of all changed files in one page.
    #[arg(long)]
    all_files: bool,
    /// With --changes or --plan: show a list or the graph.
    #[arg(long, value_parser = ["list", "graph"])]
    layout: Option<String>,
    /// With --plan: choose Try, which recomputes the first rows into `try/<branch>`.
    #[arg(long = "try", conflicts_with = "watch")]
    try_rows: bool,
    /// With --plan: choose Watch, which runs whenever inputs or code change.
    #[arg(long)]
    watch: bool,
    /// The run to show: a run or commit ID, `latest` or `local`.
    #[arg(long, value_name = "ID")]
    run: Option<String>,
    /// The run history.
    #[arg(long)]
    history: bool,
    /// Workers and their load.
    #[arg(long)]
    fleet: bool,
    /// Stored data and what can be freed; a target names a table or `unused`.
    #[arg(long)]
    storage: bool,
    /// The list of projects.
    #[arg(long)]
    projects: bool,
    /// Open the drawer below the pipeline at the run's details.
    #[arg(long)]
    info: bool,
    /// Open the drawer at the run's logs.
    #[arg(long)]
    logs: bool,
    /// Open the drawer at the run's errors.
    #[arg(long)]
    errors: bool,
    /// Open the drawer at the run's calls.
    #[arg(long)]
    calls: bool,
    /// With --history, --logs, --errors or --calls: only entries with this text.
    #[arg(long, value_name = "TEXT")]
    filter: Option<String>,
    /// With --logs, --errors or --calls: only this operation.
    #[arg(long, value_name = "NAME")]
    op: Option<String>,
    /// With --logs: only this output stream.
    #[arg(long, value_parser = ["stdout", "stderr", "all"])]
    stream: Option<String>,
    /// The project, as `tl ui --scan` names it. Default: the working directory's, else the tab's.
    #[arg(long, value_name = "NAME")]
    pub(super) project: Option<String>,
    #[command(flatten)]
    pub(super) who: Who,
    /// This tab instead of the one used last. IDs come from `tl ui tabs`.
    #[arg(long, value_name = "ID", conflicts_with_all = ["person", "all"])]
    pub(super) tab: Option<String>,
}

impl Show {
    /// The page named by a flag; without one the target says which.
    fn page(&self) -> Option<&'static str> {
        let given = [
            self.graph,
            self.app.is_some(),
            self.apps,
            self.views,
            self.view.is_some(),
            self.sql.is_some(),
            self.changes.is_some(),
            self.plan,
            self.history,
            self.fleet,
            self.storage,
            self.projects,
        ];
        PAGES.into_iter().zip(given).find_map(|(page, on)| on.then_some(page))
    }

    /// The tab of the drawer below the pipeline.
    fn drawer(&self) -> Option<&'static str> {
        let given = [self.info, self.logs, self.errors, self.calls];
        DRAWERS.into_iter().zip(given).find_map(|(drawer, on)| on.then_some(drawer))
    }

    /// The HTML file the target names, unless a flag names the page.
    fn html_file(&self) -> Option<&Path> {
        let path = self.target.as_deref().map(Path::new).filter(|_| self.page().is_none())?;
        let kind = path.extension()?;
        (kind.eq_ignore_ascii_case("html") || kind.eq_ignore_ascii_case("htm")).then_some(path)
    }

    /// Reject flags that say nothing about what is shown.
    fn check(&self, branch: Option<&str>) -> Result<()> {
        let (page, drawer) = (self.page(), self.drawer());
        let fail = |why: &str| Err(invalid(why));
        // --desc and --trace come only with --sort and --row.
        let rows = self.condition.is_some() || self.sort.is_some() || self.row.is_some();
        if rows && self.html_file().is_some() {
            return fail("an HTML page has no rows: omit --where, --sort and --row");
        }
        if let Some(page) = page {
            if rows {
                return Err(invalid(format!("--{page} has no rows: omit --where, --sort and --row")));
            }
            if self.target.is_some() && !TARGETED.contains(&page) {
                return Err(invalid(format!("--{page} takes no target")));
            }
            if let Some(drawer) = drawer.filter(|_| WITHOUT_DRAWER.contains(&page)) {
                return Err(invalid(format!(
                    "--{drawer} opens below the pipeline, which --{page} does not show: use one of them"
                )));
            }
        }
        if page == Some("projects") && (self.run.is_some() || branch.is_some()) {
            return fail("--projects lists every project: omit --run and --branch");
        }
        let (plan, changes) = (page == Some("plan"), page == Some("changes"));
        let compares = plan || changes;
        let entries = matches!(drawer, Some("logs" | "errors" | "calls"));
        if self.all_files && !compares {
            return fail("--all-files needs --changes or --plan");
        }
        // The target of a plan says what to run, that of a comparison what to show.
        if self.all_files && changes && self.target.is_some() {
            return fail("--changes --all-files shows every changed file: omit the target");
        }
        if self.layout.is_some() && !compares {
            return fail("--layout needs --changes or --plan");
        }
        if (self.try_rows || self.watch) && !plan {
            return fail("--try and --watch need --plan");
        }
        if self.filter.is_some() && !entries && page != Some("history") {
            return fail("--filter needs --history, --logs, --errors or --calls; filter rows with --where");
        }
        if self.op.is_some() && !entries {
            return fail("--op needs --logs, --errors or --calls");
        }
        if self.stream.is_some() && drawer != Some("logs") {
            return fail("--stream needs --logs");
        }
        let named = [&self.target, &self.run, &self.project].into_iter().any(Option::is_some);
        if page.is_none() && drawer.is_none() && !named && branch.is_none() {
            return fail("name something to show: a table, a file, an HTML page, or a flag such as --errors");
        }
        Ok(())
    }

    /// What the tab is asked to open. The tab resolves names: it knows the
    /// tables and operations of the run it shows.
    pub(super) fn request(&self, branch: Option<&str>) -> Result<Map<String, Value>> {
        self.check(branch)?;
        let mut ask = Map::from_iter([("kind".to_owned(), json!("show"))]);
        let mut add = |key: &str, value: Option<Value>| {
            if let Some(value) = value {
                ask.insert(key.to_owned(), value);
            }
        };
        let text = |value: &Option<String>| value.as_ref().map(|v| json!(v));
        let flag = |on: bool| on.then_some(json!(true));
        add("page", self.page().map(|p| json!(p)));
        add("drawer", self.drawer().map(|d| json!(d)));
        add("target", text(&self.target));
        add("where", text(&self.condition));
        add("sort", text(&self.sort));
        add("desc", flag(self.desc));
        add("row", text(&self.row));
        add("trace", flag(self.trace));
        add("app", text(&self.app));
        add("view", text(&self.view));
        add("sql", text(&self.sql));
        add("run", text(&self.run));
        add("branch", branch.map(|b| json!(b)));
        add("changes", self.changes.as_ref().map(|runs| json!(runs)));
        add("all_files", flag(self.all_files));
        add("layout", text(&self.layout));
        let mode = [("try", self.try_rows), ("watch", self.watch)];
        add("plan_mode", mode.into_iter().find_map(|(mode, on)| on.then_some(json!(mode))));
        add("filter", text(&self.filter));
        add("op", text(&self.op));
        // The logs name both streams together this way.
        let stream = |name| if name == "all" { "stdout+stderr" } else { name };
        add("stream", self.stream.as_deref().map(|name| json!(stream(name))));
        Ok(ask)
    }

    /// The project root the command is about and the target as that project
    /// names it: a file on disk may be given from any directory.
    pub(super) fn place(&self, dir: &Path) -> (Option<PathBuf>, Option<String>) {
        // A Git root above its projects is none of them.
        let root = |dir: &Path| tl_repo::project_root(dir).ok().filter(|r| r.join("tl.toml").is_file());
        let Some(target) = &self.target else { return (root(dir), None) };
        let (path, rest) = target.split_at(target.find(':').unwrap_or(target.len()));
        let file = dir.join(path).canonicalize().ok().filter(|file| file.is_file());
        let inside = file.and_then(|file| {
            let root = root(file.parent()?)?;
            let name = format!("{}{rest}", file.strip_prefix(&root).ok()?.to_str()?);
            Some((root, name))
        });
        match inside {
            Some((root, name)) => (Some(root), Some(name)),
            None => (root(dir), Some(target.clone())),
        }
    }

    /// The contents of an HTML target, which the tab cannot read itself.
    pub(super) fn html(&self) -> Result<Option<(String, String)>> {
        let Some(path) = self.html_file() else { return Ok(None) };
        let unread = |why: String| invalid(format!("cannot read {}: {why}", path.display()));
        let bytes = files::read(path, MAX_PAGE).map_err(|error| unread(error.to_string()))?;
        let text = String::from_utf8(bytes).map_err(|_| unread("expected UTF-8".into()))?;
        let title = path.file_name().map(|n| n.to_string_lossy().into_owned()).unwrap_or_default();
        Ok(Some((title, text)))
    }
}
