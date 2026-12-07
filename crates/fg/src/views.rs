//! The read commands that are SQL views (cli.md "Required control surface"): `fg top`, `nodes`,
//! `leases`, `errors` and `graph`. Each is a fixed query over the system tables, sent as `fg sql`
//! sends one and printed as aligned columns, or with `--json` (always for `fg graph`) as one JSON array.
//! A job argument defaults to the latest job. `fg top` on a terminal prints again every 2 s.

use clap::{Arg, ArgMatches, Command};
use fg_model::ids::JobId;
use fg_model::{Error, Result};

/// `(parent, command, about, takes a job)`.
pub(crate) const VIEWS: &[(&str, &str, &str, bool)] = &[
    ("cluster", "top", "Show workers by state and each running job's progress", true),
    ("cluster", "nodes", "Show the nodes: health, resources and version", false),
    ("job", "errors", "Summarize a job's recorded failures", true),
    ("job", "graph", "Show what each step of a job read, wrote and waited for", true),
];

/// `root` with the view commands attached under `cluster` / `job`; `located` adds location flags.
pub(crate) fn commands(mut root: Command, located: impl Fn(Command) -> Command) -> Command {
    for (parent, name, about, job) in VIEWS {
        let mut c = Command::new(*name).about(*about);
        if *job {
            c = c.arg(Arg::new("job").help("Job ID (defaults to latest job)"));
        }
        if *name == "errors" {
            c = c.arg(
                Arg::new("group-by")
                    .long("group-by")
                    .value_parser(["exception", "dataset"])
                    .help("Group errors by exception type or dataset"),
            );
            c = c.arg(
                Arg::new("limit")
                    .long("limit")
                    .value_parser(clap::value_parser!(u64))
                    .help("Maximum number of rows to display"),
            );
        }
        let sub = located(c);
        root = root.mut_subcommand(*parent, |p| p.subcommand(sub));
    }
    root
}

/// The view a parsed command names: its query and its own matches.
pub(crate) fn matched(m: &ArgMatches) -> Option<Result<(&'static str, String, &ArgMatches)>> {
    let (parent, sub) = m.subcommand()?;
    let (name, leaf) = sub.subcommand()?;
    let (_, name, ..) = VIEWS.iter().find(|v| v.0 == parent && v.1 == name)?;
    Some(query(name, leaf).map(|q| (*name, q, leaf)))
}

/// The SQL of view `name`.
pub(crate) fn query(name: &str, m: &ArgMatches) -> Result<String> {
    let job = match m.try_get_one::<String>("job").ok().flatten() {
        Some(j) => format!("'{}'", j.parse::<JobId>()?),
        None => "(SELECT id FROM fg.jobs ORDER BY submitted DESC LIMIT 1)".into(),
    };
    let limit = m.try_get_one::<u64>("limit").ok().flatten().map_or(String::new(), |n| format!(" LIMIT {n}"));
    Ok(match name {
        "top" => "SELECT status, count(*) AS workers, count(DISTINCT host) AS hosts FROM fg.workers \
                  WHERE alive GROUP BY status ORDER BY status"
            .into(),
        "nodes" => {
            "SELECT id, host, alive, cpu, gpu, memory, budget, version, started, labels FROM fg.nodes \
                    ORDER BY id"
                .into()
        }
        "errors" => match m.get_one::<String>("group-by").map(String::as_str) {
            Some("exception") => format!(
                "SELECT error_type AS exception, count(*) AS count, min(message) AS example FROM fg.errors \
                 WHERE job = {job} GROUP BY error_type ORDER BY count DESC, exception{limit}"
            ),
            Some(_) => format!(
                "SELECT d.table_name AS dataset, count(*) AS count FROM fg.errors e JOIN \
                 (SELECT DISTINCT r.table_name, o.name FROM fg.recipes r JOIN fg.ops o ON o.op_key = r.op_key) d \
                 ON d.name = e.op WHERE e.job = {job} GROUP BY d.table_name ORDER BY count DESC, dataset{limit}"
            ),
            None => format!(
                "SELECT op, error_type, message, _id, time FROM fg.errors WHERE job = {job} ORDER BY time{limit}"
            ),
        },
        "graph" => format!(
            "SELECT upstream, downstream, op, rows_in, queued, \"read\", starved_s, saturated_s, blocked_s \
             FROM fg.edges WHERE job = {job} ORDER BY upstream, downstream"
        ),
        other => return Err(Error::Invalid(format!("no view {other:?}"))),
    })
}

/// JSON lines (`cli::rows` with `Format::Json`) as one JSON array.
pub(crate) fn array(lines: &str) -> String {
    format!("[{}]", lines.lines().filter(|l| !l.is_empty()).collect::<Vec<_>>().join(","))
}

/// A view command (views.rs): its query's rows; `fg top` on a terminal again every 2 s.
pub(crate) async fn run((name, query, leaf): (&str, String, &ArgMatches)) -> Result<i32> {
    use std::io::IsTerminal;
    let json = leaf.get_flag("json") || name == "graph";
    let conn = crate::connect_readonly(leaf, false).await?;
    loop {
        let rpc = fg_model::rpc::Rpc::Sql { query: query.clone(), params: "null".into(), ir: None };
        let (_, rows) = conn.rpc(rpc, vec![]).await?;
        match json {
            true => println!("{}", array(&crate::cli::rows(crate::cli::Format::Json, &rows)?)),
            false => println!("{}", crate::cli::rows(crate::cli::Format::Table, &rows)?),
        }
        if name != "top" || json || !std::io::stdout().is_terminal() {
            return Ok(0);
        }
        tokio::time::sleep(std::time::Duration::from_secs(2)).await;
    }
}
