//! The client commands, generated from `rpc::TABLE`: each entry with a CLI name is a subcommand
//! (a two-word name nests, as `token create`), its help is the table's, and its arguments come
//! from `ARGS`. A parsed command becomes one `Rpc`; the reply prints as JSON or text.

use clap::{Arg, ArgAction, ArgMatches, Command};
use fg_model::ids::JobId;
use fg_model::record::JobState;
use fg_model::rpc::{GcReport, Reply, Rpc, StoreOptions, TABLE, TokenKind};
use fg_model::{Error, Result};

/// An argument of a client command.
#[derive(Clone, Copy)]
pub(crate) enum A {
    /// A required positional value.
    Pos(&'static str),
    /// An optional positional value.
    Maybe(&'static str),
    /// `--name VALUE`.
    Opt(&'static str),
    /// `--name`.
    Flag(&'static str),
}

/// The arguments of each CLI command of `TABLE`, by variant.
pub(crate) const ARGS: &[(&str, &[A])] = {
    use A::*;
    &[
        ("Wait", &[Pos("job"), Opt("timeout")]),
        ("Sql", &[Pos("query")]),
        ("Status", &[Pos("job")]),
        ("Cancel", &[Pos("job")]),
        ("Pin", &[Pos("job")]),
        ("Logs", &[Pos("job"), Opt("op"), Flag("follow")]),
        ("TokenCreate", &[Opt("org"), Flag("node"), Flag("owner"), Opt("hosts"), Opt("policy")]),
        ("TokenRevoke", &[Pos("id")]),
        ("SecretSet", &[Pos("name")]),
        ("SecretRm", &[Pos("name")]),
        (
            "StoreSet",
            &[
                Pos("target"),
                Opt("org"),
                Opt("role"),
                Opt("endpoint"),
                Opt("region"),
                Opt("access-key"),
                Flag("secret-key-stdin"),
                Flag("allow-http"),
                Flag("default"),
            ],
        ),
        ("StoreLs", &[Opt("org")]),
        ("StoreUnset", &[Pos("target"), Opt("org")]),
        ("ProjectRm", &[Pos("name")]),
        ("WorkerStop", &[Pos("name")]),
        ("Upgrade", &[Pos("version")]),
        ("Gc", &[Maybe("target")]),
        ("Progress", &[Pos("job")]),
        ("Retry", &[Pos("job"), Flag("only-errors"), Opt("workers"), Opt("filter")]),
        ("Doctor", &[]),
        ("CacheGc", &[]),
        ("WorkerScale", &[Pos("name"), Pos("count")]),
        ("ClusterRm", &[Pos("node")]),
        ("ClusterToken", &[]),
    ]
};

/// Location flags every client command takes.
fn located(c: Command) -> Command {
    let opt = |n: &'static str, env: &'static str| Arg::new(n).long(n).env(env).global(true);
    c.arg(opt("project", "FG_PROJECT"))
        .arg(opt("store", "FG_STORE").conflicts_with("cluster"))
        .arg(opt("cluster", "FG_CLUSTER"))
        .arg(Arg::new("json").long("json").action(ArgAction::SetTrue).global(true))
}

/// The client subcommands of `TABLE`, added to `root`.
pub(crate) fn commands(mut root: Command) -> Command {
    for info in TABLE {
        let (Some(cli), Some((_, args))) = (info.cli, ARGS.iter().find(|a| a.0 == info.variant)) else {
            continue;
        };
        let mut leaf = Command::new(cli.rsplit(' ').next().unwrap()).about(info.help);
        for a in *args {
            leaf = leaf.arg(match *a {
                A::Pos(n) => Arg::new(n).required(true),
                A::Maybe(n) => Arg::new(n),
                A::Opt(n) => Arg::new(n).long(n),
                A::Flag(n) => Arg::new(n).long(n).action(ArgAction::SetTrue),
            });
        }
        root = match cli.split_once(' ') {
            None => root.subcommand(located(leaf)),
            Some((group, _)) if root.find_subcommand(group).is_some() => {
                root.mut_subcommand(group, |g| g.subcommand(located(leaf)))
            }
            Some((group, _)) => {
                root.subcommand(Command::new(group).subcommand_required(true).subcommand(located(leaf)))
            }
        };
    }
    root
}

/// The variant of a parsed client command, and its own matches.
pub(crate) fn variant(m: &ArgMatches) -> Option<(&'static str, &ArgMatches)> {
    let (name, sub) = m.subcommand()?;
    let (path, leaf) = match sub.subcommand() {
        Some((leaf_name, leaf)) => (format!("{name} {leaf_name}"), leaf),
        None => (name.to_owned(), sub),
    };
    let info = TABLE.iter().find(|i| i.cli == Some(path.as_str()))?;
    Some((info.variant, leaf))
}

fn s(m: &ArgMatches, n: &str) -> Option<String> {
    m.get_one::<String>(n).cloned()
}

fn req(m: &ArgMatches, n: &str) -> Result<String> {
    s(m, n).ok_or_else(|| Error::Invalid(format!("missing {n}")))
}

fn flag(m: &ArgMatches, n: &str) -> bool {
    m.get_flag(n)
}

fn num<T: std::str::FromStr>(m: &ArgMatches, n: &str) -> Result<Option<T>> {
    let bad = |v: &str| Error::Invalid(format!("--{n} {v:?} is not a number"));
    s(m, n).map(|v| v.parse::<T>().map_err(|_| bad(&v))).transpose()
}

/// The request of a client command.
pub(crate) fn rpc(variant: &str, m: &ArgMatches) -> Result<Rpc> {
    let job = || req(m, "job")?.parse::<JobId>();
    Ok(match variant {
        "Wait" => Rpc::Wait { job: job()?, timeout_ms: num::<f64>(m, "timeout")?.map(|t| (t * 1e3) as u64) },
        "Sql" => Rpc::Sql { query: req(m, "query")?, params: "null".into(), ir: None },
        "Status" => Rpc::Status { job: job()? },
        "Cancel" => Rpc::Cancel { job: job()? },
        "Pin" => Rpc::Pin { job: job()? },
        "Progress" => Rpc::Progress { job: job()? },
        "Logs" => Rpc::Logs { job: job()?, op: s(m, "op"), follow: flag(m, "follow") },
        "TokenCreate" => {
            let kind = match (flag(m, "node"), flag(m, "owner")) {
                (false, false) => TokenKind::Client,
                (true, false) => TokenKind::Node,
                (false, true) => TokenKind::Owner,
                (true, true) => return Err(Error::Invalid("--node and --owner conflict".into())),
            };
            let hosts = s(m, "hosts").map(|h| h.split(',').map(str::to_owned).collect()).unwrap_or_default();
            Rpc::TokenCreate { kind, org: s(m, "org"), hosts, policy: s(m, "policy") }
        }
        "TokenRevoke" => Rpc::TokenRevoke { id: req(m, "id")? },
        "SecretSet" => Rpc::SecretSet { name: req(m, "name")? },
        "SecretRm" => Rpc::SecretRm { name: req(m, "name")? },
        "StoreSet" => {
            let opts = StoreOptions {
                endpoint: s(m, "endpoint"),
                region: s(m, "region"),
                access_key: s(m, "access-key"),
                allow_http: flag(m, "allow-http"),
                default: flag(m, "default"),
            };
            let target = s(m, "role").unwrap_or(req(m, "target")?);
            Rpc::StoreSet { target, org: s(m, "org"), opts }
        }
        "StoreLs" => Rpc::StoreLs { org: s(m, "org") },
        "StoreUnset" => Rpc::StoreUnset { target: req(m, "target")?, org: s(m, "org") },
        "ProjectRm" => Rpc::ProjectRm { project: req(m, "name")? },
        "WorkerStop" => Rpc::WorkerStop { name: req(m, "name")? },
        "Upgrade" => Rpc::Upgrade { version: req(m, "version")? },
        "Gc" => Rpc::Gc { target: s(m, "target") },
        "Retry" => Rpc::Retry {
            job: job()?,
            only_errors: flag(m, "only-errors"),
            workers: num(m, "workers")?,
            filter: s(m, "filter"),
        },
        "Doctor" => Rpc::Doctor,
        "CacheGc" => Rpc::CacheGc,
        "WorkerScale" => {
            let count = num(m, "count")?.ok_or_else(|| Error::Invalid("missing count".into()))?;
            Rpc::WorkerScale { name: req(m, "name")?, count }
        }
        "ClusterRm" => Rpc::ClusterRm { node: req(m, "node")? },
        "ClusterToken" => Rpc::ClusterToken,
        other => return Err(Error::Invalid(format!("{other} is not a CLI command"))),
    })
}

/// Whether the command reads a secret from stdin, sent as the request body.
pub(crate) fn reads_stdin(variant: &str, m: &ArgMatches) -> bool {
    variant == "SecretSet" || (variant == "StoreSet" && flag(m, "secret-key-stdin"))
}

/// A JSON string literal.
pub(crate) fn quote(s: &str) -> String {
    let mut out = String::from("\"");
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            c if (c as u32) < 0x20 => out.push_str(&format!("\\u{:04x}", c as u32)),
            c => out.push(c),
        }
    }
    out + "\""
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
            (format!("{{\"job\":\"{job}\",\"status\":\"{}\",\"error\":null}}", state(*s)), exit_code(*s))
        }
        (_, Reply::Status { state: s, error }) => {
            let error = error.as_deref().map_or("null".into(), quote);
            (format!("{{\"status\":\"{}\",\"error\":{error}}}", state(*s)), 0)
        }
        (_, Reply::State(s)) => (state(*s), 0),
        (_, Reply::Job(job)) => (job.to_string(), 0),
        (_, Reply::Token { id, secret }) => {
            (format!("{{\"id\":{},\"secret\":{}}}", quote(id), quote(secret)), 0)
        }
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

#[cfg(test)]
#[path = "tests/cli.rs"]
mod tests;
