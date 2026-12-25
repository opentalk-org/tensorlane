//! Extended CLI command and flag definitions for outer-boundary features:
//! schema introspection, table changefeeds, continuous runs, and scoped apps.
use clap::{Args, Subcommand};

#[derive(Args)]
pub struct SchemaArgs {
    /// Inspect a specific immutable commit instead of the branch head.
    #[arg(long)]
    pub commit: Option<String>,
}

#[derive(Args)]
pub struct WatchArgs {
    /// Table target to watch (`file.tlane:table`).
    pub target: String,
    /// Resume streaming deltas after this immutable commit.
    #[arg(long)]
    pub since: Option<String>,
    /// Output encoding for changefeed deltas.
    #[arg(long, value_parser = ["ndjson", "arrow"], default_value = "ndjson")]
    pub format: String,
}

#[derive(Args)]
pub struct RunFlags {
    #[arg(short = 'm', long)]
    pub message: Option<String>,
    #[arg(long)]
    pub plan: Option<String>,
    #[arg(long)]
    pub detach: bool,
    /// Recompute the first ROWS rows of the target into a throwaway branch
    /// (`try/<branch>`, or a `try/` `--branch`), seeded from the branch head.
    #[arg(long = "try", value_name = "ROWS", conflicts_with_all = ["from", "cache", "plan", "continuous"])]
    pub try_rows: Option<std::num::NonZeroU64>,
    /// Keep running incrementally whenever upstream external tables advance.
    #[arg(long, conflicts_with_all = ["plan", "detach", "try_rows"])]
    pub continuous: bool,
    /// Coalescing debounce window for `--continuous` (milliseconds or duration like `500ms`, `2s`).
    #[arg(long, value_parser = debounce_ms, value_name = "MS", requires = "continuous")]
    pub debounce: Option<u64>,
}

#[derive(Args)]
pub struct AppArgs {
    #[command(subcommand)]
    pub action: AppCommand,
}

#[derive(Subcommand)]
pub enum AppCommand {
    /// List `[app.*]` entries declared in `tl.toml`.
    List,
    /// Launch a declared `[app.<name>]` service locally.
    Run {
        /// App name declared under `[app.<name>]` in `tl.toml`.
        name: String,
        /// Address the app should listen on (`TL_APP_HOST` / `HOST`); `0.0.0.0` admits other machines.
        #[arg(long, default_value = "127.0.0.1")]
        host: std::net::IpAddr,
        /// The app listens on the port after this one (`TL_APP_PORT` / `PORT`).
        #[arg(long)]
        port: Option<u16>,
        /// Stop once standard input closes. The Workbench runs apps with it.
        #[arg(long, hide = true)]
        until_stdin_closes: bool,
    },
}

/// Parse a debounce window in plain milliseconds (e.g. `500`) or with a
/// duration suffix (`500ms`, `2s`, `1m`, `1h`).
pub fn debounce_ms(raw: &str) -> std::result::Result<u64, &'static str> {
    let ms = if !raw.is_empty() && raw.bytes().all(|b| b.is_ascii_digit()) {
        raw.parse::<u64>().map_err(|_| "invalid debounce duration")?
    } else {
        crate::client::observation::duration(raw)?
    };
    if ms == 0 {
        return Err("debounce must be greater than zero");
    }
    Ok(ms)
}

pub(crate) fn execute_run(
    store: Option<String>,
    branch: Option<String>,
    selection: crate::SelectionArgs,
    flags: RunFlags,
    locked: bool,
    json: bool,
) -> tl_core::Result<u8> {
    if flags.continuous {
        return crate::client::boundary::run_continuous(store, branch, selection, flags, locked, json);
    }
    crate::local_run(
        store,
        branch,
        selection,
        crate::RunOptions {
            message: flags.message,
            plan: flags.plan,
            detach: flags.detach,
            try_rows: flags.try_rows,
        },
        locked,
        json,
    )
}

pub(crate) fn execute_sql(
    store: Option<String>,
    branch: Option<String>,
    statement: String,
    params: Option<String>,
    format: String,
    json: bool,
) -> tl_core::Result<u8> {
    use std::io::Write;
    let format = match format.as_str() {
        _ if json => crate::Format::Json,
        "ndjson" => crate::Format::Ndjson,
        "csv" => crate::Format::Csv,
        _ => crate::Format::Table,
    };
    let ndjson = matches!(format, crate::Format::Ndjson);
    match crate::local_sql(store, branch, statement, params, format) {
        // A row can have any shape, including {error,code}. Only
        // stderr carries a terminal diagnostic for NDJSON.
        Err(error) if ndjson => {
            let _ = writeln!(std::io::stderr().lock(), "{}", crate::args::diagnostic(&error));
            Ok(1)
        }
        result => result,
    }
}

/// Who may use a `tl ui` address without a token.
#[derive(clap::Args)]
pub struct VisitorArgs {
    /// What a visitor without a token may do: viewer, client, editor, developer or admin.
    #[arg(long, value_name = "PRESET", default_value = "admin")]
    open: String,
    /// Also answer to this name of the machine. Its addresses, localhost and hostname always work.
    #[arg(long, value_name = "NAME")]
    allow_host: Vec<String>,
}

impl From<VisitorArgs> for tl_api::Visitors {
    fn from(args: VisitorArgs) -> Self {
        tl_api::Visitors { open: Some(args.open), hosts: args.allow_host.into_iter().collect() }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Command, Invocation};
    use clap::Parser;

    #[test]
    fn parses_schema_command() {
        let inv =
            Invocation::try_parse_from(["tl", "schema", "--branch", "exp", "--commit", "c123", "--json"])
                .unwrap();
        assert_eq!(inv.branch.as_deref(), Some("exp"));
        assert!(inv.json);
        let Command::Schema(args) = inv.command else { panic!("expected Schema") };
        assert_eq!(args.commit.as_deref(), Some("c123"));

        let default_inv = Invocation::try_parse_from(["tl", "schema"]).unwrap();
        let Command::Schema(args) = default_inv.command else { panic!("expected Schema") };
        assert_eq!(args.commit, None);
    }

    #[test]
    fn parses_watch_command() {
        let inv = Invocation::try_parse_from([
            "tl",
            "watch",
            "triage.tlane:alerts",
            "--since",
            "commit_0",
            "--format",
            "arrow",
        ])
        .unwrap();
        let Command::Watch(args) = inv.command else { panic!("expected Watch") };
        assert_eq!(args.target, "triage.tlane:alerts");
        assert_eq!(args.since.as_deref(), Some("commit_0"));
        assert_eq!(args.format, "arrow");

        let default_inv = Invocation::try_parse_from(["tl", "watch", "a.tlane:t"]).unwrap();
        let Command::Watch(args) = default_inv.command else { panic!("expected Watch") };
        assert_eq!(args.format, "ndjson");
        assert_eq!(args.since, None);

        assert!(Invocation::try_parse_from(["tl", "watch", "a.tlane:t", "--format", "csv"]).is_err());
    }

    #[test]
    fn parses_run_continuous_and_debounce() {
        let inv =
            Invocation::try_parse_from(["tl", "run", "flow.tlane:out", "--continuous", "--debounce", "500"])
                .unwrap();
        let Command::Run { selection, flags } = inv.command else { panic!("expected Run") };
        assert_eq!(selection.target, "flow.tlane:out");
        assert!(flags.continuous);
        assert_eq!(flags.debounce, Some(500));

        let inv_dur =
            Invocation::try_parse_from(["tl", "run", "flow.tlane", "--continuous", "--debounce", "2s"])
                .unwrap();
        let Command::Run { flags, .. } = inv_dur.command else { panic!("expected Run") };
        assert!(flags.continuous);
        assert_eq!(flags.debounce, Some(2000));

        // --debounce requires --continuous, and --continuous conflicts with --try / --detach
        assert!(Invocation::try_parse_from(["tl", "run", "flow.tlane", "--debounce", "500"]).is_err());
        assert!(
            Invocation::try_parse_from(["tl", "run", "flow.tlane", "--continuous", "--try", "10"]).is_err()
        );
        assert!(
            Invocation::try_parse_from(["tl", "run", "flow.tlane", "--continuous", "--debounce", "0"])
                .is_err()
        );
    }

    #[test]
    fn parses_app_list_and_run() {
        let list = Invocation::try_parse_from(["tl", "app", "list", "--json"]).unwrap();
        assert!(list.json);
        assert!(matches!(list.command, Command::App(AppArgs { action: AppCommand::List })));

        let run = Invocation::try_parse_from(["tl", "app", "run", "mos_rater", "--port", "8080"]).unwrap();
        let Command::App(AppArgs { action: AppCommand::Run { name, host, port, .. } }) = run.command else {
            panic!("expected App::Run")
        };
        assert_eq!(name, "mos_rater");
        assert_eq!(port, Some(8080));
        assert!(host.is_loopback(), "other machines are admitted only when asked");

        let open =
            Invocation::try_parse_from(["tl", "app", "run", "mos_rater", "--host", "0.0.0.0"]).unwrap();
        let Command::App(AppArgs { action: AppCommand::Run { host, .. } }) = open.command else {
            panic!("expected App::Run")
        };
        assert!(host.is_unspecified());
    }

    #[test]
    fn parses_ui_view_flag() {
        let inv =
            Invocation::try_parse_from(["tl", "ui", "--view", "views/eval.html", "--port", "7750"]).unwrap();
        let Command::Ui { port, scan, view, visitors, .. } = inv.command else { panic!("expected Ui") };
        assert_eq!(port, 7750);
        assert!(tl_api::Visitors::from(visitors).access().unwrap() == tl_api::Access::everything());
        assert_eq!(scan, None);
        assert_eq!(view.as_deref(), Some(std::path::Path::new("views/eval.html")));

        assert!(
            Invocation::try_parse_from(["tl", "ui", "--view", "views/eval.html", "--scan", "."]).is_err()
        );
    }
}
