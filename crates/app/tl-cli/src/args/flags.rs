//! Options that belong to one command.
use std::{
    net::{IpAddr, SocketAddr},
    num::NonZeroU64,
    path::PathBuf,
    time::Duration,
};

use clap::{Args, Subcommand, ValueEnum};
use tl_api::CollectionMode;

#[derive(Args)]
pub struct SelectionArgs {
    /// File, file.tlane:table or run preset.
    pub target: String,
    /// Optional table and column names after a file.
    pub names: Vec<String>,
    /// The version whose data it starts from.
    #[arg(long)]
    pub from: Option<String>,
    /// What to recompute or keep, as one ordered program.
    #[arg(long)]
    pub cache: Option<String>,
}

#[derive(Args)]
pub struct RunFlags {
    #[arg(short = 'm', long)]
    pub message: Option<String>,
    /// Refuse to run anything but the plan with this hash.
    #[arg(long)]
    pub plan: Option<String>,
    /// Return once the run has started.
    #[arg(long)]
    pub detach: bool,
    /// Recompute the first ROWS rows of the target into a throwaway branch (`try/<branch>`, or a `try/`
    /// `--branch`), seeded from the branch head.
    #[arg(long = "try", value_name = "ROWS", conflicts_with_all = ["from", "cache", "plan", "continuous"])]
    pub try_rows: Option<NonZeroU64>,
    /// Keep running incrementally whenever upstream external tables advance.
    #[arg(long, conflicts_with_all = ["plan", "detach", "try_rows", "from"])]
    pub continuous: bool,
    /// How long `--continuous` collects changes, such as `500ms` or `2s`. A bare number is in milliseconds.
    #[arg(long, value_parser = debounce, value_name = "TIME", requires = "continuous", default_value = "500ms")]
    pub debounce: Duration,
}

#[derive(Args)]
pub struct SchemaArgs {
    /// The source of this commit instead of the checkout or branch head.
    #[arg(long)]
    pub commit: Option<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
pub enum WatchFormat {
    Ndjson,
    Arrow,
}

#[derive(Args)]
pub struct WatchArgs {
    /// file.tlane:table
    pub target: String,
    /// Go on after this commit.
    #[arg(long)]
    pub since: Option<String>,
    #[arg(long, value_enum, default_value = "ndjson")]
    pub format: WatchFormat,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
pub enum EditKind {
    /// Add rows.
    Append,
    /// Replace rows with the same key, and add the others.
    Upsert,
    /// Remove rows by their key.
    Delete,
}

#[derive(Args)]
pub struct FetchArgs {
    /// alias:project of a saved login, bucket:<name> of the settings, or the address of a store.
    pub remote: String,
    /// The branch there.
    #[arg(default_value = "main")]
    pub source: String,
}

#[derive(Args)]
pub struct ShareArgs {
    /// file.tlane:table, or `revoke`.
    pub table: String,
    /// The share to revoke.
    pub id: Option<String>,
    /// The version to share, the selected branch by default.
    #[arg(long = "ref")]
    pub reference: Option<String>,
    /// Only rows that this SQL condition holds for.
    #[arg(long = "where", value_name = "SQL")]
    pub filter: Option<String>,
    /// Only these columns.
    #[arg(long, value_delimiter = ',', value_name = "COLUMN")]
    pub columns: Vec<String>,
}

#[derive(Args)]
pub struct MigrateArgs {
    #[arg(long, value_parser = ["postgres", "object"])]
    pub to: String,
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
        host: IpAddr,
        /// The app listens on the port after this one (`TL_APP_PORT` / `PORT`).
        #[arg(long)]
        port: Option<u16>,
        /// Stop once standard input closes. The Workbench runs apps with it.
        #[arg(long, hide = true)]
        until_stdin_closes: bool,
        #[command(flatten)]
        gateways: GatewayArgs,
    },
}

/// Gateways beside an app. `TL_GATEWAY_TOKEN` is a token for them that reads everything.
#[derive(Args)]
pub struct GatewayArgs {
    /// Answer SQL clients of PostgreSQL at this address (`TL_SQL_WIRE_LISTEN`).
    #[arg(long, value_name = "IP:PORT")]
    pub sql: Option<SocketAddr>,
    /// Serve Prometheus metrics at this address (`TL_METRICS_LISTEN`).
    #[arg(long, value_name = "IP:PORT")]
    pub metrics: Option<SocketAddr>,
    /// Send metrics to this OpenTelemetry collector (`TL_OTLP_ENDPOINT`).
    #[arg(long, value_name = "URL")]
    pub otlp: Option<String>,
}

#[derive(Args)]
pub struct CodeArgs {
    /// A branch, tag, commit or run, the selected branch by default.
    #[arg(value_name = "REF")]
    pub reference: Option<String>,
    /// Print this file of it.
    pub path: Option<String>,
    /// Write all of its files into this new or empty directory.
    #[arg(long, value_name = "DIR", conflicts_with = "path")]
    pub out: Option<PathBuf>,
}

/// Who may use a `tl ui` address without a token.
#[derive(Args)]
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
        Self { open: Some(args.open), hosts: args.allow_host.into_iter().collect() }
    }
}

/// How much a collection does, by the name of its mode.
pub(super) fn collection_mode(raw: &str) -> Result<CollectionMode, &'static str> {
    match raw {
        "manual" => Ok(CollectionMode::Manual),
        "auto" => Ok(CollectionMode::Auto),
        "compact" => Ok(CollectionMode::Compact),
        "full" => Ok(CollectionMode::Full),
        _ => Err("expected manual, auto, compact or full"),
    }
}

/// `500ms`, `20s`, `5m` or `1h`.
pub(super) fn duration(raw: &str) -> Result<Duration, &'static str> {
    let split = raw.find(|c: char| !c.is_ascii_digit()).unwrap_or(raw.len());
    let (number, unit) = raw.split_at(split);
    let scale = match unit {
        "ms" => 1,
        "s" => 1000,
        "m" => 60_000,
        "h" => 3_600_000,
        _ => return Err("expected ms, s, m or h"),
    };
    let ms = number.parse::<u64>().ok().and_then(|number| number.checked_mul(scale));
    ms.map(Duration::from_millis).ok_or("invalid duration")
}

fn debounce(raw: &str) -> Result<Duration, &'static str> {
    let bare = raw.bytes().all(|b| b.is_ascii_digit());
    let time = if bare { duration(&format!("{raw}ms"))? } else { duration(raw)? };
    if time.is_zero() { Err("the time must be longer than zero") } else { Ok(time) }
}
