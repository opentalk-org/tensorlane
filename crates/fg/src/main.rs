//! The fg CLI: `fg server`, `fg node`, and the client commands of `cli::Cmd`.

#![recursion_limit = "256"] // restoring a catalog nests futures over lance reads deeper than 128

mod cli;
mod cli_fmt;
mod export;
mod fleet;
mod lane;
mod lane_run;
mod projects;
mod server;
mod ssh;
mod tls;
mod views;

pub(crate) use server::snapshots;

use clap::{Arg, ArgAction, ArgMatches, Command, Subcommand};
use fg_embed::{Client, Config, Embed};
use fg_model::{Error, Result};
use std::io::Read;
use std::path::PathBuf;

/// Location flags every client command takes.
pub(crate) fn located(c: Command) -> Command {
    let opt = |n: &'static str, env: &'static str, help: &'static str| {
        Arg::new(n).long(n).env(env).global(true).help(help)
    };
    c.arg(opt("project", "FG_PROJECT", "Project name"))
        .arg(
            opt("store", "FG_STORE", "Local or S3 store URI (conflicts with --cluster)")
                .conflicts_with("cluster"),
        )
        .arg(opt("cluster", "FG_CLUSTER", "Cluster coordinator URL"))
        .arg(opt("profile", "FG_PROFILE", "Profile name from fg.toml"))
        .arg(
            Arg::new("json")
                .long("json")
                .action(ArgAction::SetTrue)
                .global(true)
                .help("Output machine-readable JSON"),
        )
}

/// `root` with the client commands of `Cmd`.
pub(crate) fn commands(root: Command) -> Command {
    let names = cli::Cmd::augment_subcommands(Command::new("fg"));
    let names: Vec<String> = names.get_subcommands().map(|c| c.get_name().to_owned()).collect();
    names.into_iter().fold(cli::Cmd::augment_subcommands(root), |root, n| root.mut_subcommand(n, plain))
}

/// A derived command as the CLI shows it: each value named by its id (`<job>`, not `<JOB>`), a bare group an error rather than its help, and the location flags on each leaf.
fn plain(c: Command) -> Command {
    let named = |a: Arg| match a.get_action().takes_values() {
        true => {
            let name = clap::builder::Str::from(a.get_id().clone());
            a.value_name(name)
        }
        false => a,
    };
    let subs: Vec<String> = c.get_subcommands().map(|s| s.get_name().to_owned()).collect();
    let c = c.mut_args(named).arg_required_else_help(false);
    match subs.is_empty() {
        true => located(c),
        false => subs.into_iter().fold(c, |c, n| c.mut_subcommand(n, plain)),
    }
}

/// The deepest subcommand's matches: where the location flags are.
pub(crate) fn leaf(m: &ArgMatches) -> &ArgMatches {
    m.subcommand().map_or(m, |(_, sub)| leaf(sub))
}

fn root() -> Command {
    let server = Command::new("server")
        .about("Run the coordinator")
        .arg(
            Arg::new("store")
                .long("store")
                .env("FG_STORE")
                .required(true)
                .help("Store URI for catalog and tables"),
        )
        .arg(
            Arg::new("force-takeover")
                .long("force-takeover")
                .action(ArgAction::SetTrue)
                .help("Take over an active store lock"),
        )
        .arg(
            Arg::new("snapshot-interval")
                .long("snapshot-interval")
                .default_value("60s")
                .help("Catalog snapshot interval"),
        );
    let node = Command::new("node")
        .about("Run a worker node")
        .arg(Arg::new("connect").long("connect").env("FG_CLUSTER").help("Coordinator URL to connect to"))
        .arg(Arg::new("runtime").long("runtime").help("Worker runtime (process, docker)"))
        .arg(Arg::new("policy").long("policy").help("Scheduling policy label"))
        .arg(Arg::new("memory").long("memory").help("Memory budget for workers (e.g. 16GB)"))
        .arg(
            Arg::new("check")
                .long("check")
                .action(ArgAction::SetTrue)
                .help("Check host dependencies and exit"),
        )
        .subcommand(
            Command::new("join")
                .about("Join the cluster a join URI names")
                .arg(Arg::new("uri").required(true).help("Cluster join URI")),
        );
    let start = Command::new("start")
        .about("Start a manual worker for NAME's ops until `fg worker stop NAME`")
        .arg(Arg::new("name").required(true).help("Worker pool name"))
        .arg(Arg::new("connect").long("connect").env("FG_CLUSTER").required(true).help("Coordinator URL"));
    let add = Command::new("add")
        .about("Add a worker node over SSH")
        .arg(Arg::new("target").required(true).help("SSH destination (user@host)"))
        .arg(Arg::new("cluster").long("cluster").env("FG_CLUSTER").required(true).help("Coordinator URL"))
        .arg(Arg::new("project").long("project").env("FG_PROJECT").help("Project name"));
    let fg = Command::new("fg")
        .about("Fieldgraph: streaming dataflow & ML pipeline runtime")
        .version(env!("CARGO_PKG_VERSION"))
        .subcommand_required(true);
    let fg = commands(fg)
        .mut_subcommand("worker", |w| w.subcommand(start))
        .mut_subcommand("cluster", |c| c.subcommand(server).subcommand(node).subcommand(add));
    lane::commands(views::commands(fg, located), located)
}

fn main() {
    let m = root().get_matches();
    let rt = tokio::runtime::Runtime::new().expect("a tokio runtime");
    let code = match rt.block_on(run(&m)) {
        Ok(code) => code,
        Err(e) => {
            eprintln!("fg: {e}");
            1
        }
    };
    std::process::exit(code);
}

async fn run(m: &ArgMatches) -> Result<i32> {
    match m.subcommand() {
        Some(("cluster", c)) => match c.subcommand() {
            Some(("server", s)) => server::server(s).await.map(|()| 0),
            Some(("node", n)) if n.get_flag("check") => {
                let missing = fg_node::check();
                missing.iter().for_each(|d| println!("missing: {d}"));
                Ok(i32::from(!missing.is_empty()))
            }
            Some(("node", n)) => server::node(n, None).await.map(|()| 0),
            Some(("add", add)) => {
                let s = |n: &str| add.get_one::<String>(n).cloned();
                ssh::add(
                    &s("target").expect("required"),
                    &s("cluster").expect("required"),
                    s("project").as_deref(),
                )
                .await
                .map(|()| 0)
            }
            _ => client(m).await,
        },
        Some(("worker", w)) if w.subcommand_name() == Some("start") => {
            let start = w.subcommand_matches("start").expect("start");
            server::node(start, start.get_one::<String>("name").cloned()).await.map(|()| 0)
        }
        _ => client(m).await,
    }
}

/// One client command: its request, the reply printed, and the answer rows.
async fn client(m: &ArgMatches) -> Result<i32> {
    if let Some(code) = lane::dispatch(m).await? {
        return Ok(code);
    }
    if let Some(view) = views::matched(m) {
        return views::run(view?).await;
    }
    let cmd =
        <cli::Cmd as clap::FromArgMatches>::from_arg_matches(m).map_err(|e| Error::Invalid(e.to_string()))?;
    let (leaf, stdin, cluster_wide) = (leaf(m), cmd.reads_stdin(), cmd.cluster_wide());
    let rpc = cmd.rpc()?;
    let format = cli::Format::from_env(std::env::var("FG_SQL_FORMAT").ok().as_deref())?;
    let mut body = vec![];
    if stdin {
        let mut secret = String::new();
        std::io::stdin().read_to_string(&mut secret).map_err(|e| Error::Invalid(format!("stdin: {e}")))?;
        body.push(fg_embed::secret(secret.trim_end_matches('\n'))); // the one-row body
    }
    let readonly = matches!(rpc, fg_model::rpc::Rpc::Sql { .. } | fg_model::rpc::Rpc::Status { .. });
    let (reply, rows) = connect_mode(leaf, cluster_wide, readonly).await?.rpc(rpc.clone(), body).await?;
    let (text, code) = match &reply {
        fg_model::rpc::Reply::Doctor(checks) if leaf.get_flag("json") => {
            (serde_json::to_string(checks).expect("checks serialize"), checks.iter().any(|c| !c.ok) as i32)
        }
        _ => cli::print(&rpc, &reply),
    };
    if leaf.get_flag("json") && matches!(reply, fg_model::rpc::Reply::Status { .. }) {
        // One JSON object: the job's state and its ops' rows (total, rates, ETA, stall).
        let mut status: serde_json::Value = serde_json::from_str(&text).expect("status is JSON");
        let ops = views::array(&cli::rows(cli::Format::Json, &rows)?);
        status["ops"] = serde_json::from_str(&ops).map_err(|e| Error::Failed(format!("rows: {e}")))?;
        println!("{status}");
        return Ok(code);
    }
    if !text.is_empty() {
        println!("{text}");
    }
    let text = cli::rows(format, &rows)?;
    if !text.is_empty() {
        println!("{text}");
    }
    Ok(code)
}

/// The client of `--cluster`, or of the local store of `--project` (`--store`, or
/// `~/.fieldgraph/<project>`).
pub(crate) async fn connect(m: &ArgMatches, cluster_wide: bool) -> Result<Conn> {
    connect_mode(m, cluster_wide, false).await
}

pub(crate) async fn connect_readonly(m: &ArgMatches, cluster_wide: bool) -> Result<Conn> {
    connect_mode(m, cluster_wide, true).await
}

async fn connect_mode(m: &ArgMatches, cluster_wide: bool, readonly: bool) -> Result<Conn> {
    let s = |n: &str| m.get_one::<String>(n).cloned();
    let prof = if let Some(name) = s("profile") {
        let cwd = std::env::current_dir().unwrap_or_else(|_| PathBuf::from("."));
        let manifest = fg_lane::FgManifest::load(&cwd);
        let p = manifest.profiles.get(&name).ok_or_else(|| {
            Error::Invalid(format!(
                "unknown profile '{name}' (not defined under [profiles.{name}] in fg.toml)"
            ))
        })?;
        Some(p.clone())
    } else {
        None
    };
    let cluster = s("cluster").or_else(|| prof.as_ref().and_then(|p| p.cluster.clone()));
    let project_opt = s("project").or_else(|| prof.as_ref().and_then(|p| p.project.clone()));
    let store_opt = s("store").or_else(|| prof.as_ref().and_then(|p| p.store.clone()));
    if let Some(cluster) = cluster {
        // Tokens and stores are the cluster's; the rest belongs to a project.
        let project = project_opt.filter(|_| !cluster_wide);
        return Ok(Conn::Cluster(Client::new(fg_embed::dial_cluster(&cluster, project.as_deref()).await?)));
    }
    let project = project_opt.ok_or_else(|| Error::Invalid("--project or FG_PROJECT is required".into()))?;
    let store = store_opt.unwrap_or_else(|| home().join(".fieldgraph").join(&project).display().to_string());
    let cfg = Config::at(&store).await?;
    let local = if readonly { Embed::open_readonly(cfg).await? } else { Embed::open(cfg).await? };
    local.rpc(fg_model::rpc::Rpc::Open { project, store: Some(store) }, vec![]).await?;
    Ok(Conn::Local(local))
}

pub(crate) enum Conn {
    Local(Embed),
    Cluster(Client),
}

impl std::ops::Deref for Conn {
    type Target = Client;

    fn deref(&self) -> &Client {
        match self {
            Conn::Local(e) => e,
            Conn::Cluster(c) => c,
        }
    }
}

pub(crate) fn home() -> PathBuf {
    PathBuf::from(std::env::var("HOME").unwrap_or_default())
}
