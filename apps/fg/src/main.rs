//! The `fg` binary: CLI dispatch over the features. It holds no feature logic.

use std::path::PathBuf;
use std::sync::Arc;

use anyhow::{Context, Result, bail};
use clap::{Parser, Subcommand};
use fg_catalog::Catalog;
use fg_sql::{Params, Snapshot, SqlEngine};
use fg_store::Store;
use fg_tables::Tables;
use futures::TryStreamExt;

#[derive(Parser)]
#[command(
    name = "fg",
    about = "Fieldgraph: streaming dataflow over ordered, versioned tables"
)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Coordinator.
    Server {
        #[arg(long)]
        store: Option<String>,
    },
    /// Node runtime (one per machine; starts defined workers).
    Node {
        #[arg(long)]
        connect: Option<String>,
        #[arg(long)]
        runtime: Option<String>,
        #[arg(long)]
        policy: Option<PathBuf>,
    },
    /// Start one worker process by hand.
    Worker {
        name: String,
        #[arg(long)]
        connect: String,
    },
    /// Store a secret for fg.secret(NAME).
    Secret {
        #[command(subcommand)]
        action: SecretAction,
    },
    /// Query from a shell.
    Sql { query: String },
    /// Apply retention now.
    Gc,
    /// Credentials (shared clusters).
    Token {
        #[command(subcommand)]
        action: TokenAction,
    },
    /// Use a client-owned bucket as the project store.
    Store {
        #[command(subcommand)]
        action: StoreAction,
    },
}

#[derive(Subcommand)]
enum SecretAction {
    Set { name: String },
}

#[derive(Subcommand)]
enum TokenAction {
    Create {
        #[arg(long)]
        project: Option<String>,
        #[arg(long)]
        node: bool,
        #[arg(long)]
        hosts: Option<String>,
        #[arg(long)]
        policy: Option<PathBuf>,
    },
}

#[derive(Subcommand)]
enum StoreAction {
    Set {
        project: String,
        #[arg(long)]
        role: String,
    },
}

/// A local project from `FG_PROJECT` and `FG_STORE` (default `~/.fieldgraph/<project>`).
async fn local_project() -> Result<(Store, Catalog)> {
    let project = std::env::var("FG_PROJECT").context("set FG_PROJECT to the project name")?;
    let store = match std::env::var("FG_STORE") {
        Ok(s) => s,
        Err(_) => format!(
            "{}/.fieldgraph/{project}",
            std::env::var("HOME").context("HOME is not set")?
        ),
    };
    let cache = PathBuf::from(std::env::var("HOME").unwrap_or_default())
        .join(".cache/fieldgraph")
        .join(&project);
    let store = Store::open(&store, &cache).await?;
    let dir = store
        .local_dir()
        .context("fg sql against a remote store needs a cluster")?
        .to_path_buf();
    let catalog = Catalog::open(
        &format!("sqlite://{}", dir.join("_catalog.sqlite").display()),
        &project,
        store.uri(),
    )
    .await?;
    Ok((store, catalog))
}

#[tokio::main]
async fn main() -> Result<()> {
    fg_core::init_logging();
    match Cli::parse().command {
        Command::Sql { query } => {
            let (store, catalog) = local_project().await?;
            let engine = SqlEngine::new(Arc::new(Tables::new(store)), catalog);
            let mut stream = engine
                .query(&query, &Params::None, &Snapshot::default())
                .await?;
            let format = std::env::var("FG_SQL_FORMAT").unwrap_or_else(|_| "table".into());
            let out = std::io::stdout().lock();
            match format.as_str() {
                "csv" => {
                    let mut w = arrow::csv::WriterBuilder::new()
                        .with_header(true)
                        .build(out);
                    while let Some(b) = stream.try_next().await? {
                        w.write(&b)?;
                    }
                }
                "json" => {
                    let mut w = arrow::json::LineDelimitedWriter::new(out);
                    while let Some(b) = stream.try_next().await? {
                        w.write(&b)?;
                    }
                    w.finish()?;
                }
                "table" => {
                    let batches: Vec<_> = stream.try_collect().await?;
                    println!("{}", arrow::util::pretty::pretty_format_batches(&batches)?);
                }
                other => bail!("FG_SQL_FORMAT={other}: use table, csv or json"),
            }
        }
        Command::Gc => {
            let (store, catalog) = local_project().await?;
            let retention = match std::env::var("FG_RETENTION") {
                Ok(r) => fg_cache::parse_retention(&r)?,
                Err(_) => fg_cache::DEFAULT_RETENTION,
            };
            let report = fg_cache::collect(&Tables::new(store), &catalog, retention).await?;
            println!(
                "collected {} jobs, {} versions ({} bytes), {} cache entries, {} blobs",
                report.jobs_collected.len(),
                report.versions_removed,
                report.bytes_removed,
                report.cache_entries_removed,
                report.blobs_removed
            );
            for c in &report.columns_dropped {
                println!("dropped removed column {c}");
            }
        }
        Command::Secret {
            action: SecretAction::Set { name },
        } => {
            let (_, catalog) = local_project().await?;
            let mut value = String::new();
            std::io::stdin().read_line(&mut value)?;
            fg_secrets::SecretStore::open(catalog)?
                .set(&name, value.trim_end_matches(['\n', '\r']))
                .await?;
        }
        Command::Server { .. } => bail!("fg server is not implemented yet"),
        Command::Node { .. } => bail!("fg node is not implemented yet"),
        Command::Worker { .. } => bail!("fg worker is not implemented yet"),
        Command::Token { .. } => bail!("fg token is not implemented yet"),
        Command::Store { .. } => bail!("fg store is not implemented yet"),
    }
    Ok(())
}
