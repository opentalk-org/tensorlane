//! The `tl` command line.

mod install;
mod style;

use clap::builder::styling::{AnsiColor, Effects, Styles};
use clap::{Parser, Subcommand};
use parser as _;
use std::process::ExitCode;

const STYLES: Styles = Styles::styled()
    .header(AnsiColor::Green.on_default().effects(Effects::BOLD))
    .usage(AnsiColor::Green.on_default().effects(Effects::BOLD))
    .literal(AnsiColor::Cyan.on_default().effects(Effects::BOLD))
    .placeholder(AnsiColor::Cyan.on_default())
    .valid(AnsiColor::Cyan.on_default().effects(Effects::BOLD))
    .invalid(AnsiColor::Yellow.on_default().effects(Effects::BOLD))
    .error(AnsiColor::Red.on_default().effects(Effects::BOLD));

/// TensorLane: dataflow pipelines over Python ops, written in `.tlane`.
#[derive(Parser)]
#[command(name = "tl", version, styles = STYLES, propagate_version = true)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Pin new or changed dependencies in tl.lock, then fetch every dependency
    #[command(visible_alias = "i")]
    Install(install::Args),
}

fn main() -> ExitCode {
    match Cli::parse().command {
        Command::Install(args) => install::run(&args),
    }
}
