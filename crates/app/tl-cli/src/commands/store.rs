//! What the store keeps: retention, collection and `tl store rm`, which deletes everything of a project.
use std::{
    io::{self, BufRead, IsTerminal, Write},
    sync::Arc,
};

use serde_json::json;
use tl_api::{Gc, RemovalPreview};
use tl_core::{Result, invalid, runtime};
use tl_run::GcPolicy;

use crate::{
    LocalHost,
    args::MigrateArgs,
    output::{change, either, emit, listing},
    place::Place,
    settings::Selected,
};

#[derive(clap::Subcommand)]
pub enum Store {
    /// Delete this project's refs, runs, commits, payloads, logs and value indexes. Git, sources and secrets
    /// stay. The next command starts afresh.
    Rm {
        /// Confirm without a prompt by naming the project.
        #[arg(long, value_name = "NAME")]
        yes: Option<String>,
        /// Remove even while other local projects depend on this one.
        #[arg(long)]
        force: bool,
    },
    /// Keep branches and tags in PostgreSQL or in object storage. Payloads stay where they are.
    MigrateRefs(MigrateArgs),
}

/// Collect, or with `config` read or set what collection keeps.
pub(crate) async fn gc(place: &dyn Place, gc: Gc, config: &[String], json: bool) -> Result<u8> {
    let changes = match config {
        [] => place.gc(gc).await?,
        [get] if get == "get" => place.policy().await?,
        [set, text] if set == "set" => {
            let policy: GcPolicy =
                serde_json::from_str(text).map_err(|error| invalid(format!("invalid policy: {error}")))?;
            policy.validate()?;
            place.set_policy(&policy).await?
        }
        _ => return Err(invalid("expected --config get or --config set <JSON>")),
    };
    listing(json, &changes, change)
}

pub(crate) async fn remove(
    host: &Arc<dyn LocalHost>,
    selected: &Selected,
    yes: Option<String>,
    force: bool,
    json: bool,
) -> Result<u8> {
    // A server removes its own stores, for an owner of the project.
    let project = selected.local("tl store rm")?;
    let name = &project.name;
    let Some(preview) = host.preview_removal(&project).await? else {
        let text = format!("{name} has no Tensorlane store yet; nothing to remove.");
        return either(json, &json!({ "project": name, "removed": false }), text);
    };
    preview.check_consumers(force)?;
    preview.check_idle()?;
    if !json {
        emit(|out| show(out, &preview))?;
    }
    confirm(name, yes)?;
    host.remove(&project, &preview).await?;
    let text = format!("Removed the Tensorlane data of {name}. The next tl command creates a new store.");
    either(json, &json!({ "removed": true, "preview": preview }), text)
}

fn show(out: &mut dyn Write, p: &RemovalPreview) -> io::Result<()> {
    writeln!(out, "This deletes all Tensorlane data of {} in {}:", p.project, p.store)?;
    writeln!(out, "  {} bytes in {} files", p.bytes, p.files)?;
    writeln!(out, "  {} runs, {} branches, {} commits", p.runs, p.branches, p.commits)?;
    writeln!(out, "  with every payload, log and value index. Git, sources and secrets stay.")?;
    if let Some(bucket) = &p.bucket {
        writeln!(out, "  Its payloads in {bucket} go too, with a final pass 16 min after removal starts.")?;
    }
    for c in &p.consumers {
        writeln!(out, "  Used by {} as @{} ({}); forced.", c.project, c.alias, c.kind)?;
    }
    Ok(())
}

fn confirm(name: &str, yes: Option<String>) -> Result<()> {
    let typed = match yes {
        Some(typed) => typed,
        None if io::stdin().is_terminal() => {
            write!(io::stderr().lock(), "Type the project name ({name}) to confirm: ").map_err(runtime)?;
            let mut line = String::new();
            io::stdin().lock().read_line(&mut line).map_err(runtime)?;
            line.trim_end_matches(['\n', '\r']).to_owned()
        }
        None => return Err(invalid(format!("confirm with --yes {name}"))),
    };
    if typed != name {
        return Err(invalid(format!("the name does not match {name}; nothing was removed")));
    }
    Ok(())
}
