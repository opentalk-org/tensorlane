//! `tl store rm`: delete everything Tensorlane stores for this project.
//! The launcher supplies the engine (`Removal`); this module selects the
//! store, shows what goes and asks for the project name.
use crate::Session;
use std::{
    io::{self, BufRead, IsTerminal, Write},
    path::Path,
};
use tl_api::RemovalPreview;
use tl_core::{Result, invalid, runtime};

#[derive(clap::Args)]
pub struct StoreArgs {
    #[command(subcommand)]
    action: Store,
}

#[derive(clap::Subcommand)]
pub enum Store {
    /// Delete this project's catalog, runs, commits, payloads, logs and value
    /// indexes. Git, sources and secrets stay. The next command starts afresh.
    Rm {
        /// Confirm without a prompt by naming the project.
        #[arg(long, value_name = "NAME")]
        yes: Option<String>,
        /// Remove even while other local projects depend on this one.
        #[arg(long)]
        force: bool,
    },
}

/// The local engine, from `tl_server`.
pub struct Removal {
    /// What goes, read without taking ownership; None without a store.
    /// The arguments are the store, the checkout and the project name.
    pub preview: fn(&Path, &Path, &str) -> Result<Option<RemovalPreview>>,
    /// Take ownership of the idle store and delete it, payloads in R2 too.
    pub remove: fn(&Path, &RemovalPreview) -> Result<()>,
}

pub fn run(
    command: StoreArgs,
    store: Option<String>,
    branch: Option<String>,
    json: bool,
    removal: Removal,
) -> Result<u8> {
    let Store::Rm { yes, force } = command.action;
    let (store, root, _) = crate::client::selected(store, branch)?;
    // A hosted server removes its own stores, for an owner of the project.
    if let Some(alias) = store.to_str().filter(|s| s.contains(':')) {
        return Err(invalid(format!(
            "{alias} is a hosted store: remove its data with Remove data in that server's Workbench; \
             nothing was removed"
        )));
    }
    let name = root.file_name().and_then(|n| n.to_str()).ok_or_else(|| invalid("unnamed project folder"))?;
    let Some(preview) = (removal.preview)(&store, &root, name)? else {
        crate::tools::emit(|out| {
            if json {
                writeln!(out, "{}", serde_json::json!({"project": name, "removed": false}))
            } else {
                writeln!(out, "{name} has no Tensorlane store yet; nothing to remove.")
            }
        })?;
        return Ok(0);
    };
    preview.check_consumers(force)?;
    preview.check_idle()?;
    if !json {
        crate::tools::emit(|out| show(out, &preview))?;
    }
    confirm(name, yes)?;
    if preview.live {
        let released = crate::block_on(Session::release_owner(&store, &root));
        if let Err(error) = released {
            // Name the runs that keep it, when a run is why.
            if let Some(now) = (removal.preview)(&store, &root, name)? {
                now.check_idle()?;
            }
            return Err(error);
        }
    }
    (removal.remove)(&store, &preview)?;
    crate::tools::emit(|out| {
        if json {
            writeln!(out, "{}", serde_json::json!({"removed": true, "preview": preview}))
        } else {
            writeln!(out, "Removed the Tensorlane data of {name}. The next tl command creates a new store.")
        }
    })?;
    Ok(0)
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
    if p.live {
        writeln!(out, "  Its idle owner process is asked to stop first.")?;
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
