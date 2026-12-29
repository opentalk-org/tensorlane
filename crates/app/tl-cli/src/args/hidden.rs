//! What editors, the Workbench and the Python tests start. A person has another command for each.
use clap::Subcommand;

#[derive(Subcommand)]
pub enum Hidden {
    /// Answer requests of an editor, one JSON line each, until standard input closes.
    #[command(name = "__editor", hide = true)]
    Editor,
    /// Tag exactly this result of this run.
    #[command(name = "__tag", hide = true)]
    Tag { name: String, commit: String, run: String },
    /// Remove exactly the tag that a page of this version lists.
    #[command(name = "__untag", hide = true)]
    Untag { name: String, commit: String, version: String },
    /// Keep a throwaway checkout with a few input rows of `target`, until standard input closes.
    #[command(name = "__scratch", hide = true)]
    Scratch {
        /// file.tlane:table
        target: String,
        /// The version that has the rows of editable inputs.
        #[arg(long)]
        from: Option<String>,
    },
    /// Open an actor for the lifetime on standard input, until that closes.
    #[command(name = "__actor", hide = true)]
    Actor { name: String },
}
