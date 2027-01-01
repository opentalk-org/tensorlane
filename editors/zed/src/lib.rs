use zed_extension_api as zed;

struct Tensorlane;

/// `TL_BIN`, or where the installer and Cargo put `tl`, which an editor started from a desktop may not have on its
/// PATH. Extensions cannot read the disk themselves, but `which` also checks an absolute path.
fn installed(worktree: &zed::Worktree) -> Option<String> {
    let environment = worktree.shell_env();
    let value = |name| environment.iter().find(|(key, value)| key == name && !value.is_empty());
    let named = value("TL_BIN").map(|(_, file)| file.clone());
    let own = value("HOME")
        .map(|(_, home)| [".local/bin/tl", ".cargo/bin/tl"].map(|file| format!("{home}/{file}")));
    named.into_iter().chain(own.into_iter().flatten()).find_map(|file| worktree.which(&file))
}

impl zed::Extension for Tensorlane {
    fn new() -> Self {
        Self
    }

    fn language_server_command(
        &mut self,
        _: &zed::LanguageServerId,
        worktree: &zed::Worktree,
    ) -> zed::Result<zed::Command> {
        let command = worktree
            .which("tl")
            .or_else(|| installed(worktree))
            .ok_or("Install tl on the workspace PATH, in ~/.local/bin or in ~/.cargo/bin, or set TL_BIN")?;
        Ok(zed::Command { command, args: vec!["lsp".into()], env: vec![] })
    }
}

zed::register_extension!(Tensorlane);
