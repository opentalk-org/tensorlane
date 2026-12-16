use zed_extension_api as zed;

struct Tensorlane;

impl zed::Extension for Tensorlane {
    fn new() -> Self {
        Self
    }

    fn language_server_command(
        &mut self,
        _: &zed::LanguageServerId,
        worktree: &zed::Worktree,
    ) -> zed::Result<zed::Command> {
        let command = worktree.which("tl").ok_or("Install tl on the workspace PATH")?;
        Ok(zed::Command { command, args: vec!["lsp".into()], env: vec![] })
    }
}

zed::register_extension!(Tensorlane);
