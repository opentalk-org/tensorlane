use super::{Resolver, WorkingTree};
use std::{
    env, fs,
    path::Path,
    process::{Command, Stdio},
};

use tl_core::{Result, invalid, repo_path, runtime};
use tl_source::Vfs;

/// Safe environment allowlist for `pixi lock` (never leaks secrets or cloud credentials).
const PIXI_ENV: [&str; 7] =
    ["PATH", "HOME", "PIXI_CACHE_DIR", "RATTLER_CACHE_DIR", "TMPDIR", "SSL_CERT_FILE", "SSL_CERT_DIR"];

fn pixi_command() -> Result<Command> {
    let raw = env::var_os("TL_PIXI").filter(|value| !value.is_empty()).unwrap_or_else(|| "pixi".into());
    let path = Path::new(&raw);
    let resolved = (path.components().count() > 1 && path.is_relative())
        .then(|| std::path::absolute(path))
        .transpose()
        .map_err(runtime)?;
    let mut command = Command::new(resolved.as_deref().unwrap_or(path));
    command.env_clear();
    command.envs(PIXI_ENV.iter().filter_map(|name| Some((name, env::var_os(name)?))));
    Ok(command)
}

impl Resolver {
    pub(super) fn copy_sources(tree: &WorkingTree) -> Result<Self> {
        let dir = tempfile::tempdir().map_err(runtime)?;
        for path in tree.paths() {
            if path.starts_with('@')
                || !matches!(path.rsplit('.').next(), Some("rs" | "toml" | "py" | "whl" | "lock"))
                || path.split('/').any(|p| matches!(p, ".cargo" | ".pixi"))
            {
                continue;
            }
            // Never install project-provided tool configuration into the resolver.
            if path.ends_with("rust-toolchain.toml") || path.ends_with("uv.toml") {
                continue;
            }
            let dest = dir.path().join(repo_path(&path)?);
            fs::create_dir_all(dest.parent().unwrap()).map_err(runtime)?;
            // Wheel files can be large. Keep the copy out of the Rust heap.
            let Some(crate::tree::Entry::Local { stamp, .. }) = tree.files.get(&path) else {
                return Err(invalid("expected local resolver input"));
            };
            let mut source = crate::tree::open_file(tree.root(), &path, *stamp)?;
            let mut output = fs::File::create(dest).map_err(runtime)?;
            std::io::copy(&mut source, &mut output).map_err(runtime)?;
            stamp.check(&source)?;
        }
        Ok(Self(dir))
    }

    pub(super) fn resolve(&self, manifest: &str, configured_output: Option<&str>) -> Result<String> {
        let manifest = repo_path(manifest)?;
        if !self.0.path().join(manifest).is_file() {
            return Err(invalid(format!("missing staged resolver input {manifest}")));
        }
        let (prefix, name) = manifest.split_at(manifest.rfind('/').map_or(0, |i| i + 1));
        let (tool, args, output) = match name {
            "pyproject.toml" => ("uv", vec!["lock"], "uv.lock".to_string()),
            "Cargo.toml" => ("cargo", vec!["generate-lockfile"], "Cargo.lock".to_string()),
            "pixi.toml" => ("pixi", vec!["lock", "--manifest-path", name], "pixi.lock".to_string()),
            _ if name.ends_with(".py") => ("uv", vec!["lock", "--script", name], format!("{name}.lock")),
            _ => return Err(invalid("unknown lockfile resolver")),
        };
        let dir = self.0.path().join(prefix);
        let default_rel = format!("{prefix}{output}");
        if let Some(custom) = configured_output.filter(|custom| *custom != default_rel) {
            let custom_path = self.0.path().join(repo_path(custom)?);
            let canonical = dir.join(&output);
            if custom_path.is_file() {
                fs::copy(&custom_path, &canonical).map_err(runtime)?;
            } else if canonical.is_file() {
                fs::remove_file(&canonical).map_err(runtime)?;
            }
        }
        if name == "Cargo.toml" {
            self.isolate_workspace(manifest)?;
        }
        let mut command = if name == "pixi.toml" { pixi_command()? } else { crate::tool_command(tool) };
        let run = command
            .current_dir(&dir)
            .args(args)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .output()
            .map_err(|_| invalid(format!("cannot run {tool}")))?;
        if !run.status.success() {
            // Keep the resolver's own reason; the tail holds it and bounds the message.
            let text = String::from_utf8_lossy(&run.stderr);
            let reason = text.lines().filter(|l| !l.trim().is_empty()).rev().take(4).collect::<Vec<_>>();
            let reason = reason.into_iter().rev().collect::<Vec<_>>().join("; ");
            return Err(invalid(format!("{tool} could not resolve {manifest}: {reason}")));
        }
        let text = fs::read_to_string(dir.join(&output))
            .map_err(|_| invalid(format!("missing {output} after resolving {manifest}")))?;
        Ok(text)
    }

    /// Cargo searches every ancestor directory for a workspace, including
    /// those above the staging directory, so the result would depend on
    /// where the temporary directory lives. Without a workspace declared
    /// in the staged repository, the staged manifest roots its own empty
    /// workspace, which leaves the resolved lockfile unchanged.
    fn isolate_workspace(&self, manifest: &str) -> Result<()> {
        let path = self.0.path().join(manifest);
        let mut dir = path.parent();
        while let Some(current) = dir.filter(|d| d.starts_with(self.0.path())) {
            let candidate = current.join("Cargo.toml");
            if candidate.is_file() {
                let text = fs::read_to_string(&candidate).map_err(runtime)?;
                let shown = candidate.strip_prefix(self.0.path()).unwrap_or(&candidate).display();
                let table: toml::Table =
                    toml::from_str(&text).map_err(|_| invalid(format!("invalid manifest {shown}")))?;
                if table.contains_key("workspace") {
                    return Ok(());
                }
            }
            dir = current.parent();
        }
        let mut file = fs::OpenOptions::new().append(true).open(&path).map_err(runtime)?;
        std::io::Write::write_all(&mut file, b"\n[workspace]\n").map_err(runtime)
    }
}
