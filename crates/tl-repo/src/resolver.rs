use super::{Resolver, WorkingTree};
use std::{
    fs,
    process::{Command, Stdio},
};

use tl_core::{Result, invalid, repo_path, runtime};
use tl_source::Vfs;

impl Resolver {
    pub(super) fn copy_sources(tree: &WorkingTree) -> Result<Self> {
        let dir = tempfile::tempdir().map_err(runtime)?;
        for path in tree.paths() {
            if path.starts_with('@')
                || !matches!(path.rsplit('.').next(), Some("rs" | "toml" | "py" | "whl" | "lock"))
                || path.split('/').any(|p| p == ".cargo")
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

    pub(super) fn resolve(&self, manifest: &str) -> Result<String> {
        let manifest = repo_path(manifest)?;
        if !self.0.path().join(manifest).is_file() {
            return Err(invalid(format!("missing staged resolver input {manifest}")));
        }
        let (prefix, name) = manifest.split_at(manifest.rfind('/').map_or(0, |i| i + 1));
        let (tool, args, output) = match name {
            "pyproject.toml" => ("uv", vec!["lock"], "uv.lock".to_string()),
            "Cargo.toml" => ("cargo", vec!["generate-lockfile"], "Cargo.lock".to_string()),
            _ if name.ends_with(".py") => ("uv", vec!["lock", "--script", name], format!("{name}.lock")),
            _ => return Err(invalid("unknown lockfile resolver")),
        };
        let dir = self.0.path().join(prefix);
        let status = Command::new(tool)
            .current_dir(&dir)
            .args(args)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .map_err(|_| invalid(format!("cannot run {tool}")))?;
        if !status.success() {
            return Err(invalid(format!("{tool} could not resolve {manifest}")));
        }
        let text = fs::read_to_string(dir.join(&output))
            .map_err(|_| invalid(format!("missing {output} after resolving {manifest}")))?;
        Ok(text)
    }
}
