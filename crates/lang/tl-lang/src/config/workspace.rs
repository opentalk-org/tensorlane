//! A project captures only its own directory, so a package manifest cannot
//! take settings from a Cargo or uv workspace declared above it: a worker
//! would never receive that workspace.
use tl_core::{Result, invalid};
use tl_source::Vfs;

/// Whether any table of the manifest says `workspace = true`, as Cargo's
/// inherited fields and uv's workspace sources do, or the package names a
/// workspace root elsewhere.
fn inherits(value: &toml::Value) -> bool {
    match value {
        toml::Value::Table(table) => {
            table.get("workspace").is_some_and(|flag| flag.as_bool() == Some(true))
                || table.get("package").and_then(|package| package.get("workspace")).is_some()
                || table.values().any(inherits)
        }
        toml::Value::Array(items) => items.iter().any(inherits),
        _ => false,
    }
}

/// Whether the manifest is itself a workspace root.
fn declares(name: &str, table: &toml::Value) -> bool {
    match name {
        "Cargo.toml" => table.get("workspace").is_some_and(toml::Value::is_table),
        _ => table.get("tool").and_then(|tool| tool.get("uv")).and_then(|uv| uv.get("workspace")).is_some(),
    }
}

/// Reject a `Cargo.toml` or `pyproject.toml` whose workspace root is not a
/// manifest of the project at or above its own directory.
pub fn inherited_workspace(vfs: &dyn Vfs) -> Result<()> {
    let paths = vfs.paths();
    // Invalid TOML is the package resolver's diagnostic, not this one's.
    let table = |file: &str| vfs.text(file).ok().and_then(|text| toml::from_str::<toml::Value>(&text).ok());
    for file in paths.iter().filter(|path| !path.starts_with('@')) {
        let (dir, name) = file.rsplit_once('/').map_or(("", file.as_str()), |(dir, name)| (dir, name));
        if !matches!(name, "Cargo.toml" | "pyproject.toml") || !table(file).is_some_and(|t| inherits(&t)) {
            continue;
        }
        let mut above = Some(dir);
        let mut rooted = false;
        while let Some(dir) = above {
            let candidate = if dir.is_empty() { name.to_owned() } else { format!("{dir}/{name}") };
            rooted |= paths.contains(&candidate) && table(&candidate).is_some_and(|t| declares(name, &t));
            above = (!dir.is_empty()).then(|| dir.rsplit_once('/').map_or("", |(parent, _)| parent));
        }
        if !rooted {
            return Err(invalid(format!(
                "{file} inherits from a workspace above the project root, which a project never captures. \
                 Declare the workspace inside the project, or share the code as a same-repository mount: \
                 [deps] <alias> = {{ path = \"<directory>\" }}"
            )));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::inherited_workspace;
    use tl_source::InMemoryVfs;

    fn check(files: &[(&str, &str)]) -> Result<(), String> {
        let mut vfs = InMemoryVfs::default();
        for (path, text) in files {
            vfs.add(path, text.as_bytes());
        }
        inherited_workspace(&vfs).map_err(|e| e.to_string())
    }

    #[test]
    fn a_workspace_above_the_project_is_rejected_and_one_inside_is_not() {
        let member = "[package]\nname = \"ops\"\nversion.workspace = true\n";
        let error = check(&[("ops/Cargo.toml", member)]).unwrap_err();
        assert!(error.contains("ops/Cargo.toml") && error.contains("{ path ="), "{error}");
        check(&[("ops/Cargo.toml", member), ("Cargo.toml", "[workspace]\nmembers = [\"ops\"]\n")]).unwrap();
        // A sibling's workspace is not above this package.
        assert!(check(&[("ops/Cargo.toml", member), ("lib/Cargo.toml", "[workspace]\n")]).is_err());
        assert!(check(&[("Cargo.toml", "[package]\nname = \"a\"\nworkspace = \"../..\"\n")]).is_err());
        assert!(check(&[("Cargo.toml", "[package]\nname = \"a\"\n[lints]\nworkspace = true\n")]).is_err());
        check(&[("Cargo.toml", "[package]\nname = \"a\"\nversion = \"1.0.0\"\n")]).unwrap();

        let uv = "[project]\nname = \"a\"\n[tool.uv.sources]\nshared = { workspace = true }\n";
        assert!(check(&[("pyproject.toml", uv)]).unwrap_err().contains("pyproject.toml"));
        let root = format!("{uv}[tool.uv.workspace]\nmembers = [\"shared\"]\n");
        check(&[("pyproject.toml", &root)]).unwrap();
        check(&[
            ("pkg/pyproject.toml", uv),
            ("pyproject.toml", "[tool.uv.workspace]\nmembers = [\"pkg\"]\n"),
        ])
        .unwrap();
        // A dependency's own packages are its repository's concern.
        check(&[("@dep/Cargo.toml", member)]).unwrap();
    }
}
