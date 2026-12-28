//! Resolve source-relative references inside the owning repository, using only virtual paths.
use super::{Result, invalid, parent, repo_path, root};

/// A dependency mount is a separate repository. No sequence of parent components
/// can leave it, even if a later path component would appear to re-enter it.
pub(super) fn resolve(file: &str, relative: &str) -> Result<String> {
    let mount = root(file);
    let mut path = parent(file).strip_prefix(mount).unwrap().trim_end_matches('/').to_owned();
    for component in relative.trim_end_matches('/').split('/') {
        match component {
            "." => continue,
            ".." => {
                if path.is_empty() {
                    return Err(invalid(format!("{file}: path escapes repository: {relative}")));
                }
                path.truncate(path.rfind('/').unwrap_or(0));
            }
            name => {
                repo_path(name).map_err(|e| e.context(file))?;
                if path.is_empty() && name.starts_with('@') {
                    return Err(invalid(format!("{file}: path crosses repository mount: {relative}")));
                }
                if !path.is_empty() {
                    path.push('/');
                }
                path.push_str(name);
            }
        }
    }
    Ok(format!("{mount}{path}"))
}

pub(crate) fn validate_manifest(file: &str, value: &toml::Value) -> Result<()> {
    match value {
        toml::Value::Table(table) => {
            for (key, sub) in table {
                if matches!(
                    key.as_str(),
                    "path" | "directory" | "editable" | "virtual" | "build" | "workspace"
                ) && let Some(path) = sub.as_str()
                    && path != "."
                {
                    resolve(file, path)?;
                }
                if key == "members"
                    && let Some(members) = sub.as_array()
                {
                    for member in members.iter().filter_map(toml::Value::as_str) {
                        resolve(file, member)?;
                    }
                }
                validate_manifest(file, sub)?;
            }
        }
        toml::Value::Array(items) => {
            for sub in items {
                validate_manifest(file, sub)?;
            }
        }
        toml::Value::String(s) if s.to_ascii_lowercase().contains("file://") => {
            return Err(invalid("file:// dependency outside the repository"));
        }
        _ => {}
    }
    Ok(())
}
