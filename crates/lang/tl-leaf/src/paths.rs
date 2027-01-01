//! Resolve source-relative references inside the owning repository, using only virtual paths.
use super::{Result, basename, invalid, parent, repo_path, root};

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

/// Whether a source names a URL with a host, which is no path.
pub(crate) fn remote(source: &str) -> bool {
    source.split_once("://").is_some_and(|(scheme, _)| {
        scheme.starts_with(|c: char| c.is_ascii_alphabetic())
            && scheme.bytes().all(|c| c.is_ascii_alphanumeric() || b"+.-".contains(&c))
    })
}

/// Whether a text is a `file:` URL or has one in it, as in `git+file:/x` and `name @ file:/x`.
pub(crate) fn file_url(text: &str) -> bool {
    let text = text.to_ascii_lowercase();
    text.trim_start().starts_with("file:")
        || text.contains("file://")
        || text.match_indices("file:").any(|(at, scheme)| {
            !text[..at].ends_with(|c: char| c.is_ascii_alphanumeric())
                && text[at + scheme.len()..].chars().next().is_some_and(|c| !c.is_whitespace())
        })
}

/// A source on this machine stays in the repository of the file that names it.
pub(crate) fn contained(file: &str, source: &str) -> Result<()> {
    if source.starts_with(['/', '~']) || file_url(source) {
        return Err(invalid(format!("{file}: path escapes repository: {source}")));
    }
    resolve(file, source).map(|_| ())
}

/// A conda channel is a name, a URL or a directory. A name is also a path inside the repository.
fn validate_channel(file: &str, channel: &toml::Value) -> Result<()> {
    match channel.as_str() {
        Some(channel) if !remote(channel) => contained(file, channel),
        _ => Ok(()),
    }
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
                    // In pixi.toml this is a conda build string or a task's command.
                    && !(key == "build" && basename(file) == "pixi.toml")
                {
                    contained(file, path)?;
                }
                if key == "members"
                    && let Some(members) = sub.as_array()
                {
                    for member in members.iter().filter_map(toml::Value::as_str) {
                        contained(file, member)?;
                    }
                }
                if basename(file) == "pixi.toml" {
                    match (key.as_str(), sub) {
                        ("channel", channel) => validate_channel(file, channel)?,
                        ("channels", toml::Value::Array(channels)) => {
                            channels.iter().try_for_each(|channel| validate_channel(file, channel))?;
                        }
                        _ => {}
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
        toml::Value::String(s) if file_url(s) => {
            return Err(invalid("file: dependency outside the repository"));
        }
        _ => {}
    }
    Ok(())
}
