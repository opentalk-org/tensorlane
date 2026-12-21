//! Import paths to files. Paths are relative to the importing file's package root; `@name/…`
//! switches to the package that `name` names in the importing package's `tl.toml`.

use crate::Project;
use crate::error::ResolveError;
use crate::files::{FileId, FileKind};
use crate::package::PackageId;

/// An import path split at its optional `@name/` prefix.
struct ImportPath<'a> {
    dep: Option<&'a str>,
    path: &'a str,
}

pub(crate) fn module(project: &Project, from: FileId, path: &str) -> Result<Vec<FileId>, ResolveError> {
    if !path.ends_with(".tlane") {
        return Err(ResolveError::WrongExtension { path: path.to_owned(), expected: ".tlane" });
    }
    let import = split(path)?;
    let package = target_package(project, from, import.dep)?;
    if !import.path.contains('*') {
        return project
            .files
            .find(package, import.path)
            .map(|file| vec![file])
            .ok_or_else(|| ResolveError::NoSuchFile { path: path.to_owned() });
    }
    let found: Vec<FileId> = project
        .modules(package)
        .filter(|&file| matches(import.path, project.file(file).path.as_str()))
        .collect();
    if found.is_empty() {
        return Err(ResolveError::NoMatches { pattern: path.to_owned() });
    }
    Ok(found)
}

pub(crate) fn leaf(project: &Project, from: FileId, path: &str) -> Result<FileId, ResolveError> {
    if !path.ends_with(".py") {
        return Err(ResolveError::WrongExtension { path: path.to_owned(), expected: ".py" });
    }
    let import = split(path)?;
    if import.path.contains('*') {
        return Err(ResolveError::InvalidPath { path: path.to_owned() });
    }
    let package = target_package(project, from, import.dep)?;
    project.files.find(package, import.path).ok_or_else(|| ResolveError::NoSuchFile { path: path.to_owned() })
}

/// Looks for `a/b.pyi`, `a/b/__init__.pyi`, `a/b.py` and `a/b/__init__.py` in the importing
/// package; stubs come first because they describe the types.
pub(crate) fn package(project: &Project, from: FileId, module: &str) -> Result<FileId, ResolveError> {
    let identifier = |part: &str| {
        part.bytes().next().is_some_and(|c| c.is_ascii_alphabetic() || c == b'_')
            && part.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'_')
    };
    if !module.split('.').all(identifier) {
        return Err(ResolveError::InvalidPath { path: module.to_owned() });
    }
    let package = project.file(from).package;
    if !project.package(package).python.pins(module) {
        return Err(ResolveError::UnpinnedPackage { module: module.to_owned() });
    }
    let base = module.replace('.', "/");
    [
        format!("{base}.pyi"),
        format!("{base}/__init__.pyi"),
        format!("{base}.py"),
        format!("{base}/__init__.py"),
    ]
    .iter()
    .find_map(|path| project.files.find(package, path))
    .filter(|&file| project.file(file).kind == FileKind::Python)
    .ok_or_else(|| ResolveError::NoPackageSource { module: module.to_owned() })
}

/// Rejects absolute paths, `.` and `..` segments and empty segments, then splits off `@name/`.
fn split(path: &str) -> Result<ImportPath<'_>, ResolveError> {
    let invalid = || ResolveError::InvalidPath { path: path.to_owned() };
    let (dep, inner) = match path.strip_prefix('@') {
        Some(rest) => rest.split_once('/').map(|(dep, inner)| (Some(dep), inner)).ok_or_else(invalid)?,
        None => (None, path),
    };
    if dep.is_some_and(str::is_empty) || inner.split('/').any(|part| matches!(part, "" | "." | "..")) {
        return Err(invalid());
    }
    Ok(ImportPath { dep, path: inner })
}

/// The package an import path points into: the importer's own, or one of its dependencies.
fn target_package(project: &Project, from: FileId, dep: Option<&str>) -> Result<PackageId, ResolveError> {
    let importer = project.package(project.file(from).package);
    let Some(name) = dep else { return Ok(importer.id) };
    importer
        .deps
        .iter()
        .find(|(dep, _)| dep.as_str() == name)
        .map(|(_, &id)| id)
        .ok_or_else(|| ResolveError::UnknownDependency { name: name.to_owned() })
}

/// Whether `path` matches `pattern`, where `*` matches any characters within one segment.
fn matches(pattern: &str, path: &str) -> bool {
    let (patterns, parts): (Vec<_>, Vec<_>) = (pattern.split('/').collect(), path.split('/').collect());
    patterns.len() == parts.len()
        && patterns.iter().zip(&parts).all(|(p, s)| segment_matches(p.as_bytes(), s.as_bytes()))
}

fn segment_matches(pattern: &[u8], text: &[u8]) -> bool {
    match pattern.split_first() {
        None => text.is_empty(),
        Some((b'*', rest)) => (0..=text.len()).any(|skip| segment_matches(rest, &text[skip..])),
        Some((c, rest)) => text.split_first().is_some_and(|(t, text)| t == c && segment_matches(rest, text)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn globs_match_within_one_segment() {
        assert!(matches("models/*.tlane", "models/bge.tlane"));
        assert!(matches("*/x.tlane", "a/x.tlane"));
        assert!(matches("a*b*.tlane", "ab.tlane") && matches("a*b*.tlane", "axxbyy.tlane"));
        assert!(!matches("models/*.tlane", "models/sub/bge.tlane"));
        assert!(!matches("models/*.tlane", "models/bge.py"));
        assert!(!matches("*.tlane", "models/bge.tlane"));
    }
}
