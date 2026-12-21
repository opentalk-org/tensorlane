use crate::package::PackageId;
use manifest::RepoPath;
use std::collections::BTreeMap;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct FileId(u32);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FileKind {
    /// `tl.toml`, `tl.local.toml`, `tl.lock` or the Python lockfile.
    Manifest,
    /// A `.tlane` file.
    Module,
    /// A `.py` or `.pyi` file.
    Python,
}

#[derive(Debug)]
pub struct SourceFile {
    pub package: PackageId,
    /// Relative to the package root.
    pub path: RepoPath,
    pub kind: FileKind,
    pub text: String,
    pub lines: LineIndex,
}

/// Byte offsets of line starts, for turning spans into lines and columns.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LineIndex {
    starts: Vec<usize>,
}

impl LineIndex {
    pub fn new(text: &str) -> Self {
        let lines = text.bytes().enumerate().filter(|&(_, b)| b == b'\n').map(|(i, _)| i + 1);
        Self { starts: std::iter::once(0).chain(lines).collect() }
    }

    /// The 1-based line and character column of byte `offset` in `text`.
    pub fn position(&self, text: &str, offset: usize) -> (usize, usize) {
        let mut offset = offset.min(text.len());
        while !text.is_char_boundary(offset) {
            offset -= 1;
        }
        let line = self.starts.partition_point(|&start| start <= offset);
        let start = self.starts.get(line.saturating_sub(1)).copied().unwrap_or(0);
        (line, text[start..offset].chars().count() + 1)
    }
}

/// Every file loaded across all packages, indexed by `FileId`.
#[derive(Debug, Default)]
pub(crate) struct Files {
    files: Vec<SourceFile>,
    by_path: BTreeMap<(PackageId, RepoPath), FileId>,
}

impl Files {
    pub(crate) fn add(&mut self, package: PackageId, path: RepoPath, kind: FileKind, text: String) -> FileId {
        let id = FileId(u32::try_from(self.files.len()).unwrap_or(u32::MAX));
        self.by_path.insert((package, path.clone()), id);
        let lines = LineIndex::new(&text);
        self.files.push(SourceFile { package, path, kind, text, lines });
        id
    }

    pub(crate) fn get(&self, id: FileId) -> &SourceFile {
        &self.files[id.0 as usize]
    }

    /// The file at `path` in `package`.
    pub(crate) fn find(&self, package: PackageId, path: &str) -> Option<FileId> {
        let path = RepoPath::try_from(path.to_owned()).ok()?;
        self.by_path.get(&(package, path)).copied()
    }
}

/// The kind of a discovered file, or `None` for files a package does not load as source.
pub(crate) fn kind_of(path: &RepoPath) -> Option<FileKind> {
    let path = path.as_str();
    if path.ends_with(".tlane") {
        Some(FileKind::Module)
    } else if path.ends_with(".py") || path.ends_with(".pyi") {
        Some(FileKind::Python)
    } else {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn line_index_positions() {
        let text = "ab\ncé\n\nd";
        let lines = LineIndex::new(text);
        let at = |offset| lines.position(text, offset);
        assert_eq!([at(0), at(1), at(2)], [(1, 1), (1, 2), (1, 3)]);
        assert_eq!([at(3), at(4), at(6)], [(2, 1), (2, 2), (2, 3)]);
        assert_eq!([at(7), at(8), at(9)], [(3, 1), (4, 1), (4, 2)]);
        // Inside `é` and past the end clamp to the nearest valid position.
        assert_eq!([at(5), at(100)], [(2, 2), (4, 2)]);
    }
}
