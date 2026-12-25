//! Source changes between two archived revisions, as `tl diff` reports them:
//! Git's own diff of the project sources. The full patch (`tl diff`), the
//! changed-file list and one file's hunks (Workbench Changes) are three
//! readings of one `git diff-tree` invocation, so they can never disagree.
use crate::{
    GitRepository,
    git::{command, git, utf8},
};
use std::{
    io::{BufRead, BufReader, Read},
    process::Stdio,
};
use tl_core::{Result, invalid, runtime};
use tl_run::GitRevision;

/// The tree of a commit with no parent: every file of the other side is added.
pub const EMPTY_TREE: &str = "4b825dc642cb6eb9a060e54bf8d69288fbee4904";
/// The files `tl diff` compares: the project sources and their manifests.
/// `top` anchors a pattern at the root of the archived tree. Git would
/// otherwise prefix it with the directory the project has in its checkout.
const SOURCES: [&str; 5] = [":(top)*.tlane", ":(top)*.py", ":(top)*.rs", ":(top)*.toml", ":(top)*.lock"];
/// Rename detection, as `git diff` does by default.
const OPTIONS: [&str; 5] = ["-r", "-M", "--no-color", "--no-ext-diff", "--no-textconv"];
const LINE: u64 = 128 * 1024;
mod words;

/// One changed source file. `status` is Git's letter: M, A, D, R or T.
/// Line counts are `None` for a binary file.
#[derive(Debug, Clone, PartialEq)]
pub struct ChangedFile {
    pub path: String,
    pub old_path: Option<String>,
    pub status: char,
    pub added: Option<u64>,
    pub removed: Option<u64>,
}

/// A unified hunk, or a piece of one when a page ends inside it. Each line
/// keeps its marker: ' ' context, '-' old side, '+' new side, '\' a note.
#[derive(Debug, Clone, PartialEq)]
pub struct Hunk {
    pub old_start: u64,
    pub new_start: u64,
    pub lines: Vec<String>,
    /// Changed words inside paired `-`/`+` lines (see `words`).
    pub words: words::Words,
}

/// A page of one file's hunks; `next` is the body line to continue from.
#[derive(Debug, Default, PartialEq)]
pub struct Patch {
    pub binary: bool,
    pub hunks: Vec<Hunk>,
    pub next: Option<u64>,
}

/// One side's file content, when it exists there and is small UTF-8 text.
#[derive(Debug, PartialEq)]
pub enum Content {
    Absent,
    Text(String),
    /// Binary or larger than the cap: only hunks can show it.
    Opaque {
        bytes: u64,
    },
}

impl GitRepository {
    /// `tl diff`'s source section: the whole patch, line by line.
    pub fn compare_revisions(
        &self,
        revisions: [GitRevision; 2],
        other: &Self,
        mut emit: impl FnMut(String) -> Result<()>,
    ) -> Result<()> {
        self.diff_tree(&revisions, other, &["-p"], &SOURCES.map(String::from), b'\n', |line| {
            emit(String::from_utf8(line.to_vec()).map_err(|_| invalid("source diff is not UTF-8"))?)?;
            Ok(true)
        })
    }

    /// Every changed file with line counts, sources or not: at most `limit`,
    /// and whether more changed. Which of them can change results is the
    /// compiler's call (`tensorlane/fileRoles`), not a path pattern's.
    pub fn changed_files(
        &self,
        revisions: [GitRevision; 2],
        other: &Self,
        limit: usize,
    ) -> Result<(Vec<ChangedFile>, bool)> {
        // With `-z`, `--raw` lists every file (`:modes oids status`, then one
        // path or, for a rename, two), and `--numstat` follows in the same
        // order (`added\tremoved\tpath`, or `added\tremoved\t` then two paths).
        let mut files = Vec::new();
        let mut total = 0;
        // A raw entry awaiting its paths: status, paths left, old path.
        let mut raw = None::<(char, u8, Option<String>)>;
        // Paths of a rename's numstat entry still to skip, and entries counted.
        let (mut renamed, mut counted) = (0u8, 0usize);
        self.diff_tree(&revisions, other, &["--raw", "--numstat", "-z"], &[], 0, |item| {
            let item = utf8(item.strip_suffix(b"\0").unwrap_or(item))?;
            if let Some((status, left, old)) = raw.as_mut() {
                *left -= 1;
                if *left > 0 {
                    // The first of a rename's two paths is the old one.
                    *old = Some(item.into());
                    return Ok(true);
                }
                total += 1;
                if files.len() < limit {
                    let (status, old_path) = (*status, old.take());
                    files.push(ChangedFile {
                        path: item.into(),
                        old_path,
                        status,
                        added: None,
                        removed: None,
                    });
                }
                raw = None;
                return Ok(true);
            }
            if renamed > 0 {
                renamed -= 1;
                return Ok(true);
            }
            if let Some(header) = item.strip_prefix(':') {
                let status = header.rsplit(' ').next().and_then(|s| s.chars().next());
                let status = status.ok_or_else(|| invalid("unexpected Git raw diff"))?;
                raw = Some((status, if matches!(status, 'R' | 'C') { 2 } else { 1 }, None));
                return Ok(true);
            }
            let mut fields = item.splitn(3, '\t');
            let mut count = || fields.next().ok_or_else(|| invalid("unexpected Git numstat"));
            // A binary file counts as `-`.
            let (added, removed, path) = (count()?.parse().ok(), count()?.parse().ok(), count()?);
            if let Some(file) = files.get_mut(counted) {
                (file.added, file.removed) = (added, removed);
            }
            counted += 1;
            if path.is_empty() {
                renamed = 2;
            }
            Ok(true)
        })?;
        Ok((files, total > limit))
    }

    /// The hunks of one file (and its old path when renamed), skipping
    /// `from` body lines and stopping after about `lines` more.
    pub fn file_patch(
        &self,
        revisions: [GitRevision; 2],
        other: &Self,
        paths: &[&str],
        from: u64,
        lines: u64,
    ) -> Result<Patch> {
        let specs: Vec<String> = paths.iter().map(|p| format!(":(top,literal){p}")).collect();
        let mut patch = Patch::default();
        let (mut body, mut taken) = (0u64, 0u64);
        // Position in the current hunk: the next old and new line numbers.
        let (mut old, mut new) = (0u64, 0u64);
        // `open`: the last returned hunk takes the next body line.
        let (mut open, mut headers) = (false, true);
        self.diff_tree(&revisions, other, &["-p"], &specs, b'\n', |line| {
            let line = String::from_utf8_lossy(line.strip_suffix(b"\n").unwrap_or(line)).into_owned();
            if let Some(header) = line.strip_prefix("@@ -") {
                (old, new) = hunk_starts(header)?;
                (open, headers) = (false, false);
                return Ok(true);
            }
            // File headers (`diff --git`, modes, `---`/`+++`) before its first hunk.
            headers |= line.starts_with("diff --git ");
            if headers {
                patch.binary |= line.starts_with("Binary files ") || line == "GIT binary patch";
                return Ok(true);
            }
            if !matches!(line.as_bytes().first(), Some(b' ' | b'-' | b'+' | b'\\')) {
                return Err(invalid("unexpected Git patch line"));
            }
            let (here_old, here_new) = (old, new);
            match line.as_bytes()[0] {
                b' ' => (old, new) = (old + 1, new + 1),
                b'-' => old += 1,
                b'+' => new += 1,
                _ => {}
            }
            body += 1;
            if body <= from {
                return Ok(true);
            }
            if taken >= lines {
                patch.next = Some(body - 1);
                return Ok(false);
            }
            taken += 1;
            if !open {
                patch.hunks.push(Hunk {
                    old_start: here_old,
                    new_start: here_new,
                    lines: Vec::new(),
                    words: Vec::new(),
                });
                open = true;
            }
            patch.hunks.last_mut().unwrap().lines.push(line);
            Ok(true)
        })?;
        for hunk in &mut patch.hunks {
            hunk.words = words::words(&hunk.lines);
        }
        Ok(patch)
    }

    /// A file's text at `revision`, when it is UTF-8 of at most `cap` bytes.
    pub fn content(&self, revision: &GitRevision, path: &str, cap: u64) -> Result<Content> {
        let name = format!("{}:{path}", revision.as_str());
        let found =
            crate::git::output(command(&self.root).args(["rev-parse", "--verify", "--quiet", &name]))?;
        if !found.status.success() {
            return Ok(Content::Absent);
        }
        let oid = utf8(&found.stdout)?.trim_end().to_owned();
        let bytes =
            utf8(&git(&self.root, &["cat-file", "-s", &oid])?)?.trim_end().parse().map_err(runtime)?;
        if bytes > cap {
            return Ok(Content::Opaque { bytes });
        }
        let data = git(&self.root, &["cat-file", "blob", &oid])?;
        Ok(match String::from_utf8(data) {
            Ok(text) if !text.contains('\0') => Content::Text(text),
            _ => Content::Opaque { bytes },
        })
    }

    /// Run `git diff-tree` over two tree-ish revisions, splitting its output
    /// at `delimiter`. `emit` returns false to stop early. Revisions of two
    /// archives (an offline mirror) are read through a temporary alternate.
    fn diff_tree(
        &self,
        [a, b]: &[GitRevision; 2],
        other: &Self,
        args: &[&str],
        paths: &[String],
        delimiter: u8,
        mut emit: impl FnMut(&[u8]) -> Result<bool>,
    ) -> Result<()> {
        let mut diff = command(&self.root);
        if self.common != other.common {
            // Only these two verified archives participate. No repository
            // configuration or persistent object references are changed.
            tree_ish(&self.root, a)?;
            tree_ish(&other.root, b)?;
            let objects = std::env::join_paths([other.common.join("objects")]).map_err(runtime)?;
            diff.env("GIT_ALTERNATE_OBJECT_DIRECTORIES", objects);
        }
        let mut child = diff
            .arg("diff-tree")
            .args(OPTIONS)
            .args(args)
            .args([a.as_str(), b.as_str(), "--"])
            .args(paths)
            .stdout(Stdio::piped())
            .spawn()
            .map_err(runtime)?;
        let mut reader = BufReader::new(child.stdout.take().unwrap());
        let mut stopped = false;
        let result = (|| {
            loop {
                let mut item = Vec::new();
                let bytes = reader.by_ref().take(LINE).read_until(delimiter, &mut item).map_err(runtime)?;
                if bytes == 0 {
                    return Ok(());
                }
                if bytes as u64 == LINE {
                    return Err(invalid("source diff line exceeds frame budget"));
                }
                if !emit(&item)? {
                    stopped = true;
                    return Ok(());
                }
            }
        })();
        if result.is_err() || stopped {
            let _ = child.kill();
        }
        let status = child.wait().map_err(runtime)?;
        result?;
        if !stopped && !status.success() {
            return Err(invalid("cannot compare archived Git revisions"));
        }
        Ok(())
    }
}

/// `-a,b +c,d @@ …` → the first old and new line numbers (1-based).
fn hunk_starts(header: &str) -> Result<(u64, u64)> {
    let bad = || invalid("unexpected Git hunk header");
    let (old, rest) = header.split_once(" +").ok_or_else(bad)?;
    let new = rest.split_once(" @@").ok_or_else(bad)?.0;
    let start = |range: &str| -> Result<u64> {
        let (start, len) = range.split_once(',').unwrap_or((range, "1"));
        let (start, len): (u64, u64) = (start.parse().map_err(|_| bad())?, len.parse().map_err(|_| bad())?);
        // An empty side names the line before the hunk; its next line follows it.
        Ok(if len == 0 { start + 1 } else { start })
    };
    Ok((start(old)?, start(new)?))
}

/// A revision another archive supplies must be a commit or a tree there.
fn tree_ish(root: &std::path::Path, oid: &GitRevision) -> Result<()> {
    match utf8(&git(root, &["cat-file", "-t", oid.as_str()])?)?.trim_end() {
        "commit" | "tree" => Ok(()),
        _ => Err(invalid("expected a Git commit or tree")),
    }
}
