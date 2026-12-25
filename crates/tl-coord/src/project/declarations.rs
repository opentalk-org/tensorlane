//! The tables, columns and operations a commit's archived source declares,
//! for indexes across projects that have no open owner. The source compiles
//! through the same path as the Workbench editor of a commit
//! ([`super::preview::archived`]); only names and locations leave here.
use std::path::Path;
use tl_core::Result;
use tl_run::GitRevision;

/// Source files larger than this are not read for definition lines.
const TEXT_LIMIT: u64 = 8 << 20;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DeclarationKind {
    Table,
    Op,
}

/// One declared name and where its definition starts.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Declaration {
    pub kind: DeclarationKind,
    /// `file:name`, as `tl` selectors and SQL table names spell it.
    pub name: String,
    /// Table columns in declaration order; empty for operations.
    pub columns: Vec<String>,
    pub path: String,
    /// 0-based line of the definition, when the source locates it.
    pub line: Option<usize>,
}

/// Compile the source of `git_sha` from the Git repository at `repository`.
/// A commit built with dependency overrides or from an offline origin needs
/// its owner's archives; callers skip those.
pub fn archived_declarations(repository: &Path, git_sha: &str) -> Result<Vec<Declaration>> {
    let repo = tl_repo::GitRepository::open(repository)?;
    let compiled = super::preview::archived(&repo, GitRevision::parse(git_sha)?)?;
    let names = &compiled.current.names;
    let source = &compiled.source;
    let mut texts = tl_core::Map::<String, Option<String>>::new();
    let mut line_at = |path: &str, find: &dyn Fn(&str) -> Option<usize>| -> Option<usize> {
        let text = texts.entry(path.to_owned()).or_insert_with(|| {
            let mut bytes = Vec::new();
            source.copy_file(path, TEXT_LIMIT, &mut bytes).ok()?;
            String::from_utf8(bytes).ok()
        });
        let text = text.as_deref()?;
        find(text)
    };
    let offset_line = |offset: usize| move |text: &str| Some(text.get(..offset)?.matches('\n').count());
    let mut out = Vec::new();
    for (name, table) in &names.tables {
        if names.unresolved.contains(name) {
            continue;
        }
        let Some((file, _)) = name.split_once(':') else { continue };
        let (path, line) = match names.definitions.get(name) {
            Some((path, offset)) => (path.clone(), line_at(path, &offset_line(*offset))),
            None => (file.to_owned(), None),
        };
        let columns =
            table.schema.iter().map(|f| f.name.clone()).filter(|c| !table.temp.contains(c)).collect();
        out.push(Declaration { kind: DeclarationKind::Table, name: name.clone(), columns, path, line });
    }
    for name in names.ops.keys() {
        let Some((file, symbol)) = name.split_once(':') else { continue };
        let line = match names.definitions.get(name) {
            Some((path, offset)) if path == file => line_at(path, &offset_line(*offset)),
            // Python and Rust operations: the line that defines the symbol.
            _ => line_at(file, &|text: &str| {
                text.lines().position(|l| {
                    let l = l.trim_start();
                    let l = l.strip_prefix("async ").unwrap_or(l);
                    l.strip_prefix("def ")
                        .or_else(|| l.strip_prefix("pub fn "))
                        .or_else(|| l.strip_prefix("fn "))
                        .is_some_and(|rest| {
                            rest.starts_with(symbol)
                                && !rest[symbol.len()..]
                                    .starts_with(|c: char| c.is_alphanumeric() || c == '_')
                        })
                })
            }),
        };
        out.push(Declaration {
            kind: DeclarationKind::Op,
            name: name.clone(),
            columns: Vec::new(),
            path: file.to_owned(),
            line,
        });
    }
    Ok(out)
}
