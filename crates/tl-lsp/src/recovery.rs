//! Static help for incomplete documents. Neither the live graph nor refactors
//! can see these tables. Reuse the same immutable overlay for checked renames.
use super::{Map, Result, Set, SourceMap, Vfs, syntax};

pub(super) struct Changes<'a> {
    pub base: &'a dyn Vfs,
    pub edits: Map<String, String>,
}

impl Vfs for Changes<'_> {
    fn paths(&self) -> Vec<String> {
        self.base.paths()
    }
    fn ensure_current(&self) -> Result<()> {
        self.base.ensure_current()
    }
    fn read(&self, path: &str) -> Result<Vec<u8>> {
        match self.edits.get(path) {
            Some(data) => Ok(data.as_bytes().to_vec()),
            None => self.base.read(path),
        }
    }
}

/// Discard incomplete statements, keeping byte offsets of complete ones intact.
/// We only attempt this if the original check stopped *before* type checking.
/// Do not infer extra tokens, execute a pipeline or use the previous document.
pub(super) fn schemas<S: tl_lang::SqlLogicalValidator>(
    frontend: &mut tl_lang::Frontend<S>,
    vfs: &dyn Vfs,
    findings: &[tl_lang::Diagnostic],
) -> Result<SourceMap> {
    let mut changes = Changes { base: vfs, edits: Map::new() };
    for d in findings.iter().filter(|d| d.severity == tl_lang::Severity::Error) {
        vfs.ensure_current()?;
        if d.code != "syntax" || !d.file.ends_with(".tlane") || d.file.starts_with('@') {
            return Ok(SourceMap::default());
        }
        let src = vfs.text(&d.file)?;
        let prefix = lexable(&src);
        let mut bytes = vec![b' '; src.len()];
        for (span, _) in syntax::sections(prefix, &mut Set::new())? {
            bytes[span.clone()].copy_from_slice(&src.as_bytes()[span]);
        }
        changes.edits.insert(d.file.clone(), String::from_utf8(bytes).map_err(super::runtime)?);
    }
    if changes.edits.is_empty() {
        return Ok(SourceMap::default());
    }
    let mut partial = SourceMap::default();
    let check = frontend.check_with(&changes, &mut |observed| {
        if let tl_lang::Observed::Partial(names) = observed {
            partial = *names;
        }
    })?;
    vfs.ensure_current()?;
    Ok(check.compilation.map_or(partial, |c| c.names))
}

pub(super) fn lexable(src: &str) -> &str {
    match syntax::lex(src) {
        Ok(_) => src,
        Err(err) => &src[..tl_syntax::syntax_offset(src, &err.to_string())],
    }
}
