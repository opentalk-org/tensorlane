//! What the syntax tree of a module does not show: the submodules a star
//! import loads, and the escapes the parser cannot represent.
use super::{Expr, Module, Set, Stmt, reach::Reach};

/// Names a package offers to `import *`, each of which can be a submodule.
pub(super) enum Offered {
    Named(Set<String>),
    /// `__all__` is computed, so it may name any submodule.
    Any,
}

impl Module {
    /// `None` without `__all__`: a star import then loads no submodule.
    pub(super) fn offered(&self) -> Option<Offered> {
        const ALL: &str = "__all__";
        let mut found = None;
        for part in &self.parts {
            let uses = [&part.binds, &part.sets, &part.refs].iter().any(|names| names.contains(ALL));
            if !uses && part.label.as_deref() != Some(ALL) {
                continue;
            }
            let names = match &self.suite[part.stmt_idx] {
                Stmt::Assign(a) => strings(&a.value),
                Stmt::AnnAssign(a) => a.value.as_deref().and_then(strings),
                _ => None,
            };
            found = Some(match names {
                Some(names) if found.is_none() => Offered::Named(names),
                _ => Offered::Any,
            });
        }
        found
    }

    /// `from __future__ import annotations` changes how every definition of
    /// its module is compiled, and no code reads the name it binds.
    pub(super) fn with_future<'a>(&'a self, reach: &mut Reach<'a>) {
        for part in self.parts.iter().filter(|part| part.top_level_import) {
            let future = part.import_indices.iter().any(|&index| self.imports[index].module == "__future__");
            if future && !reach.parts.iter().any(|known| std::ptr::eq(*known, part)) {
                reach.parts.push(part);
                reach.imports.extend(&part.import_indices);
            }
        }
    }
}

fn strings(expr: &Expr) -> Option<Set<String>> {
    let items = match expr {
        Expr::List(list) => &list.elts,
        Expr::Tuple(tuple) => &tuple.elts,
        _ => return None,
    };
    let text = |item: &Expr| match item {
        Expr::Constant(c) => c.value.as_str().cloned(),
        _ => None,
    };
    items.iter().map(text).collect()
}

/// The parser reads every surrogate escape (`"\ud83c"`) as U+FFFD. List what
/// the source of such a statement wrote instead.
pub(super) fn surrogates(source: &str) -> String {
    let mut found = String::new();
    for (at, c) in source.char_indices() {
        let digits = match (c, source.as_bytes().get(at + 1)) {
            ('\u{fffd}', _) => {
                found.push_str("fffd ");
                continue;
            }
            ('\\', Some(b'u')) => 4,
            ('\\', Some(b'U')) => 8,
            _ => continue,
        };
        let code = source.get(at + 2..at + 2 + digits).and_then(|hex| u32::from_str_radix(hex, 16).ok());
        if let Some(code) = code.filter(|code| matches!(code, 0xD800..=0xDFFF | 0xFFFD)) {
            found.push_str(&format!("{code:x} "));
        }
    }
    found
}
