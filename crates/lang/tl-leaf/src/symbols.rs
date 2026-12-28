//! Locate declarations and their literal docstrings in already parsed sources.
use super::{Sources, rust};

/// Return only a literal docstring from the already parsed module.
pub(crate) fn docstring(sources: &Sources<'_>, file: &str, name: &str) -> Option<String> {
    use rustpython_ast::{Constant, Expr, Stmt};
    if !file.ends_with(".py") && !file.ends_with(".pyi") {
        return None;
    }
    sources.python(file).ok()?.suite.iter().find_map(|s| {
        let body = match s {
            Stmt::ClassDef(c) if c.name.as_str() == name => &c.body,
            Stmt::FunctionDef(f) if f.name.as_str() == name => &f.body,
            Stmt::AsyncFunctionDef(f) if f.name.as_str() == name => &f.body,
            _ => return None,
        };
        let Stmt::Expr(e) = body.first()? else { return None };
        let Expr::Constant(c) = e.value.as_ref() else { return None };
        let Constant::Str(text) = &c.value else { return None };
        Some(text.trim().chars().take(2048).collect())
    })
}

/// Locate an operation declaration in the parsed source, including signatures
/// rejected by the type checker.
pub fn symbol_offset(sources: &Sources<'_>, file: &str, name: &str) -> Option<usize> {
    symbol_span(sources, file, name).map(|range| range.start)
}

pub fn symbol_span(sources: &Sources<'_>, file: &str, name: &str) -> Option<std::ops::Range<usize>> {
    use rustpython_ast::{Ranged, Stmt};
    let text = sources.text(file).ok()?;
    if file.ends_with(".rs") {
        let start = rust::symbol_offset(sources.rust(file).ok()?, text, name)?;
        return Some(start..start + name.len());
    }
    sources.python(file).ok()?.suite.iter().find_map(|stmt| {
        let prefix = match stmt {
            Stmt::FunctionDef(f) if f.name.as_str() == name => "def",
            Stmt::AsyncFunctionDef(f) if f.name.as_str() == name => "def",
            Stmt::ClassDef(c) if c.name.as_str() == name => "class",
            _ => return None,
        };
        let start = stmt.start().to_usize();
        let body = &text[start..stmt.end().to_usize()];
        let after = body.split_once(prefix)?.1.trim_start();
        after.starts_with(name).then_some(start + body.len() - after.len()..stmt.end().to_usize())
    })
}
