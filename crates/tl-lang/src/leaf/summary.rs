//! Statement boundaries for the Workbench. Keep syntax inspection in the
//! compiler, including Python UTF-8 byte ranges and Rust macro token trees.
use super::{Result, invalid};
use quote::ToTokens;
use rustpython_ast::{self as ast, Ranged};
use rustpython_parser::Parse;

fn python(text: &str, path: &str, symbol: &str) -> Result<Option<String>> {
    let source = ast::Suite::parse(text, path).map_err(|e| invalid(format!("{path}: {e}")))?;
    for item in &source {
        let body = match item {
            ast::Stmt::ClassDef(c) if c.name.as_str() == symbol => &c.body,
            ast::Stmt::FunctionDef(f) if f.name.as_str() == symbol => &f.body,
            ast::Stmt::AsyncFunctionDef(f) if f.name.as_str() == symbol => &f.body,
            _ => continue,
        };
        let Some(first) = body.first() else { continue };
        let header = text[item.start().to_usize()..first.start().to_usize()].trim();
        let mut lines = vec![header.to_owned()];
        for stmt in body {
            let code = match stmt {
                ast::Stmt::Return(r) => {
                    r.value.as_deref().map_or_else(|| "return".into(), |expr| format!("return {expr}"))
                }
                ast::Stmt::Expr(e) => e.value.to_string(),
                ast::Stmt::Assign(a) => {
                    let mut exprs = a.targets.iter().map(ToString::to_string).collect::<Vec<_>>();
                    exprs.push(a.value.to_string());
                    exprs.join(" = ")
                }
                _ => text[stmt.start().to_usize()..stmt.end().to_usize()].trim().to_owned(),
            };
            lines.push(format!("    {code}"));
        }
        return Ok(Some(lines.join("\n")));
    }
    Ok(None)
}

fn rust(text: &str, path: &str, symbol: &str) -> Result<Option<String>> {
    let ast = syn::parse_file(text).map_err(|e| invalid(format!("{path}: {e}")))?;
    let mut defs = Vec::new();
    for item in &ast.items {
        match item {
            syn::Item::Fn(f) if f.sig.ident == symbol => {
                defs.push(format!("{} {{", f.sig.to_token_stream()));
                for stmt in &f.block.stmts {
                    defs.push(format!("    {}", stmt.to_token_stream()));
                }
                defs.push("}".into());
            }
            syn::Item::Struct(s) if s.ident == symbol => defs.push(s.to_token_stream().to_string()),
            syn::Item::Impl(block) if matches!(block.self_ty.as_ref(),syn::Type::Path(p) if p.path.segments.last().is_some_and(|s|s.ident==symbol)) =>
            {
                defs.push(format!("impl {symbol} {{"));
                defs.extend(block.items.iter().map(|method| format!("    {}", method.to_token_stream())));
                defs.push("}".into());
            }
            _ => {}
        }
    }
    Ok((!defs.is_empty()).then(|| defs.join("\n")))
}

pub fn summary(file: &str, text: &str, symbol: &str) -> Result<Option<String>> {
    if file.ends_with(".py") || file.ends_with(".pyi") {
        python(text, file, symbol)
    } else if file.ends_with(".rs") {
        rust(text, file, symbol)
    } else {
        Ok(None)
    }
}
