use super::{Map, Result, Set, Sources, python};
type Report<'a> = dyn FnMut(&str, usize, &'static str, String) + 'a;
use rustpython_ast::{Expr, Ranged, Stmt};
use syn::{FnArg, Item, Pat, ext::IdentExt, visit::Visit};

pub fn warnings<'a>(
    vfs: &Sources<'_>,
    operations: impl Iterator<Item = (&'a str, &'a str)>,
    out: &mut Report<'_>,
) -> Result<()> {
    let mut files = Map::<_, Set<_>>::new();
    for (file, symbol) in operations {
        if !file.starts_with('@') && vfs.contains(file) {
            files.entry(file).or_default().insert(symbol);
        }
    }
    for (file, names) in files {
        if file.ends_with(".py") {
            python_warnings(vfs.python(file)?, file, &names, out);
        } else if file.ends_with(".rs") {
            rust_warnings(vfs.rust(file)?, vfs.text(file)?, file, &names, out);
        }
    }
    Ok(())
}

fn cache(expr: &Expr) -> bool {
    match expr {
        Expr::Call(c) => cache(&c.func),
        Expr::Name(n) => matches!(n.id.as_str(), "cache" | "lru_cache"),
        Expr::Attribute(a) => {
            matches!(a.attr.as_str(), "cache" | "lru_cache")
                && matches!(a.value.as_ref(),Expr::Name(n) if n.id.as_str()=="functools")
        }
        _ => false,
    }
}

fn python_warnings(module: &python::Module, file: &str, ops: &Set<&str>, out: &mut Report<'_>) {
    let used: Set<_> = module.parts.iter().flat_map(|p| &p.refs).map(String::as_str).collect();
    let mut mutable = Set::new();
    for stmt in &module.suite {
        let binding = match stmt {
            Stmt::Assign(a) if a.targets.len() == 1 => Some((&a.targets[0], a.value.as_ref())),
            Stmt::AnnAssign(a) => a.value.as_deref().map(|v| (a.target.as_ref(), v)),
            _ => None,
        };
        if let Some((Expr::Name(n), Expr::List(_) | Expr::Set(_) | Expr::Dict(_))) = binding {
            mutable.insert(n.id.as_str());
        }
        let imports = match stmt {
            Stmt::Import(s) => &s.names,
            Stmt::ImportFrom(s) if s.module.as_ref().is_none_or(|m| m.as_str() != "__future__") => &s.names,
            _ => continue,
        };
        for a in imports {
            let name =
                a.asname.as_ref().map(|s| s.as_str()).unwrap_or_else(|| a.name.split('.').next().unwrap());
            if !used.contains(name)
                && name != "*"
                && !name.starts_with('_')
                && a.asname.as_ref() != Some(&a.name)
                && !used.contains("__all__")
            {
                out(file, a.start().to_usize(), "unused-import", format!("unused Python import {name}"));
            }
        }
    }
    for part in &module.parts {
        let stmt = &module.suite[part.stmt_idx];
        let (name, args, decorators) = match stmt {
            Stmt::FunctionDef(f) => (&f.name, &f.args, &f.decorator_list),
            Stmt::AsyncFunctionDef(f) => (&f.name, &f.args, &f.decorator_list),
            _ => continue,
        };
        if !ops.contains(name.as_str()) {
            continue;
        }
        for param in args.posonlyargs.iter().chain(&args.args).chain(&args.kwonlyargs) {
            let id = param.def.arg.as_str();
            if !id.starts_with('_')
                && !part.refs.contains(id)
                && !part.local_refs.contains(id)
                && !part.refs.contains("locals")
            {
                out(
                    file,
                    param.def.start().to_usize(),
                    "unused-parameter",
                    format!("unused parameter {id} in {name}"),
                );
            }
        }
        for decorator in decorators.iter().filter(|d| cache(d)) {
            out(
                file,
                decorator.start().to_usize(),
                "worker-cache",
                format!("cached operation {name} may retain inputs and results across worker calls"),
            );
        }
        for global in mutable.iter().filter(|s| part.refs.contains(**s)) {
            out(
                file,
                stmt.start().to_usize(),
                "mutable-global",
                format!("{name} uses mutable global {global} shared between worker calls"),
            );
        }
    }
}

#[derive(Default)]
struct Uses(Set<String>);
impl<'ast> Visit<'ast> for Uses {
    fn visit_ident(&mut self, ident: &syn::Ident) {
        self.0.insert(ident.unraw().to_string());
    }
    fn visit_macro(&mut self, value: &syn::Macro) {
        self.0.extend(
            value.tokens.to_string().split(|c: char| !c.is_alphanumeric() && c != '_').map(String::from),
        );
    }
}

fn rust_warnings(module: &syn::File, text: &str, file: &str, ops: &Set<&str>, out: &mut Report<'_>) {
    for item in &module.items {
        let Item::Fn(f) = item else { continue };
        let name = f.sig.ident.unraw().to_string();
        if !ops.contains(name.as_str()) {
            continue;
        }
        let mut used = Uses::default();
        used.visit_block(&f.block);
        let mut offset = None;
        for arg in &f.sig.inputs {
            let FnArg::Typed(arg) = arg else { continue };
            let Pat::Ident(i) = &*arg.pat else { continue };
            let id = i.ident.unraw().to_string();
            if !id.starts_with('_') && !used.0.contains(&id) {
                let at = offset
                    .get_or_insert_with(|| super::rust::symbol_offset(module, text, &name).unwrap_or(0));
                out(file, *at, "unused-parameter", format!("unused parameter {id} in {name}"));
            }
        }
    }
}
