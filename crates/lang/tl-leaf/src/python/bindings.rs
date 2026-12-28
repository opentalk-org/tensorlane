use super::{Expr, Map, Stmt};

pub(super) fn imports(stmt: &Stmt, mut bind: impl FnMut(String, String)) {
    let (prefix, aliases) = match stmt {
        Stmt::Import(i) => (String::new(), &i.names),
        Stmt::ImportFrom(i) => {
            let mut prefix = ".".repeat(i.level.map_or(0, |level| level.to_usize()));
            if let Some(module) = &i.module {
                prefix.push_str(module.as_str());
                prefix.push('.');
            }
            (prefix, &i.names)
        }
        _ => return,
    };
    for alias in aliases {
        let name = alias.asname.as_ref().unwrap_or(&alias.name);
        bind(name.to_string(), format!("{prefix}{}", alias.name));
    }
}

// In "from . import Name" the final dot is part of the package specifier.
pub(in super::super) fn member(path: &str) -> Option<(&str, &str)> {
    let (parent, name) = path.rsplit_once('.')?;
    let module =
        if parent.trim_start_matches('.').is_empty() { &path[..path.len() - name.len()] } else { parent };
    Some((module, name))
}

pub(in super::super) fn bindings(stmt: &Stmt, mut bind: impl FnMut(String, String)) {
    let local = match stmt {
        Stmt::Import(_) | Stmt::ImportFrom(_) => return imports(stmt, bind),
        Stmt::ClassDef(c) => &c.name,
        Stmt::FunctionDef(f) => &f.name,
        Stmt::AsyncFunctionDef(f) => &f.name,
        Stmt::Assign(a) => {
            for target in &a.targets {
                if let Expr::Name(n) = target {
                    bind(n.id.to_string(), String::new());
                }
            }
            return;
        }
        Stmt::AnnAssign(a) if a.value.is_some() => {
            let Expr::Name(n) = a.target.as_ref() else { return };
            &n.id
        }
        _ => return,
    };
    bind(local.to_string(), String::new());
}

// This index is local to the parsed file. The target of an import can
// change when another file is added or removed from the snapshot.
pub(super) fn index(suite: &[Stmt]) -> Map<String, String> {
    let mut paths = Map::new();
    for stmt in suite {
        bindings(stmt, |name, path| {
            // A plain dotted import also binds its package root, even
            // when an earlier statement used that name for another value.
            if let Some((root, _)) = name.split_once('.') {
                paths.insert(root.to_owned(), root.to_owned());
            }
            paths.insert(name, path);
        });
    }
    paths
}
