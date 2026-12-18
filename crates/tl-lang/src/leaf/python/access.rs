use super::super::{Result, Sources};
use super::{Expr, Map, Set, Stmt, ast};

#[derive(Default)]
struct Scope {
    parent: Option<usize>,
    imports: Map<String, Set<String>>,
    aliases: Map<String, Set<String>>,
}

/// Collect uses before resolving them. A function can refer to an import
/// or assignment that appears later in the enclosing module.
#[derive(Default)]
pub(super) struct Access {
    scopes: Vec<Scope>,
    current: usize,
    paths: Vec<(usize, String)>,
}

impl Access {
    pub fn enter(&mut self, stmt: &Stmt) -> usize {
        let outer = self.current;
        if self.scopes.is_empty() {
            self.scopes.push(Scope::default());
        }
        let scope = &mut self.scopes[outer];
        match stmt {
            Stmt::FunctionDef(_) | Stmt::AsyncFunctionDef(_) | Stmt::ClassDef(_) => {
                self.current = self.scopes.len();
                self.scopes.push(Scope { parent: Some(outer), ..Scope::default() });
            }
            Stmt::Import(_) | Stmt::ImportFrom(_) => super::bindings::imports(stmt, |name, path| {
                scope.imports.entry(name).or_default().insert(path);
            }),
            Stmt::Assign(a) => {
                for target in &a.targets {
                    self.assign(target, &a.value);
                }
            }
            Stmt::AnnAssign(a) => {
                if let Some(value) = &a.value {
                    self.assign(&a.target, value);
                }
            }
            _ => {}
        }
        outer
    }

    pub fn leave(&mut self, outer: usize) {
        self.current = outer;
    }

    fn assign(&mut self, target: &Expr, value: &Expr) {
        if let Expr::Name(target) = target {
            let sources = self.scopes[self.current].aliases.entry(target.id.to_string()).or_default();
            if let Expr::Name(source) = value {
                sources.insert(source.id.to_string());
            }
        } else if let (Expr::Tuple(dest), Expr::Tuple(src)) = (target, value) {
            for (target, value) in dest.elts.iter().zip(&src.elts) {
                self.assign(target, value);
            }
        }
    }

    fn path(&mut self, expr: &Expr) {
        match expr {
            Expr::Name(_) | Expr::Attribute(_) => self.paths.push((self.current, expr.to_string())),
            Expr::NamedExpr(a) => self.path(&a.value),
            _ => {}
        }
    }

    pub fn expression(&mut self, expr: &Expr) {
        match expr {
            Expr::NamedExpr(a) => self.assign(&a.target, &a.value),
            Expr::Attribute(a) if matches!(a.attr.as_str(), "path" | "__dict__") => self.path(&a.value),
            Expr::Call(call) if accesses_path(call) => self.path(&call.args[0]),
            _ => {}
        }
    }

    pub fn receivers(&self) -> Set<String> {
        let mut receivers = Set::new();
        let mut todo = self
            .paths
            .iter()
            .map(|(id, path)| {
                let end = path.find('.').unwrap_or(path.len());
                (*id, &path[..end], &path[end..])
            })
            .collect::<Vec<_>>();
        let mut seen = Set::new();
        while let Some((id, name, suffix)) = todo.pop() {
            if !seen.insert((id, name, suffix)) {
                continue;
            }
            let scope = &self.scopes[id];
            if let Some(imports) = scope.imports.get(name) {
                receivers.extend(imports.iter().map(|path| format!("{path}{suffix}")));
            }
            if let Some(sources) = scope.aliases.get(name) {
                todo.extend(sources.iter().map(|source| (id, source.as_str(), suffix)));
            } else if !scope.imports.contains_key(name) {
                if let Some(parent) = scope.parent {
                    todo.push((parent, name, suffix));
                } else if name == "sys" {
                    receivers.insert(format!("{name}{suffix}"));
                }
            }
        }
        receivers
    }
}

// Parse caches know only the receiver of a path access. Resolve its
// imported binding afresh for each repository snapshot.
pub(super) fn is_sys(vfs: &Sources<'_>, file: &str, receiver: &str) -> Result<bool> {
    let mut file = file.to_owned();
    let mut target = receiver;
    let mut visited = Set::new();
    while let Some((module, name)) = super::member(target) {
        let Some(path) = super::module_path(vfs, &file, module) else { return Ok(false) };
        if !visited.insert((path.clone(), name)) {
            return Ok(false);
        }
        let Some(binding) = vfs.python(&path)?.bindings.get(name) else { return Ok(false) };
        target = binding;
        file = path;
    }
    Ok(target == "sys")
}

pub(super) fn dynamic_import(expr: &Expr) -> bool {
    match expr {
        Expr::Attribute(a) => a.attr.as_str() == "__import__",
        Expr::Call(call) if matches!(call.func.as_ref(),Expr::Name(n) if n.id.as_str()=="getattr") => {
            matches!(call.args.get(1), Some(Expr::Constant(c)) if matches!(&c.value, ast::Constant::Str(s) if s == "__import__"))
        }
        _ => false,
    }
}

fn accesses_path(call: &ast::ExprCall) -> bool {
    let Expr::Name(func) = call.func.as_ref() else { return false };
    let [_, tail @ ..] = &call.args[..] else { return false };
    match func.id.as_str() {
        "vars" => true,
        "getattr" | "setattr" | "delattr" => {
            // A computed attribute can name either the path or its backing map.
            let Some(Expr::Constant(c)) = tail.first() else { return true };
            matches!(&c.value, ast::Constant::Str(s) if matches!(s.as_str(), "path" | "__dict__"))
        }
        _ => false,
    }
}
