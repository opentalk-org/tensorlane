use super::super::{Sources, python};
use super::{Annotation, Expr, Map};
use rustpython_ast::Stmt;
use tl_core::Set;

pub(super) struct Imports<'file> {
    file: &'file str,
    vfs: &'file Sources<'file>,
    paths: &'file Map<String, String>,
    pub records: Set<String>,
    pub aliases: Map<String, Annotation>,
}

pub(super) enum Symbol<'a> {
    Record(&'a str),
    Known(&'a str),
}

impl<'file> Imports<'file> {
    pub fn new(vfs: &'file Sources<'file>, file: &'file str, source: &'file python::Module) -> Self {
        Self { vfs, file, paths: &source.bindings, records: Set::new(), aliases: Map::new() }
    }

    pub fn resolve<'a>(&'a self, mut expr: &'a Expr) -> Option<Symbol<'a>> {
        let mut tail = Vec::new();
        while let Expr::Attribute(a) = expr {
            tail.push(a.attr.as_str());
            expr = &a.value;
        }
        let Expr::Name(n) = expr else { return None };
        let mut alias = n.id.as_str();
        if tail.is_empty() && self.records.contains(alias) {
            return Some(Symbol::Record(alias));
        }
        let Some(mut binding) = self.paths.get(alias).map(String::as_str) else {
            return tail.is_empty().then_some(Symbol::Known(alias));
        };
        let mut file = self.file.to_owned();
        let mut chain = Vec::new();
        let mut visited = Set::new();
        let (module, name) = loop {
            if binding.is_empty() {
                return None;
            }
            // An unaliased dotted import binds the root. Resolve the
            // complete spelling only if that binding has survived.
            if alias == binding && tail.len() > 1 {
                let key = format!("{alias}.{}", tail.last()?);
                if let Some(path) = self.vfs.python(&file).ok()?.bindings.get(&key) {
                    tail.pop();
                    binding = path;
                }
            }
            let parent = binding == "ops" && tail.last() == Some(&"_types");
            if parent || python::type_module(&file, binding) {
                if parent {
                    tail.pop();
                }
                let [name] = tail.as_slice() else { return None };
                return self
                    .module_alias(&chain, &file, alias, parent || binding == alias)?
                    .then_some(Symbol::Record(name));
            }
            let member = python::member(binding);
            if let Some((module, name)) = member
                && python::type_module(&file, module)
            {
                return tail.is_empty().then_some(Symbol::Record(name));
            }
            // A re-export can name another module as well as a class.
            // Retain the remaining attributes while following the binding.
            let (module, name) = if tail.is_empty()
                || member.is_some()
                    && python::module_path(self.vfs, &file, binding).is_none()
                    && python::module_path(self.vfs, &file, member?.0).is_some()
            {
                member?
            } else {
                (binding, tail.pop()?)
            };
            let Some(path) = python::module_path(self.vfs, &file, module) else { break (module, name) };
            if !visited.insert((path.clone(), name)) {
                return None;
            }
            chain.push((file, alias));
            alias = name;
            binding = self.vfs.python(&path).ok()?.bindings.get(name)?;
            file = path;
        };
        if !tail.is_empty() {
            return None;
        }
        let known = match module {
            "builtins" => matches!(name, "str" | "int" | "float" | "bool" | "bytes" | "list" | "tuple"),
            "pathlib" => name == "Path",
            "datetime" => name == "datetime",
            "dataclasses" => name == "dataclass",
            "tensorlane" if name == "Tensor" => return Some(Symbol::Known("tensorlane.Tensor")),
            "tensorlane" | "tensorlane._blob" => matches!(name, "Blob" | "Tensor"),
            "torch" | "tensorflow" => name == "Tensor",
            "typing" | "typing_extensions" | "collections.abc" => {
                matches!(name, "Iterator" | "AsyncIterator" | "Generator" | "AsyncGenerator")
                    || module != "collections.abc"
                        && matches!(name, "List" | "Optional" | "Tuple" | "Union" | "TypeAlias")
            }
            _ => false,
        };
        known.then_some(Symbol::Known(name))
    }

    // The first import of a child installs it on its parent. A subsequent
    // assignment on the package can mask that module even if it is loaded.
    // Earlier aliases captured by a from-import keep their original value.
    fn module_alias(&self, chain: &[(String, &str)], file: &str, alias: &str, parent: bool) -> Option<bool> {
        let init = format!("{}ops/__init__.py", super::super::root(file));
        if !self.vfs.contains(&init) {
            return Some(true);
        }
        let package = self.vfs.python(&init).ok()?;
        if !package.bindings.contains_key("_types") {
            return Some(true);
        }
        let mut installed = false;
        let mut loaded = false;
        let mut visible = true;
        let scopes = std::iter::once((init.as_str(), ""))
            .chain(chain.iter().map(|(f, a)| (f.as_str(), *a)))
            .chain([(file, alias)]);
        for (scope, local_name) in scopes {
            for stmt in &self.vfs.python(scope).ok()?.suite {
                let mut entered = false;
                python::bindings(stmt, |local, path| {
                    let child = python::type_module(scope, &path);
                    let direct = child && matches!(stmt, Stmt::Import(_))
                        || python::member(&path)
                            .is_some_and(|(module, _)| python::type_module(scope, module));
                    if direct && !installed {
                        installed = true;
                        loaded = true;
                    }
                    if scope == init && local == "_types" {
                        loaded = child;
                        installed |= child;
                    }
                    if local == local_name {
                        entered = scope != file;
                        visible = !child || loaded;
                    }
                });
                if entered {
                    break;
                }
            }
        }
        Some(if parent { loaded } else { visible })
    }

    pub fn builtin<'a>(&'a self, expr: &'a Expr) -> &'a str {
        match self.resolve(expr) {
            Some(Symbol::Known("tensorlane.Tensor")) => "Tensor",
            Some(Symbol::Known(name)) => name,
            _ => "",
        }
    }
}
