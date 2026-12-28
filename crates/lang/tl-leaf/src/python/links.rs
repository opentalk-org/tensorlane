//! What a module reaches through its imports, by name.
use super::super::{Map, Repo, Set, Sources, root};
use super::{
    Module, directory, local, module_path,
    reach::Reach,
    scan::{Import, Part},
};

/// The view of one file on the other modules of its repository.
pub(super) struct Links<'a> {
    pub vfs: &'a Sources<'a>,
    pub file: &'a str,
}

impl Links<'_> {
    /// Whether an import names a module of this repository.
    pub fn local(&self, import: &Import) -> bool {
        let top = import.module.split('.').next().unwrap_or_default();
        let base = format!("{}{top}", root(self.file));
        import.level > 0 || local(self.vfs, &base).is_some() || self.vfs.contains_dir(&format!("{base}/"))
    }

    /// Whether the operators of `part` find only constants, functions and
    /// classes behind an import. `X = config.RATE * 2` runs no code then. The
    /// values of a library count as constants.
    pub fn plain(&self, import: &Import, part: &Part) -> bool {
        if !self.local(import) {
            return true;
        }
        let path = format!("{}{}", ".".repeat(import.level), import.module);
        if import.names.is_empty() {
            return self.fixed(&path, &part.attributes) == Some(true);
        }
        import.names.iter().all(|name| {
            self.fixed(&path, &Set::from([name.clone()])).unwrap_or_else(|| {
                let dot = if import.module.is_empty() { "" } else { "." };
                self.fixed(&format!("{path}{dot}{name}"), &part.attributes) == Some(true)
            })
        })
    }

    /// Whether the names that a module defines out of `names` never change.
    /// None if it defines none of them.
    fn fixed(&self, module: &str, names: &Set<String>) -> Option<bool> {
        let source = self.vfs.python(&module_path(self.vfs, self.file, module)?).ok()?;
        let named = |part: &&Part| part.label.as_ref().is_some_and(|name| names.contains(name));
        let mut parts = source.parts.iter().filter(named).peekable();
        parts.peek()?;
        Some(parts.all(|part| part.constant || part.decl))
    }
}

impl Module {
    /// The names that the reached code reads of the module which an import
    /// binds, `x` in `m.x`. None if it can read others: the module is handed
    /// on, or another file can take it from this one (`asked`).
    pub(super) fn members(
        &self,
        reach: &Reach<'_>,
        index: usize,
        asked: Option<&Set<String>>,
    ) -> Option<Set<String>> {
        let import = &self.imports[index];
        let binds = |part: &&&Part| part.top_level_import && part.import_indices.contains(&index);
        let name = reach.parts.iter().find(binds)?.label.as_ref()?;
        // `import a.b` binds `a`.
        let outer =
            import.names.is_empty() && import.module.split_once('.').is_some_and(|(top, _)| top == name);
        if outer || asked?.contains(name) || reach.parts.iter().any(|part| part.dynamic(self)) {
            return None;
        }
        let mut found = Set::new();
        for part in reach.parts.iter().filter(|part| part.refs.contains(name)) {
            found.extend(part.members.get(name)?.as_ref()?.iter().cloned());
        }
        Some(found)
    }
}

/// Packages the reached code can read submodules of as attributes, and the
/// attribute names it uses. A package can be handed to another file, so both
/// count for the whole operation.
#[derive(Default)]
pub(in super::super) struct Exposed {
    packages: Set<String>,
    attributes: Set<String>,
}

impl Exposed {
    /// Whether `path` is the module behind attributes of a package.
    fn contains(&self, path: &str) -> bool {
        self.packages.iter().any(|package| {
            path.strip_prefix(package.as_str()).and_then(|rest| rest.strip_suffix(".py")).is_some_and(
                |rest| {
                    let rest = rest.strip_suffix("/__init__").unwrap_or(rest);
                    self.attributes.contains("*")
                        || rest.split('/').all(|name| self.attributes.contains(name))
                },
            )
        })
    }
}

impl Repo<'_> {
    pub(super) fn exposed(&self, file: &str) -> bool {
        self.py_exposed.contains(file)
    }

    /// Record what `file` exposes. Returns the loaded modules that it or
    /// another file may now read whole.
    pub(super) fn expose(&mut self, file: &str, source: &Module, reach: &Reach<'_>) -> Vec<String> {
        let (packages, attributes) = source.packages(reach);
        for (level, name) in packages {
            let Ok(dir) = directory(file, level) else { continue };
            let package = format!("{dir}{name}/");
            if self.vfs.contains_dir(&package) {
                self.py_exposed.packages.insert(package);
            }
        }
        self.py_exposed.attributes.extend(attributes);
        let reached: &Map<_, _> = &self.py_reached;
        let partial = reached.iter().filter(|(_, names)| names.is_some()).map(|(path, _)| path);
        partial.filter(|path| self.py_exposed.contains(path)).cloned().collect()
    }
}
