use super::{Map, Repo, Result, Set, Signature, invalid, parent, pytypes, root, validate_manifest};
use rustpython_ast::{self as ast, Expr, Stmt};
use rustpython_parser::Parse;
mod access;
mod bindings;
mod hidden;
mod links;
mod locals;
mod order;
mod reach;
mod scan;
mod stdlib;
use bindings::index;
pub(super) use bindings::{bindings, member};
use hidden::Offered;
pub(super) use links::Exposed;
use links::Links;
pub(super) use reach::Touched;
use scan::{Import, Part, parse_parts};

/// What importing a module does besides defining its names.
#[derive(Clone, Default)]
pub(super) struct Effects {
    own: bool,
    /// Its imports that run a module with effects.
    imports: Set<usize>,
}

pub(super) fn inspect(repo: &mut Repo<'_>, file: &str, symbol: &str) -> Result<Signature> {
    let syms = Set::from([symbol.to_owned()]);
    let source = module(repo, file, Some(&syms))?;
    pytypes::signature(repo.vfs, file, source, symbol).map_err(|e| e.context(file))
}

pub(super) struct Module {
    pub(super) suite: ast::Suite,
    pub(super) bindings: Map<String, String>,
    metadata: Option<toml::Value>,
    pub(super) parts: Vec<Part>,
    /// The parts that define each name, in their order.
    labels: Map<String, Vec<usize>>,
    imports: Vec<Import>,
    path_receivers: Set<String>,
    ban: Option<&'static str>,
    doc: Option<String>,
}

pub(super) fn parse(src: &str, file: &str) -> std::result::Result<Module, (usize, super::Error)> {
    let suite =
        ast::Suite::parse(src, file).map_err(|e| (e.offset.to_usize(), invalid(format!("{file}: {e}"))))?;
    let metadata = script_metadata(file, src).map_err(|e| (0, e.context(file)))?;
    let bindings = index(&suite);
    let parsed = parse_parts(&suite, src, file, &bindings)?;
    let mut labels = Map::<String, Vec<usize>>::new();
    for (index, part) in parsed.parts.iter().enumerate() {
        if let Some(label) = &part.label {
            labels.entry(label.clone()).or_default().push(index);
        }
    }
    Ok(Module {
        bindings,
        suite,
        metadata,
        parts: parsed.parts,
        labels,
        imports: parsed.imports,
        path_receivers: parsed.path_receivers,
        ban: parsed.ban,
        doc: parsed.doc,
    })
}

impl Module {
    fn labeled(&self, name: &str) -> impl Iterator<Item = &Part> {
        self.labels.get(name).into_iter().flatten().map(|&index| &self.parts[index])
    }

    pub(super) fn check_script(&self, repo: &mut Repo<'_>, file: &str) -> Result<()> {
        if let Some(script) = &self.metadata {
            let script_lock = format!("{file}.lock");
            if repo.vfs.contains(&script_lock) {
                repo.python_lock(&script_lock, Some(script))?;
            } else if script
                .get("dependencies")
                .and_then(toml::Value::as_array)
                .is_some_and(|deps| !deps.is_empty())
            {
                return Err(invalid(format!("{file} script requires a lock, use tl check --update-lock")));
            }
        }
        Ok(())
    }
}

pub(super) fn module<'v>(
    repo: &mut Repo<'v>,
    file: &str,
    symbols: Option<&Set<String>>,
) -> Result<&'v Module> {
    let source = repo.vfs.python(file)?;
    let entry_call = repo.seen.insert(file.into());
    // Another file reads this module through its package as well.
    let symbols = symbols.filter(|_| !repo.exposed(file));
    let merged = match repo.py_reached.get(file) {
        Some(None) => return Ok(source),
        Some(Some(existing)) => match symbols {
            Some(req) if req.is_subset(existing) => return Ok(source),
            Some(req) => Some(existing.union(req).cloned().collect()),
            None => None,
        },
        None => symbols.cloned(),
    };
    let is_entry = repo.py_reached.is_empty();
    repo.py_reached.insert(file.into(), merged.clone());
    if entry_call {
        if let Some(reason) = source.ban {
            return Err(invalid(format!("{file}: {reason}")));
        }
        if matches!(&file[root(file).len()..], "ops/_types.py" | "ops/_types.pyi") {
            pytypes::records(repo, file, source, repo.vfs.is_generated(file))?;
        }
        // Imported helpers run in the entry point's interpreter. They cannot
        // contribute packages from an unrelated project or script environment.
        if symbols.is_some() && is_entry {
            if source.metadata.is_some() {
                source.check_script(repo, file)?;
            } else {
                repo.python_project(file)?;
            }
        }
    }
    let links = Links { vfs: repo.vfs, file };
    let reach = source.reach(merged.as_ref(), &links).map_err(|e| e.context(file))?;
    if entry_call {
        let effects = source.has_effects(&links);
        repo.py_effects.entry(file.into()).or_default().own = effects;
    }
    for path in repo.expose(file, source, &reach) {
        module(repo, &path, None)?;
    }
    // Load reached imports (tracking hashes and third-party lock reachability).
    for &idx in &reach.imports {
        if repo.py_loaded_imports.entry(file.into()).or_default().contains(&idx) {
            continue;
        }
        // More of this file may be read later, and with it more members.
        let members = source.members(&reach, idx, merged.as_ref());
        if members.is_none() {
            repo.py_loaded_imports.entry(file.into()).or_default().insert(idx);
        }
        source.imports[idx].follow(repo, file, idx, false, members.as_ref())?;
    }
    // An import whose name is never read still runs its module, which can patch
    // another one. Follow it for those effects, without the names it offers.
    if entry_call {
        for part in source.parts.iter().filter(|part| part.top_level_import) {
            for &idx in &part.import_indices {
                if !repo.py_loaded_imports.get(file).is_some_and(|s| s.contains(&idx)) {
                    source.imports[idx].follow(repo, file, idx, true, None)?;
                }
            }
        }
    }
    // A cycle of imports can have asked this module for more names meanwhile.
    let names = repo.py_reached[file].clone();
    let effects = repo.py_effects[file].clone();
    // A module nobody reads a name of counts only for what it does on import.
    // An empty initializer only marks a package, which its files always do.
    let marker = file.ends_with("/__init__.py") && source.parts.is_empty();
    let read = marker || names.as_ref().is_none_or(|names| !names.is_empty());
    if read || effects.own {
        let links = Links { vfs: repo.vfs, file };
        let reach = source.reach(names.as_ref(), &links).map_err(|e| e.context(file))?;
        let hash = source.fingerprint(&reach, &effects.imports, &links);
        repo.record(file, hash);
        repo.py_docs.insert(file.into(), source.docstrings(&reach));
        repo.py_documents |= reach.parts.iter().any(|part| part.documents());
    }
    if entry_call {
        for receiver in &source.path_receivers {
            if access::is_sys(repo.vfs, file, receiver)? {
                return Err(invalid(format!("{file}: sys.path is forbidden")));
            }
        }
    }
    Ok(source)
}

pub fn metadata(file: &str, src: &str) -> Result<String> {
    Ok(script_metadata(file, src)?.map(|s| s.to_string()).unwrap_or_default())
}

fn script_metadata(file: &str, src: &str) -> Result<Option<toml::Value>> {
    let mut body = String::new();
    let mut inside = false;
    for line in src.lines() {
        if inside {
            if line == "# ///" {
                let value: toml::Value = crate::packages::decode_toml(&body, "PEP 723")?;
                validate_manifest(file, &value)?;
                return Ok(Some(value));
            }
            body.push_str(line.strip_prefix('#').ok_or_else(|| invalid("bad PEP 723 script block"))?);
            body.push('\n');
        } else if line == "# /// script" {
            inside = true;
        }
    }
    if inside {
        return Err(invalid("unterminated PEP 723 script block"));
    }
    Ok(None)
}

fn directory(file: &str, level: usize) -> Result<&str> {
    let mut dir = if level == 0 { root(file) } else { file };
    for _ in 0..level {
        dir = parent(dir.trim_end_matches('/'));
        if dir == root(file) {
            return Err(invalid(format!("{file}: relative import escapes repository")));
        }
    }
    Ok(dir)
}

// A loaded module of the same basename cannot supply the pipeline's declarations.
// Resolve relative imports from the leaf, within its mounted repository.
pub(super) fn type_module(file: &str, module: &str) -> bool {
    let name = module.trim_start_matches('.');
    let Ok(dir) = directory(file, module.len() - name.len()) else { return false };
    matches!((&dir[root(file).len()..], name), ("", "ops._types") | ("ops/", "_types"))
}

impl Import {
    /// Load it and remember whether that ran a module with effects. `members`
    /// are the only names that are read of the module it binds, if known.
    fn follow(
        &self,
        repo: &mut Repo<'_>,
        file: &str,
        index: usize,
        unread: bool,
        members: Option<&Set<String>>,
    ) -> Result<()> {
        if self.load(repo, file, unread, members)? {
            let effects = repo.py_effects.entry(file.into()).or_default();
            effects.imports.insert(index);
        }
        Ok(())
    }

    fn load(
        &self,
        repo: &mut Repo<'_>,
        file: &str,
        unread: bool,
        members: Option<&Set<String>>,
    ) -> Result<bool> {
        let top = self.module.split('.').next().unwrap_or_default();
        if matches!(top, "importlib" | "runpy" | "imp") {
            return Err(invalid("dynamic Python imports are forbidden"));
        }
        let dir = directory(file, self.level)?;
        let requested = if unread {
            Some(Set::new())
        } else if self.names.is_empty() || self.names.iter().any(|n| n == "*") {
            None
        } else {
            Some(self.names.iter().cloned().collect::<Set<_>>())
        };
        // `from a.b import c` runs the initializer of `a` and reads no name of
        // it. `import a.b` offers all of `a`.
        let ran = (unread || !self.names.is_empty()).then(Set::new);
        let whole = unread.then(Set::new);
        let mut effects = false;
        // A relative import also executes the base package initializers.
        for (i, _) in dir.match_indices('/').filter(|(i, _)| *i >= root(file).len()) {
            let init = format!("{}/__init__.py", &dir[..i]);
            if repo.vfs.contains(&init) {
                let own = self.module.is_empty() && i + 1 == dir.len();
                effects |= run(repo, &init, if own { requested.as_ref() } else { ran.as_ref() })?;
            }
        }
        let parts = self.module.split('.').filter(|m| !m.is_empty()).collect::<Vec<_>>();
        let mut prefix = dir.to_owned();
        let mut found = false;
        for (index, segment) in parts.iter().enumerate() {
            prefix.push_str(segment);
            if index + 1 == parts.len() {
                let members = members.filter(|_| self.names.is_empty() && plain(repo.vfs, &prefix));
                let ran = load_local(repo, &prefix, requested.as_ref().or(members))?;
                found = ran.is_some();
                effects |= ran == Some(true);
            } else {
                let init = format!("{prefix}/__init__.py");
                if repo.vfs.contains(&init) {
                    effects |= run(repo, &init, ran.as_ref())?;
                }
            }
            prefix.push('/');
        }
        // A from-import looks up an existing package attribute before
        // trying a child module. The initializer can itself load that child.
        let init = format!("{prefix}__init__.py");
        let package =
            (init != file && repo.vfs.contains(&init)).then(|| repo.vfs.python(&init)).transpose()?;
        let mut names = self.names.iter().filter(|name| *name != "*").cloned().collect::<Vec<_>>();
        if names.len() < self.names.len() {
            names.extend(package.and_then(Module::offered).into_iter().flat_map(|offered| match offered {
                Offered::Named(names) => names,
                Offered::Any => submodules(repo.vfs, &prefix),
            }));
        }
        for name in &names {
            let member = package.and_then(|pkg| pkg.bindings.get(name));
            let target = format!("{prefix}{name}");
            let members = members.filter(|_| plain(repo.vfs, &target));
            let ran =
                if member.is_none() { load_local(repo, &target, whole.as_ref().or(members))? } else { None };
            let submodule = ran.is_some();
            effects |= ran == Some(true);
            if self.module.is_empty() && !submodule {
                member.ok_or_else(|| invalid(format!("{file}: unresolved package member {name}")))?;
            }
            found |= self.module.is_empty() || submodule;
        }
        if found || self.names.is_empty() && repo.vfs.contains_dir(&prefix) && visible(repo.vfs, &prefix) {
            return Ok(effects);
        }
        if self.level == 0 && (stdlib::stdlib(top) || top == "tensorlane") {
            return Ok(effects);
        }
        if self.level == 0 && repo.pinned(file, top) {
            if !unread {
                repo.reached_third_party.insert(top.to_owned());
            }
            return Ok(effects);
        }
        Err(invalid(format!("{file}: unresolved repository or locked import {}", self.module)))
    }
}

fn load_local(repo: &mut Repo<'_>, base: &str, symbols: Option<&Set<String>>) -> Result<Option<bool>> {
    local(repo.vfs, base).map(|path| run(repo, &path, symbols)).transpose()
}

/// Follow a module that an import runs. Returns whether that has effects.
fn run(repo: &mut Repo<'_>, path: &str, symbols: Option<&Set<String>>) -> Result<bool> {
    module(repo, path, symbols)?;
    Ok(repo.py_effects.get(path).is_some_and(|effects| effects.own || !effects.imports.is_empty()))
}

fn local(vfs: &super::Sources<'_>, base: &str) -> Option<String> {
    let path = ["/__init__.py", ".py", ".pyi"]
        .into_iter()
        .map(|suffix| format!("{base}{suffix}"))
        .find(|path| vfs.contains(path))?;
    visible(vfs, base).then_some(path)
}

/// Whether the module at `base` is a single file. A package has submodules,
/// which its members can be.
fn plain(vfs: &super::Sources<'_>, base: &str) -> bool {
    local(vfs, base).is_some_and(|path| !path.ends_with("/__init__.py"))
}

/// The modules directly inside the package at `prefix`.
fn submodules(vfs: &super::Sources<'_>, prefix: &str) -> Set<String> {
    let inside = vfs.paths().filter_map(|path| {
        let name = path.strip_prefix(prefix)?.strip_suffix(".py")?;
        let name = name.strip_suffix("/__init__").unwrap_or(name);
        (!name.contains('/') && name != "__init__").then(|| name.to_owned())
    });
    inside.collect()
}

pub(super) fn visible(vfs: &super::Sources<'_>, base: &str) -> bool {
    // A module wins over a namespace directory, but a regular package
    // with an initializer wins over the module.
    for (i, _) in base.match_indices('/').filter(|(i, _)| *i >= root(base).len()) {
        let package = &base[..i];
        if vfs.contains(&format!("{package}.py")) && !vfs.contains(&format!("{package}/__init__.py")) {
            return false;
        }
    }
    true
}

pub(super) fn module_path(vfs: &super::Sources<'_>, file: &str, module: &str) -> Option<String> {
    let relative = module.trim_start_matches('.');
    let dir = directory(file, module.len() - relative.len()).ok()?;
    let base = format!("{dir}{}", relative.replace('.', "/"));
    local(vfs, base.trim_end_matches('/'))
}
