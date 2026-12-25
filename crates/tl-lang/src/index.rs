use super::{Item, Map, Result, Schema, Set, TypeSpec, invalid, leaf, repo_path, syntax};

use std::borrow::Cow;

use tl_syntax::names;

pub type Modules<'a> = Map<String, &'a [Item]>;

pub(crate) struct Module {
    pub bytes: Vec<u8>,
    items: Vec<Item>,
    offsets: Vec<std::ops::Range<usize>>,
}

impl Module {
    fn parse(text: &str) -> Result<Self> {
        let mut offsets = Vec::new();
        let items = syntax::parse_indexed(text, |name, offset| offsets.push(offset..offset + name.len()))?;
        Ok(Self { items, offsets, bytes: Vec::new() })
    }
}

pub(crate) fn parse_in<'a>(
    vfs: &leaf::Sources<'_>,
    cache: &'a mut Map<String, Module>,
) -> Result<(Modules<'a>, Map<String, usize>)> {
    parse_diagnostics(vfs, cache, &mut crate::Diagnostics::default())
}
pub(crate) fn parse_diagnostics<'a>(
    vfs: &leaf::Sources<'_>,
    cache: &'a mut Map<String, Module>,
    out: &mut crate::Diagnostics,
) -> Result<(Modules<'a>, Map<String, usize>)> {
    let mut offsets = Map::new();
    for path in vfs.paths().filter(|p| p.ends_with(".tlane")) {
        vfs.ensure_current()?;
        let text = vfs.text(path)?;
        let parsed = match cache.entry(path.clone()) {
            std::collections::btree_map::Entry::Occupied(e) => Ok(e.into_mut()),
            std::collections::btree_map::Entry::Vacant(e) => {
                #[cfg(test)]
                vfs.parsing(path);
                Module::parse(text).map(|m| e.insert(m))
            }
        };
        match parsed {
            Ok(module) => {
                for range in &module.offsets {
                    offsets.insert(key(path, &text[range.clone()]), range.start);
                }
            }
            Err(err) => {
                out.error(path, tl_syntax::syntax_offset(text, &err.to_string()), "syntax", err.context(path))
            }
        }
    }
    out.finish_phase()?;
    let modules = cache.iter().map(|(path, module)| (path.clone(), module.items.as_slice())).collect();
    Ok((modules, offsets))
}

/// Remove a generated scope suffix from a source location.
pub fn physical(file: &str) -> &str {
    file.split('\0').next().unwrap()
}
/// Use the same qualified symbol for compiler and editor lookups.
pub fn key(file: &str, name: &str) -> String {
    format!("{file}:{name}")
}
/// Split a qualified symbol produced by [key].
/// Panics if the key has no separator.
pub fn split(k: &str) -> (&str, &str) {
    k.rsplit_once(':').expect("indexed symbol")
}

// Keep the mount on package imports too. It selects the Python environment
// for both signature lookup and the worker's CallSpec.
pub fn import_path(file: &str, path: &str) -> Result<String> {
    if let Some(external) = path.strip_prefix('@') {
        let (_, local) = external.split_once('/').ok_or_else(|| invalid("missing dependency path"))?;
        if local.starts_with('@') {
            return Err(invalid("import must name a direct dependency"));
        }
    }
    if !path.starts_with("pkg:") {
        repo_path(path)?;
    }
    Ok(format!("{}{path}", tl_source::mount(file)))
}

/// Keep editor and compiler module namespaces identical, including glob imports.
pub fn namespace(pattern: &glob::Pattern, alias: Option<&str>, file: &str) -> Option<String> {
    let options = glob::MatchOptions { require_literal_separator: true, ..Default::default() };
    if tl_source::mount(pattern.as_str()) != tl_source::mount(file) || !pattern.matches_with(file, options) {
        return None;
    }
    if pattern.as_str().contains('*') {
        let stem = file.rsplit('/').next()?.trim_end_matches(".tlane");
        Some(format!("{}.{stem}", alias?))
    } else {
        Some(alias.unwrap_or_default().into())
    }
}
#[derive(Default)]
pub struct Index {
    pub symbols: Map<String, Map<String, String>>,
    pub defs: Map<String, Item>,
    pub leaves: Map<String, (String, String, leaf::Signature)>,
    pub imported: Map<String, Map<String, String>>,
    pub readonly: Set<String>,
    /// `tl.lock` root IDs by qualified `external` declaration or data file.
    pub roots: Map<String, tl_core::Hash>,
}
impl Index {
    pub fn resolve(&self, file: &str, name: &str) -> String {
        let mut prefix = name;
        while !prefix.is_empty() {
            if let Some(full) = self.symbols.get(file).and_then(|s| s.get(prefix)) {
                return format!("{full}{}", &name[prefix.len()..]);
            }
            prefix = prefix.rsplit_once('.').map_or("", |x| x.0);
        }
        key(file, name)
    }
    pub fn declare(&mut self, file: &str, items: &[Item]) -> Result<()> {
        let mut declared = Set::new();
        for item in items {
            for n in names(item) {
                let full = key(file, &n);
                if !declared.insert(n.clone()) {
                    return Err(invalid(format!("duplicate declaration {full}")));
                }
                self.symbols.entry(file.into()).or_default().insert(n, full.clone());
                self.defs.insert(full, item.clone());
            }
        }
        Ok(())
    }
    pub fn new(
        vfs: &leaf::Sources<'_>,
        modules: &Modules,
        cfg: &crate::Manifest,
        out: &mut crate::Diagnostics,
    ) -> Result<Self> {
        let mut idx = Index { roots: crate::config::roots_in(vfs, modules)?, ..Index::default() };
        for (file, items) in modules {
            idx.declare(file, items)?;
        }
        // Validate mounted project metadata once per repository using the
        // compiler's existing source listing, including Python-only mounts.
        let mut mounted = Map::new();
        for file in vfs.paths().filter(|file| file.starts_with('@')) {
            let prefix = tl_source::mount(file);
            if !prefix.is_empty() && !mounted.contains_key(prefix) {
                let (project, _) = crate::config::project_at(vfs, prefix).map_err(|e| e.context(prefix))?;
                mounted.insert(prefix, project);
            }
        }
        let mut signatures = Map::new();
        for (file, items) in modules {
            let prefix = tl_source::mount(file);
            let project = mounted.get(prefix).unwrap_or(cfg);
            for item in *items {
                let Item::Import { path, offset, alias, names } = item else { continue };
                let src = import_path(file, path)?;
                if let Some(rest) = path.strip_prefix('@') {
                    let dep = rest.split('/').next().unwrap();
                    // A same-repository mount is plain source: it has no store.
                    let decl = match project.deps.get(dep) {
                        None if project.mounts.contains_key(dep) => None,
                        None => return Err(invalid(format!("{file}: undeclared dependency {dep}"))),
                        Some(decl) => decl.store.as_ref(),
                    };
                    if !matches!(decl, None | Some(crate::DependencyStore::Enabled(false))) {
                        idx.readonly.insert(format!("{prefix}@{dep}/"));
                    }
                }
                if !names.is_empty() {
                    for (orig, local) in names {
                        vfs.ensure_current()?;
                        let k = (src.clone(), orig.clone());
                        if !signatures.contains_key(&k) {
                            match leaf::inspect_in(vfs, &src, orig) {
                                Ok(sig) => {
                                    signatures.insert(k.clone(), sig);
                                }
                                Err(e) => {
                                    let (source, at) = if vfs.contains(&src) {
                                        let at = leaf::symbol_offset(vfs, &src, orig).unwrap_or(0);
                                        (src.as_str(), at)
                                    } else {
                                        (file.as_str(), *offset)
                                    };
                                    out.error(source, at, "operation", e.context(&key(&src, orig)));
                                    continue;
                                }
                            }
                        }
                        idx.leaves
                            .insert(key(file, local), (src.clone(), orig.clone(), signatures[&k].clone()));
                    }
                    continue;
                }
                let glob = src.contains('*');
                if glob && alias.is_none() {
                    return Err(invalid("glob requires an alias"));
                }
                let pat = glob::Pattern::new(&src).map_err(|_| invalid("bad import pattern"))?;
                let mut found = false;
                for (other, defs) in modules {
                    let Some(ns) = namespace(&pat, alias.as_deref(), other) else { continue };
                    found = true;
                    idx.imported
                        .entry(file.clone())
                        .or_default()
                        .insert(if ns.is_empty() { format!(":{other}") } else { ns.clone() }, other.clone());
                    for def in *defs {
                        if matches!(def, Item::Import { .. }) {
                            continue;
                        }
                        for n in self::names(def) {
                            let local = if ns.is_empty() { n.clone() } else { format!("{ns}.{n}") };
                            if idx
                                .symbols
                                .entry(file.clone())
                                .or_default()
                                .insert(local.clone(), key(other, &n))
                                .is_some()
                            {
                                return Err(invalid(format!("duplicate {local} in {file}")));
                            }
                        }
                    }
                }
                if !found {
                    out.error(file, *offset, "import", invalid(format!("missing module {src}")));
                }
            }
        }
        out.finish_phase()?;
        // Keep parsed declarations immutable. Only list-of-record fields need
        // replacing, after forward references and cross-module imports resolve.
        let mut replacements = Vec::new();
        for (k, item) in &idx.defs {
            let (f, _) = split(k);
            match item {
                Item::Record(_, fields) => {
                    if let Cow::Owned(bound) = idx.bind_fields(f, fields)? {
                        replacements.push((k.clone(), bound));
                    }
                }
                Item::Union(_, names) => {
                    for n in names {
                        idx.record(f, n)?;
                    }
                }
                _ => (),
            }
        }
        for (k, bound) in replacements {
            let Some(Item::Record(_, fields)) = idx.defs.get_mut(&k) else { unreachable!() };
            *fields = bound;
        }
        Ok(idx)
    }
    pub fn bind_fields<'a>(&self, file: &str, fields: &'a Schema) -> Result<Cow<'a, Schema>> {
        if fields.is_empty() || fields.iter().filter(|f| f.key).count() > 1 {
            return Err(invalid("invalid record schema"));
        }
        let mut out = Cow::Borrowed(fields);
        for (i, field) in fields.iter().enumerate() {
            if let Cow::Owned(ty) = self.stored(file, &field.ty)? {
                out.to_mut()[i].ty = ty;
            }
        }
        Ok(out)
    }
    pub fn stored<'a>(&self, file: &str, ty: &'a TypeSpec) -> Result<Cow<'a, TypeSpec>> {
        if matches!(ty.non_nullable(), TypeSpec::Named(_)) {
            return Err(invalid("fields must be flat"));
        }
        list_element(ty, |name| self.record(file, name))
    }

    pub fn leaf_cell(&self, file: &str, ty: TypeSpec) -> Result<TypeSpec> {
        match list_element(&ty, |name| self.leaf_record(file, name))? {
            Cow::Borrowed(_) => Ok(ty),
            Cow::Owned(bound) => Ok(bound),
        }
    }
    pub fn projection<'a>(&self, file: &str, ty: &'a TypeSpec) -> Result<(&'a str, Cow<'a, Schema>)> {
        match ty.non_nullable() {
            TypeSpec::Named(name) => Ok((name, Cow::Owned(self.leaf_record(file, name)?))),
            TypeSpec::Record(name, fields) => Ok((name, Cow::Borrowed(fields))),
            _ => Err(invalid("expected record")),
        }
    }

    pub fn record(&self, file: &str, n: &str) -> Result<Schema> {
        Ok(self.record_definition(file, n)?.1.clone())
    }

    pub fn record_definition(&self, file: &str, n: &str) -> Result<(&String, &Schema)> {
        match self.defs.get(&self.resolve(file, n)) {
            Some(Item::Record(name, schema)) => Ok((name, schema)),
            _ => Err(invalid(format!("{file}: unknown or non-record type {n}"))),
        }
    }

    // Leaf annotations name the exported class or struct, not the local
    // module alias. Search only declarations in this file and direct imports.
    // Explicit .tlane references always go through record_definition.
    pub fn leaf_record(&self, file: &str, name: &str) -> Result<Schema> {
        let file = crate::physical(file);
        let imports = self.imported.get(file).into_iter().flat_map(|m| m.values().map(String::as_str));
        let mut candidates = std::iter::once(file).chain(imports).filter_map(|module| {
            match self.defs.get(&key(module, name)) {
                Some(Item::Record(_, schema)) => Some(schema),
                _ => None,
            }
        });
        let schema = candidates.next().ok_or_else(|| invalid(format!("{file}: unknown record {name}")))?;
        if candidates.any(|other| other != schema) {
            return Err(invalid(format!("{file}: ambiguous generated record {name}")));
        }
        Ok(schema.clone())
    }
}
// Binding is deliberately shallow: a list element must be a flat record.
// This also rules out recursive references without walking a type graph.
fn list_element(ty: &TypeSpec, resolve: impl FnOnce(&str) -> Result<Schema>) -> Result<Cow<'_, TypeSpec>> {
    use TypeSpec::{List, Named, Nullable, Record};
    let List(inner) = ty.non_nullable() else { return Ok(Cow::Borrowed(ty)) };
    let Named(name) = inner.non_nullable() else { return Ok(Cow::Borrowed(ty)) };
    let fields = resolve(name)?;
    if fields.iter().any(|f| matches!(f.ty.non_nullable(), List(_) | Named(_) | Record(..))) {
        return Err(invalid(format!("{name}: list elements must be flat and list-free")));
    }
    let wrap = |source: &TypeSpec, value| {
        if matches!(source, Nullable(_)) { Nullable(Box::new(value)) } else { value }
    };
    let child = wrap(inner, Record(name.clone(), fields));
    Ok(Cow::Owned(wrap(ty, List(Box::new(child)))))
}
