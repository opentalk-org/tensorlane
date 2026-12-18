use super::{Item, Map, Result, Schema, Set, TypeSpec, invalid, leaf, repo_path, syntax};

pub type Modules<'a> = Map<String, &'a [Item]>;

pub(crate) struct Module {
    items: Vec<Item>,
    offsets: Vec<std::ops::Range<usize>>,
}

impl Module {
    pub(crate) fn parse(text: &str) -> Result<Self> {
        let mut offsets = Vec::new();
        let items = syntax::parse_indexed(text, |name, offset| offsets.push(offset..offset + name.len()))?;
        Ok(Self { items, offsets })
    }
}

pub(crate) fn parse_in<'a>(vfs: &'a leaf::Sources<'_>) -> Result<(Modules<'a>, Map<String, usize>)> {
    parse_diagnostics(vfs, &mut crate::Diagnostics::default())
}
pub(crate) fn parse_diagnostics<'a>(
    vfs: &'a leaf::Sources<'_>,
    out: &mut crate::Diagnostics,
) -> Result<(Modules<'a>, Map<String, usize>)> {
    let mut modules = Map::new();
    let mut offsets = Map::new();
    for path in vfs.paths().filter(|p| p.ends_with(".tlane")) {
        vfs.ensure_current()?;
        let text = vfs.text(path)?;
        match vfs.pipeline(path) {
            Ok(module) => {
                for range in &module.offsets {
                    offsets.insert(key(path, &text[range.clone()]), range.start);
                }
                modules.insert(path.clone(), module.items.as_slice());
            }
            Err(err) => out.error(
                path,
                crate::diagnostics::syntax_offset(text, &err.to_string()),
                "syntax",
                err.context(path),
            ),
        }
    }
    out.finish_phase()?;
    Ok((modules, offsets))
}

pub fn names(item: &Item) -> Vec<String> {
    match item {
        Item::Let(b) => b.names.clone(),
        Item::External(n, _)
        | Item::Op(n, ..)
        | Item::Record(n, ..)
        | Item::Union(n, ..)
        | Item::Fn(n, ..) => vec![n.clone()],
        Item::Import { alias: Some(a), .. } => vec![a.clone()],
        Item::Import { names, .. } => names.iter().map(|(_, n)| n.clone()).collect(),
        _ => vec![],
    }
}
pub fn key(file: &str, name: &str) -> String {
    format!("{file}:{name}")
}
pub fn split(k: &str) -> (&str, &str) {
    k.rsplit_once(':').expect("indexed symbol")
}

// Keep the mount on package imports too. It selects the Python environment
// for both signature lookup and the worker's CallSpec.
pub(crate) fn import_path(file: &str, path: &str) -> Result<String> {
    if let Some(external) = path.strip_prefix('@') {
        let (_, local) = external.split_once('/').ok_or_else(|| invalid("missing dependency path"))?;
        if local.starts_with('@') {
            return Err(invalid("import must name a direct dependency"));
        }
    }
    if !path.starts_with("pkg:") {
        repo_path(path)?;
    }
    Ok(format!("{}{path}", leaf::root(file)))
}

/// Keep editor and compiler module namespaces identical, including glob imports.
pub(crate) fn namespace(pattern: &glob::Pattern, alias: Option<&str>, file: &str) -> Option<String> {
    let options = glob::MatchOptions { require_literal_separator: true, ..Default::default() };
    if leaf::root(pattern.as_str()) != leaf::root(file) || !pattern.matches_with(file, options) {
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
        let mut idx = Index::default();
        for (file, items) in modules {
            idx.declare(file, items)?;
        }
        // Validate mounted project metadata once per repository using the
        // compiler's existing source listing, including Python-only mounts.
        let mut mounted = Map::new();
        for file in vfs.paths().filter(|file| file.starts_with('@')) {
            let prefix = leaf::root(file);
            if !prefix.is_empty() && !mounted.contains_key(prefix) {
                let (project, _) = crate::config::project_at(vfs, prefix).map_err(|e| e.context(prefix))?;
                mounted.insert(prefix, project);
            }
        }
        let mut signatures = Map::new();
        for (file, items) in modules {
            let prefix = leaf::root(file);
            let project = mounted.get(prefix).unwrap_or(cfg);
            for item in *items {
                let Item::Import { path, offset, alias, names } = item else { continue };
                let src = import_path(file, path)?;
                if let Some(rest) = path.strip_prefix('@') {
                    let dep = rest.split('/').next().unwrap();
                    let decl = project
                        .deps
                        .get(dep)
                        .ok_or_else(|| invalid(format!("{file}: undeclared dependency {dep}")))?;
                    if !matches!(decl.store, None | Some(crate::DependencyStore::Enabled(false))) {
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
        for (k, item) in &idx.defs {
            let (f, _) = split(k);
            match item {
                Item::Record(_, s) => idx.check_fields(f, s, false)?,
                Item::Union(_, names) => {
                    for n in names {
                        idx.record(f, n)?;
                    }
                }
                _ => (),
            }
        }
        Ok(idx)
    }
    pub fn check_fields(&self, file: &str, fields: &Schema, flat: bool) -> Result<()> {
        if fields.is_empty() || fields.iter().filter(|f| f.key).count() > 1 {
            return Err(invalid("invalid record schema"));
        }
        for field in fields {
            let ty = strip(&field.ty);
            match ty {
                TypeSpec::Named(_) => return Err(invalid(format!("{} must be flat", field.name))),
                TypeSpec::List(_) if flat => return Err(invalid("nested list in record")),
                TypeSpec::List(inner) => {
                    if let TypeSpec::Named(n) = strip(inner) {
                        let k = self.resolve(file, n);
                        self.check_fields(split(&k).0, &self.record(file, n)?, true)?;
                    }
                }
                _ => (),
            }
        }
        Ok(())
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
pub fn strip(t: &TypeSpec) -> &TypeSpec {
    if let TypeSpec::Nullable(t) = t { t } else { t }
}
