use super::{Item, Map, Result, Schema, Set, TypeSpec, invalid, leaf, repo_path, syntax};

pub type Modules = Map<String, Vec<Item>>;
#[cfg(test)]
pub fn parse_repo(vfs: &dyn tl_source::Vfs) -> Result<Modules> {
    Ok(parse_in(&leaf::Sources::new(vfs)?)?.0)
}

pub(crate) fn parse_in(vfs: &leaf::Sources<'_>) -> Result<(Modules, Map<String, usize>)> {
    parse_diagnostics(vfs, &mut crate::Diagnostics::default())
}
pub(crate) fn parse_diagnostics(
    vfs: &leaf::Sources<'_>,
    out: &mut crate::Diagnostics,
) -> Result<(Modules, Map<String, usize>)> {
    let mut modules = Map::new();
    let mut offsets = Map::new();
    for path in vfs.paths().filter(|p| p.ends_with(".tlane")) {
        vfs.ensure_current()?;
        let text = vfs.text(path)?;
        match syntax::parse_indexed(text, |name, offset| {
            offsets.insert(key(path, name), offset);
        }) {
            Ok(items) => {
                modules.insert(path.clone(), items);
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
        let mut signatures = Map::new();
        for (file, items) in modules {
            let root = if file.starts_with('@') {
                file.split_once('/').map_or("", |(n, _)| &file[..=n.len()])
            } else {
                ""
            };
            for item in items {
                let Item::Import { path, alias, names } = item else { continue };
                let mut src = path.clone();
                if let Some(rest) = path.strip_prefix('@') {
                    let dep = rest.split_once('/').ok_or_else(|| invalid("missing dependency path"))?.0;
                    let decl =
                        cfg.deps.get(dep).ok_or_else(|| invalid(format!("undeclared dependency {dep}")))?;
                    if !matches!(decl.store, None | Some(crate::DependencyStore::Enabled(false))) {
                        idx.readonly.insert(format!("@{dep}/"));
                    }
                } else if !path.starts_with("pkg:") {
                    src = format!("{root}{path}");
                }
                if !src.starts_with("pkg:") {
                    repo_path(&src)?;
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
                                        let text = vfs.text(&src)?;
                                        let at = ["def ", "class ", "fn "]
                                            .into_iter()
                                            .find_map(|prefix| text.find(&format!("{prefix}{orig}")))
                                            .unwrap_or(0);
                                        (src.as_str(), at)
                                    } else {
                                        (file.as_str(), vfs.text(file)?.find(path).unwrap_or(0))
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
                for (other, defs) in modules.iter().filter(|(p, _)| {
                    pat.matches_with(
                        p,
                        glob::MatchOptions { require_literal_separator: true, ..Default::default() },
                    )
                }) {
                    found = true;
                    let stem = other.rsplit('/').next().unwrap().trim_end_matches(".tlane");
                    let ns = match alias {
                        Some(a) if glob => format!("{a}.{stem}"),
                        Some(a) => a.clone(),
                        None => String::new(),
                    };
                    idx.imported
                        .entry(file.clone())
                        .or_default()
                        .insert(if ns.is_empty() { format!(":{other}") } else { ns.clone() }, other.clone());
                    for def in defs {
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
                    out.error(
                        file,
                        vfs.text(file)?.find(path).unwrap_or(0),
                        "import",
                        invalid(format!("missing module {src}")),
                    );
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
        match self.defs.get(&self.resolve(file, n)) {
            Some(Item::Record(_, s)) => Ok(s.clone()),
            _ => Err(invalid(format!("{file}: unknown or non-record type {n}"))),
        }
    }
}
pub fn strip(t: &TypeSpec) -> &TypeSpec {
    if let TypeSpec::Nullable(t) = t { t } else { t }
}
