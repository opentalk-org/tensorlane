use super::{
    Expr, Item, Kind, Map, Result, Schema, Set, SourceMap, Token, TypeSpec, Value, projection, runtime,
    syntax,
};

#[derive(Clone)]
pub(super) struct Definition {
    pub file: String,
    pub start: usize,
    pub end: usize,
    pub role: &'static str,
    pub detail: String,
    pub hint: bool,
}
#[derive(Default)]
pub(super) struct Index {
    pub names: Map<String, Definition>,
    pub declarations: Map<usize, &'static str>,
    pub keywords: Set<usize>,
    pub scopes: Map<usize, projection::Scope>,
    pub selected: Map<usize, projection::Selection>,
    pub help: Map<usize, (usize, String)>,
    pub imports: Map<usize, (usize, String)>,
    pub tune: Set<usize>,
    pub functions: Map<String, super::signature::Function>,
    pub bindings: Set<String>,
    pub records: Map<String, Schema>,
    pub constants: Set<String>,
    // Identifier byte ranges only. The flag excludes unresolvable local scopes
    // and named argument labels from live previews.
    symbols: Map<usize, (usize, bool)>,
    qualified: Map<usize, String>,
}

/// Read the full token path even if spaces or comments surround the dots.
pub(super) fn qualified(tokens: &[Token<'_>], i: usize) -> Option<String> {
    let mut start = i;
    while start >= 2 && tokens[start - 1].text == "." && tokens[start - 2].kind == Kind::Ident {
        start -= 2;
    }
    (start != i).then(|| tokens[start..=i].iter().map(|t| t.text).collect())
}
pub(super) fn ty(t: &TypeSpec) -> String {
    t.to_string()
}
fn schema(fields: &Schema) -> String {
    let parts: Vec<_> = fields.iter().map(|f| format!("{}: {}", f.name, ty(&f.ty))).collect();
    format!(": {{ {} }}", parts.join(", "))
}

impl Index {
    pub fn lookup<'a>(&'a self, src: &'a str, at: usize, live: bool) -> Option<&'a str> {
        let (&start, &(end, allowed)) = self.symbols.range(..=at).next_back()?;
        if end < at || (live && !allowed) || self.keywords.contains(&start) {
            return None;
        }
        if let Some(s) = self.selected.get(&start) {
            return s.paths.first().filter(|_| s.paths.len() == 1).map(String::as_str);
        }
        Some(self.qualified.get(&start).map_or(&src[start..end], String::as_str))
    }

    pub fn new(
        vfs: &crate::leaf::Sources<'_>,
        path: &str,
        map: Option<&SourceMap>,
        signatures: bool,
    ) -> Result<Self> {
        let mut index = Index::default();
        let mut modules = Map::from([(path.to_owned(), vec![String::new()])]);
        let mut files = Map::new();
        let mut selections = vec![];
        let mut records = Vec::new();
        let mut incomplete = Vec::new();
        let mut configured = Vec::new();
        // Imports only expose a module's own definitions. Unrelated files
        // never need to be parsed to build the focused document index.
        for p in std::iter::once(path).chain(vfs.paths().map(String::as_str).filter(|p| *p != path)) {
            if !modules.contains_key(p) {
                continue;
            }
            let src = vfs.text(p)?;
            let mut keywords = Set::new();
            let src = match syntax::lex(src) {
                Ok(_) => src,
                Err(err) => &src[..crate::diagnostics::syntax_offset(src, &err.to_string())],
            };
            let Ok(sections) = syntax::inspect(src, &mut keywords, |offset, expr| {
                if p == path && signatures {
                    index.scopes.insert(offset, projection::Scope::new(expr));
                }
            }) else {
                continue;
            };
            if p == path {
                index.keywords = keywords;
                for (_, item) in &sections {
                    if let Item::Import { path: source, alias, names, .. } = item
                        && names.is_empty()
                    {
                        let Ok(source) = crate::index::import_path(path, source) else { continue };
                        let Ok(pattern) = glob::Pattern::new(&source) else { continue };
                        for target in vfs.paths().filter(|p| p.ends_with(".tlane")) {
                            let Some(ns) = crate::index::namespace(&pattern, alias.as_deref(), target) else {
                                continue;
                            };
                            if ns.contains('.') {
                                index.names.insert(
                                    ns.clone(),
                                    Definition {
                                        file: target.clone(),
                                        start: 0,
                                        end: 0,
                                        role: "namespace",
                                        detail: String::new(),
                                        hint: false,
                                    },
                                );
                            }
                            let prefix = if ns.is_empty() { ns } else { format!("{ns}.") };
                            modules.entry(target.clone()).or_default().push(prefix);
                        }
                    }
                }
            }
            files.insert(p.to_owned(), (src, sections));
        }
        for (file, prefixes) in modules {
            let Some((src, sections)) = files.remove(&file) else { continue };
            let tokens: Vec<_> = syntax::lex(src)?.into_iter().filter(|t| t.kind != Kind::Comment).collect();
            if file == path {
                super::guidance::record(&mut index, &tokens);
                for (offset, fields) in projection::fields(&tokens, &index.keywords) {
                    let names = projection::names(fields);
                    for (t, _) in &names {
                        index.symbols.insert(t.start, (t.end, false));
                    }
                    selections.push((offset, names));
                }
            }
            for (range, item) in sections {
                let start = tokens.partition_point(|t| t.start < range.start);
                let end = tokens.partition_point(|t| t.end <= range.end);
                let part = &tokens[start..end];
                if file == path {
                    let top = matches!(&item, Item::Let(b) if !matches!(b.value.source(), Expr::Loop { .. }));
                    let declaration = matches!(item, Item::Let(_) | Item::External(..));
                    for (i, t) in part.iter().enumerate() {
                        if t.kind == Kind::Ident {
                            let label = part.get(i + 1).is_some_and(|n| matches!(n.text, "=" | ":"));
                            let allowed = (top && !label) || (declaration && i == 1);
                            index
                                .symbols
                                .insert(t.start, (t.end, allowed && !index.keywords.contains(&t.start)));
                            if let Some(name) = qualified(part, i) {
                                index.qualified.insert(t.start, name);
                            }
                        } else if t.kind == Kind::Sql {
                            for (range, name) in
                                super::semantic::splices(t).chain(super::semantic::sql_fields(t))
                            {
                                index.symbols.insert(range.start, (range.end, top));
                                index.qualified.insert(range.start, name);
                            }
                        }
                    }
                }
                for prefix in &prefixes {
                    let local = file == path;
                    let mut add = |name: &str, t: &Token<'_>, role, detail: String, hint: bool| {
                        if local {
                            index.declarations.insert(t.start, role);
                            if role == "property" || role == "temp" && name.contains('.') {
                                index.qualified.insert(t.start, name.to_owned());
                                index.symbols.insert(t.start, (t.end, role == "property"));
                            }
                        }
                        if !local && matches!(item, Item::Import { .. }) {
                            return;
                        }
                        let def =
                            Definition { file: file.clone(), start: t.start, end: t.end, role, detail, hint };
                        index.names.insert(format!("{prefix}{name}"), def);
                    };
                    match &item {
                        Item::Import { path: source, alias, names, .. } => {
                            if local
                                && let Some(s) = part.iter().find(|t| t.kind == Kind::String)
                                && let Ok(f) = crate::index::import_path(path, source)
                            {
                                index.imports.insert(s.start, (s.end, f));
                            }
                            if let Some(a) = alias {
                                add(a, &part[part.len() - 1], "namespace", String::new(), false);
                            }
                            for (original, n) in names {
                                if let Some(t) = part.iter().find(|t| t.text == n) {
                                    let function = (signatures && local)
                                        .then(|| {
                                            let src = crate::index::import_path(path, source).ok()?;
                                            super::signature::inspect(vfs, &src, original)
                                        })
                                        .flatten();
                                    let detail = function.as_ref().map(|f| f.detail()).unwrap_or_default();
                                    add(n, t, "op", detail, false);
                                    if local && let Some(f) = function {
                                        index.functions.insert(n.clone(), f);
                                    }
                                }
                            }
                        }
                        Item::Record(n, fields) => {
                            add(n, &part[1], "type", schema(fields), false);
                            if signatures {
                                index.records.insert(format!("{prefix}{n}"), fields.clone());
                            }
                            for f in fields {
                                if let Some(t) =
                                    part.windows(2).find(|w| w[0].text == f.name && w[1].text == ":")
                                {
                                    add(
                                        &format!("{n}.{}", f.name),
                                        &t[0],
                                        "property",
                                        format!(": {}", ty(&f.ty)),
                                        false,
                                    );
                                }
                            }
                        }
                        Item::Union(n, variants) => {
                            add(n, &part[1], "type", format!(" = {}", variants.join(" | ")), false)
                        }
                        Item::Fn(n, args, ..) => {
                            add(n, &part[1], "function", format!("({})", args.join(", ")), false);
                            index
                                .functions
                                .insert(format!("{prefix}{n}"), super::signature::Function::local(args));
                        }
                        Item::Op(n, expr, actor) => {
                            if let Expr::Call(class, _) = expr {
                                configured.push((format!("{prefix}{n}"), format!("{prefix}{class}")));
                            }
                            let role = if actor.is_some() { "actor" } else { "op" };
                            add(n, &part[1 + usize::from(actor == &Some(true))], role, String::new(), false);
                        }
                        Item::External(name, decl) => {
                            use crate::syntax::ExternalSchema;
                            index.bindings.insert(format!("{prefix}{name}"));
                            let detail = match decl {
                                ExternalSchema::Named(n) => {
                                    records.push((format!("{prefix}{name}"), format!("{prefix}{n}")));
                                    format!(": {n}")
                                }
                                ExternalSchema::Inline(fields) => schema(fields),
                            };
                            if local {
                                index.bindings.insert(name.clone());
                            }
                            add(name, &part[1], "table", detail, false);
                            if let ExternalSchema::Inline(fields) = decl {
                                for f in fields {
                                    if let Some(t) =
                                        part[3..].windows(2).find(|w| w[0].text == f.name && w[1].text == ":")
                                    {
                                        add(
                                            &format!("{name}.{}", f.name),
                                            &t[0],
                                            "property",
                                            format!(": {}", ty(&f.ty)),
                                            false,
                                        );
                                    }
                                }
                            }
                        }
                        Item::Let(binding) => {
                            for (ordinal, n) in binding.names.iter().enumerate() {
                                index.bindings.insert(format!("{prefix}{n}"));
                                // Syntax colors must be stable before and after type checking.
                                use syntax::Clause;
                                let constant = match &binding.value {
                                    Expr::Literal(_) | Expr::Record(_) => true,
                                    Expr::List(xs) => {
                                        xs.iter().all(|e| matches!(e, Expr::Literal(_) | Expr::Record(_)))
                                    }
                                    Expr::Call(_, args) => {
                                        matches!(args.scope, Clause::GroupAll | Clause::CogroupAll)
                                    }
                                    _ => false,
                                };
                                if constant {
                                    index.constants.insert(format!("{prefix}{n}"));
                                }
                                let table = map.and_then(|m| m.tables.get(&format!("{file}:{n}")));
                                let role = match &binding.value {
                                    _ if binding.temp => "temp",
                                    Expr::Loop { .. } => "loop",
                                    _ if table.is_some() => "table",
                                    Expr::Call(name, _) if name == "secret" => "variable",
                                    _ => "table",
                                };
                                let detail = if let Some(t) = table {
                                    schema(&t.schema)
                                } else if let Some(variant) = binding.variants.get(ordinal) {
                                    format!(": {variant}")
                                } else if let Some(t) = &binding.ty {
                                    format!(": {}", ty(t))
                                } else if let Expr::Literal(v) = &binding.value {
                                    match serde_json::from_str::<Value>(v).map_err(runtime)? {
                                        Value::Bool(_) => ": bool",
                                        Value::String(_) => ": str",
                                        Value::Number(x) if x.is_f64() => ": float",
                                        Value::Number(_) => ": int",
                                        _ => "",
                                    }
                                    .into()
                                } else {
                                    String::new()
                                };
                                if let Some(t) = part.iter().find(|t| t.text == n) {
                                    let hint = binding.variants.is_empty()
                                        && binding.ty.is_none()
                                        && !detail.is_empty();
                                    add(n, t, role, detail, hint);
                                }
                                if local {
                                    for (_, scope) in index.scopes.range_mut(range.clone()) {
                                        scope.binding.clone_from(n);
                                    }
                                }
                                projection::declare(&binding.value, table, n, part, &mut add);
                                if table.is_none() && signatures {
                                    if let Some(TypeSpec::Named(record)) = &binding.ty {
                                        records.push((format!("{prefix}{n}"), format!("{prefix}{record}")));
                                    } else if let Some(scope) =
                                        projection::Scope::binding(&binding.value, prefix, n)
                                    {
                                        incomplete.push(scope);
                                    }
                                }
                            }
                        }
                        Item::Tune(..) if local => {
                            index
                                .tune
                                .extend(part.windows(2).filter(|w| w[1].text == "=").map(|w| w[0].start));
                        }
                        _ => {}
                    }
                }
            }
        }
        for (name, class) in configured {
            if let Some(f) = index.functions.get(&class).map(|f| f.bound()) {
                if let Some(def) = index.names.get_mut(&name) {
                    def.detail = format!(" · {class}{}", f.detail());
                }
                index.functions.insert(name, f);
            }
        }
        for (table, record) in records {
            let mut fields = vec![];
            for (key, def) in index.names.range(format!("{record}.")..) {
                let Some(field) = key.strip_prefix(&format!("{record}.")) else { break };
                fields.push((format!("{table}.{field}"), def.clone()));
            }
            index.names.extend(fields);
        }
        if let Some(map) = map {
            let prefix = format!("{path}:");
            for (key, table) in map.tables.range(prefix.clone()..) {
                let Some(name) = key.strip_prefix(&prefix) else { break };
                let Some(origin) = index.names.get(name).cloned() else { continue };
                for field in &table.schema {
                    let qualified = format!("{name}.{}", field.name);
                    let detail = format!(": {}", ty(&field.ty));
                    index.names.entry(qualified).or_insert_with(|| Definition {
                        role: if table.temp.contains(&field.name) { "temp" } else { "property" },
                        detail,
                        hint: false,
                        ..origin.clone()
                    });
                }
            }
        }
        for scope in incomplete {
            scope.fill(&mut index);
        }
        for (offset, names) in selections {
            let columns = index.scopes.get(&offset).map(|scope| scope.columns(&index)).unwrap_or_default();
            for (t, optional) in names {
                index.selected.insert(t.start, columns.select(t, optional));
            }
        }
        Ok(index)
    }
}
