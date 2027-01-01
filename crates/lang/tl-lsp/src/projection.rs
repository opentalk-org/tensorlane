//! Editor scopes for postfix fields. A scope is captured by the parser even
//! for unfinished lists. Only the compiler checks or reconciles schemas.
use super::{Expr, Kind, Map, Set, Token, Value, index::Index, json};

mod tokens;
pub(super) use tokens::{PickItem, complete, fields, items};

#[derive(Default)]
struct Writer {
    table: String,
    extra: Set<String>,
    filters: Vec<usize>,
}

enum Filter {
    Omit(Set<String>),
    Pick(Map<String, String>),
}

#[derive(Default)]
struct Column {
    occurrences: usize,
    merged: bool,
    paths: Set<String>,
}

impl Column {
    fn available(&self, writers: usize) -> bool {
        self.merged || self.occurrences == writers
    }
}

#[derive(Default)]
pub(super) struct Columns {
    writers: usize,
    fields: Map<String, Column>,
}

pub(super) struct Selection {
    pub end: usize,
    pub paths: Set<String>,
    pub optional: bool,
}

impl Columns {
    pub fn select(&self, token: Token<'_>, optional: bool) -> Selection {
        let paths = self
            .fields
            .get(token.text)
            .filter(|col| optional || col.available(self.writers))
            .map(|col| col.paths.clone())
            .unwrap_or_default();
        Selection { end: token.end, paths, optional }
    }
}

#[derive(Default)]
pub(super) struct Scope {
    pub historical: bool,
    shared: bool,
    optional: Set<String>,
    writers: Vec<Writer>,
    filters: Vec<Filter>,
    pub binding: String,
}

impl Scope {
    pub fn new(source: &Expr) -> Self {
        let mut scope = Self { shared: source.shared_spread(), ..Self::default() };
        scope.collect(source);
        scope
    }

    // A later unfinished statement suppresses the checked map. Reuse the
    // same selector scopes to complete references to earlier bindings.
    pub fn binding(source: &Expr, prefix: &str, name: &str) -> Option<Self> {
        if !matches!(source, Expr::Ref(_) | Expr::Version(..) | Expr::Extend { .. } | Expr::Project { .. })
            && !matches!(source, Expr::List(xs) if matches!(xs.first(), Some(Expr::Spread(_))))
        {
            return None;
        }
        let mut scope = Self::new(source);
        scope.binding = format!("{prefix}{name}");
        for writer in &mut scope.writers {
            if !writer.table.is_empty() {
                writer.table.insert_str(0, prefix);
            }
        }
        Some(scope)
    }

    pub fn fill(&self, index: &mut Index) {
        let columns = self.columns(index);
        for (field, column) in columns.fields {
            let optional = self.optional.contains(&field);
            if column.occurrences < columns.writers && !optional {
                continue;
            }
            let paths = column.paths;
            let path = format!("{}.{field}", self.binding);
            if index.names.contains_key(&path) {
                continue;
            }
            // Two writers can have distinct types. Do not select one arbitrarily.
            let origin =
                if !optional && paths.len() == 1 { index.names.get(paths.first().unwrap()) } else { None };
            if let Some(def) = origin.or_else(|| index.names.get(&self.binding)) {
                let mut prop = def.clone();
                prop.hint = false;
                if origin.is_none() {
                    prop.role = "property";
                    prop.detail.clear();
                }
                index.names.insert(path, prop);
            }
        }
    }

    // Retain names only, never copy literal payloads or operation bodies.
    fn collect(&mut self, expr: &Expr) {
        let start = self.writers.len();
        match expr {
            Expr::Project { source, fields, omit: true } => {
                self.collect(source);
                let names: Set<_> = fields.iter().map(|f| f.source.clone()).collect();
                self.optional.retain(|name| !names.contains(name));
                for w in &mut self.writers[start..] {
                    w.extra.retain(|name| !names.contains(name));
                    w.filters.push(self.filters.len());
                }
                self.filters.push(Filter::Omit(names));
            }
            Expr::Project { source, fields, omit: false } => {
                self.collect(source);
                let map: Map<String, String> =
                    fields.iter().map(|f| (f.source.clone(), f.output().to_owned())).collect();
                self.optional = std::mem::take(&mut self.optional)
                    .into_iter()
                    .filter_map(|name| map.get(&name).cloned())
                    .collect();
                self.optional.extend(fields.iter().filter(|f| f.optional).map(|f| f.output().to_owned()));
                for w in &mut self.writers[start..] {
                    w.extra = std::mem::take(&mut w.extra)
                        .into_iter()
                        .filter_map(|name| map.get(&name).cloned())
                        .collect();
                    w.filters.push(self.filters.len());
                }
                self.filters.push(Filter::Pick(map));
            }
            Expr::Extend { source, cols } => {
                self.collect(source);
                for w in &mut self.writers[start..] {
                    w.extra.extend(cols.iter().flat_map(|c| c.names.iter().cloned()));
                }
            }
            Expr::Version(source, _) => {
                // Definitions follow the source, but a live sample here would read today's rows.
                self.historical = true;
                self.collect(source);
            }
            Expr::Spread(source) => self.collect(source),
            Expr::List(xs) if matches!(xs.first(), Some(Expr::Spread(_))) => {
                for writer in xs {
                    self.collect(writer);
                }
            }
            Expr::List(xs) if !xs.is_empty() => self.collect(&xs[0]),
            _ => {
                let mut writer = Writer::default();
                match expr {
                    Expr::Ref(name) => writer.table.clone_from(name),
                    Expr::Record(fields) => writer.extra.extend(fields.iter().map(|(k, _)| k.clone())),
                    Expr::Literal(_) => {
                        writer.extra.insert("value".into());
                    }
                    _ => {}
                }
                self.writers.push(writer);
            }
        }
    }

    // Count each occurrence even if repeated writers resolve to the same
    // declaration. Navigation still lists each contributing path only once.
    pub fn columns(&self, index: &Index) -> Columns {
        let mut found = Columns::default();
        for writer in &self.writers {
            let names = if writer.table.contains('*') {
                let Ok(pat) = glob::Pattern::new(&writer.table) else { return Columns::default() };
                index.bindings.iter().filter(|n| pat.matches(n)).collect::<Vec<_>>()
            } else {
                vec![&writer.table]
            };
            if names.is_empty() {
                return Columns::default();
            }
            for table in names {
                let mut columns = Map::new();
                let prefix = format!("{table}.");
                for (path, def) in index.names.range(prefix.clone()..) {
                    let Some(field) = path.strip_prefix(&prefix) else { break };
                    if !matches!(def.role, "property" | "temp") || field.contains('.') {
                        continue;
                    }
                    let mut name = field;
                    let mut keep = true;
                    for &id in &writer.filters {
                        match &self.filters[id] {
                            Filter::Omit(set) => {
                                if set.contains(name) {
                                    keep = false;
                                    break;
                                }
                            }
                            Filter::Pick(map) => {
                                if let Some(out) = map.get(name) {
                                    name = out.as_str();
                                } else {
                                    keep = false;
                                    break;
                                }
                            }
                        }
                    }
                    if keep {
                        columns.insert(name.to_owned(), path.clone());
                    }
                }
                for field in &writer.extra {
                    columns.insert(field.clone(), format!("{}.{field}", self.binding));
                }
                found.writers += 1;
                for (field, path) in columns {
                    let col = found.fields.entry(field).or_default();
                    col.occurrences += 1;
                    col.paths.insert(path);
                }
            }
        }
        // An intervening extend operates on the reconciled table. An
        // earlier optional field is now present on every output row.
        if !self.shared {
            for name in &self.optional {
                if let Some(col) = found.fields.get_mut(name) {
                    col.merged = true;
                }
            }
        }
        found
    }
}

enum Origin<'a> {
    Extend(&'a str, &'a super::syntax::Binding),
    Alias { alias: &'a str, temp: bool, ty: Option<&'a super::TypeSpec> },
}

impl<'a> Origin<'a> {
    fn is_temp(&self) -> bool {
        match self {
            Self::Extend(_, col) => col.persist == tl_graph::PersistMode::Ephemeral,
            Self::Alias { temp, .. } => *temp,
        }
    }

    fn ty(&self) -> Option<&'a super::TypeSpec> {
        match self {
            Self::Extend(_, col) => col.ty.as_ref(),
            Self::Alias { ty, .. } => *ty,
        }
    }

    /// Where the statement with the tokens `part` writes the column's name.
    fn token<'t, 's>(&self, part: &'t [Token<'s>]) -> Option<&'t Token<'s>> {
        match self {
            Self::Extend(name, col) => part.iter().find(|t| t.start >= col.span.start && t.text == *name),
            Self::Alias { alias, .. } => {
                part.windows(2).rev().find(|w| w[0].text == "as" && w[1].text == *alias).map(|w| &w[1])
            }
        }
    }
}

fn origins<'a>(expr: &'a Expr, out: &mut Map<&'a str, Origin<'a>>) {
    match expr {
        Expr::Project { source, fields, omit: true } => {
            origins(source, out);
            for f in fields {
                out.remove(f.source.as_str());
            }
        }
        Expr::Project { source, fields, omit: false } => {
            origins(source, out);
            let mut next = Map::new();
            for f in fields {
                let prev = out.remove(f.source.as_str());
                if f.alias.is_some() {
                    let temp = prev.as_ref().is_some_and(Origin::is_temp);
                    let ty = prev.as_ref().and_then(Origin::ty);
                    next.insert(f.output(), Origin::Alias { alias: f.output(), temp, ty });
                } else if let Some(origin) = prev {
                    next.insert(f.output(), origin);
                }
            }
            *out = next;
        }
        Expr::Extend { source, cols } => {
            origins(source, out);
            for col in cols {
                out.extend(col.names.iter().map(|name| (name.as_str(), Origin::Extend(name.as_str(), col))));
            }
        }
        _ => {}
    }
}

/// Where a statement writes the columns that it adds or renames itself.
pub(super) fn columns<'a, 't, 's>(source: &'a Expr, part: &'t [Token<'s>]) -> Map<&'a str, &'t Token<'s>> {
    let mut cols = Map::new();
    origins(source, &mut cols);
    cols.into_iter().filter_map(|(name, origin)| Some((name, origin.token(part)?))).collect()
}

pub(super) fn declare(
    source: &Expr,
    table: Option<&tl_graph::PortRef>,
    name: &str,
    part: &[Token<'_>],
    mut add: impl FnMut(&str, &Token<'_>, &'static str, String, bool),
) {
    let mut cols = Map::new();
    origins(source, &mut cols);
    for (c, origin) in cols {
        let Some(t) = origin.token(part) else { continue };
        let ty = table.and_then(|t| t.schema.iter().find(|f| f.name == c).map(|f| &f.ty)).or(origin.ty());
        let detail = ty.map_or_else(String::new, |x| format!(": {x}"));
        let temp = table.map_or_else(|| origin.is_temp(), |t| t.temp.contains(c));
        add(
            &format!("{name}.{c}"),
            t,
            if temp { "temp" } else { "property" },
            detail,
            ty.is_some() && matches!(origin, Origin::Extend(_, col) if col.ty.is_none()),
        );
    }
    // A partial edit suppresses the checked map. Keep local names available
    // without inferring any types in the editor.
    if table.is_none() {
        let first = if let Expr::List(xs) = source { xs.first() } else { Some(source) };
        if let Some(Expr::Record(fields)) = first {
            for (field, _) in fields {
                if let Some(w) = part.windows(2).find(|w| w[0].text == field && w[1].text == ":") {
                    add(&format!("{name}.{field}"), &w[0], "property", String::new(), false);
                }
            }
        }
    }
}
