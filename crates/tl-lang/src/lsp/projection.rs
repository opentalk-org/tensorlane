//! Editor scopes for postfix fields. A scope is captured by the parser even
//! for unfinished lists. Only the compiler checks or reconciles schemas.
use super::{Expr, Kind, Map, Set, Token, Value, index::Index, json};

#[derive(Default)]
struct Writer {
    table: String,
    extra: Set<String>,
    filters: Vec<usize>,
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
    shared: bool,
    optional: Set<String>,
    writers: Vec<Writer>,
    filters: Vec<(bool, Set<String>)>,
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
            Expr::Project { source, fields, omit, optional } => {
                self.collect(source);
                let names: Set<_> = fields.iter().cloned().collect();
                self.optional.retain(|name| names.contains(name) != *omit);
                self.optional.extend(optional.iter().cloned());
                for w in &mut self.writers[start..] {
                    w.extra.retain(|name| names.contains(name) != *omit);
                    w.filters.push(self.filters.len());
                }
                self.filters.push((*omit, names));
            }
            Expr::Extend { source, cols } => {
                self.collect(source);
                for w in &mut self.writers[start..] {
                    w.extra.extend(cols.iter().flat_map(|c| c.names.iter().cloned()));
                }
            }
            Expr::Version(source, _) | Expr::Spread(source) => self.collect(source),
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
                    if matches!(def.role, "property" | "temp")
                        && !field.contains('.')
                        && writer.filters.iter().all(|&id| {
                            let (omit, set) = &self.filters[id];
                            set.contains(field) != *omit
                        })
                    {
                        columns.insert(field.to_owned(), path.clone());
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

pub(super) fn names<'s>(tokens: &[Token<'s>]) -> Vec<(Token<'s>, bool)> {
    tokens
        .iter()
        .enumerate()
        .filter(|(_, t)| t.kind == Kind::Ident)
        .map(|(i, t)| (*t, tokens.get(i + 1).is_some_and(|next| next.text == "?")))
        .collect()
}

/// Keep field selectors out of file-level references, even if a binding
/// happens to have exactly the same spelling.
pub(super) fn fields<'a, 's>(
    tokens: &'a [Token<'s>],
    keywords: &'a Set<usize>,
) -> impl Iterator<Item = (usize, &'a [Token<'s>])> {
    tokens.iter().enumerate().filter_map(|(i, t)| {
        if !matches!(t.text, "pick" | "omit")
            || !keywords.contains(&t.start)
            || tokens.get(i + 1)?.text != "{"
        {
            return None;
        }
        let rest = &tokens[i + 2..];
        let count = rest.iter().take_while(|t| t.kind == Kind::Ident || matches!(t.text, "," | "?")).count();
        Some((t.start, &rest[..count]))
    })
}

fn writers(tokens: &[Token<'_>], index: &Index) -> Option<Value> {
    let mut parts = vec![];
    let mut rev = tokens.iter().rev();
    loop {
        match rev.next()?.text {
            "..." => break,
            "." => {
                let segment = rev.next()?;
                if segment.kind != Kind::Ident && segment.text != "*" {
                    return None;
                }
                parts.push(segment.text);
            }
            _ => return None,
        }
    }
    let mut names = Set::new();
    'writers: for binding in &index.bindings {
        let mut suffix = binding.as_str();
        for part in parts.iter().rev() {
            let Some((head, tail)) = suffix.split_once('.') else { continue 'writers };
            if *part != "*" && *part != head {
                continue 'writers;
            }
            suffix = tail;
        }
        names.insert(suffix);
    }
    Some(Value::Array(
        names.into_iter().map(|name| json!({"label":name,"kind":6,"detail":"Spread writer"})).collect(),
    ))
}

pub(super) fn complete(tokens: &[Token<'_>], index: &Index, marker_present: bool) -> Option<Value> {
    if matches!(tokens.last()?.text, "." | "...") {
        return writers(tokens, index);
    }
    let open = tokens.iter().rposition(|t| matches!(t.text, "{" | "}"))?;
    if tokens[open].text != "{" {
        return None;
    }
    let keyword = tokens[open.checked_sub(1)?];
    let scope = index.scopes.get(&keyword.start)?;
    let used: Set<_> = tokens[open + 1..].iter().map(|t| t.text).collect();
    let mut items = vec![];
    let mut optional = vec![];
    let columns = scope.columns(index);
    for (name, col) in columns.fields {
        if used.contains(name.as_str()) {
            continue;
        }
        if col.merged {
            items.push(json!({"label":name,"kind":5,"detail":"Nullable column"}));
        } else if col.occurrences == columns.writers {
            let detail = col
                .paths
                .iter()
                .filter_map(|p| index.names.get(p))
                .map(|d| d.detail.as_str())
                .collect::<Set<_>>()
                .into_iter()
                .collect::<Vec<_>>()
                .join(" / ");
            items.push(json!({"label":name,"kind":5,"detail":format!("column{detail}")}));
        } else if scope.shared && keyword.text == "pick" {
            let label = format!("{name}?");
            let insert = if marker_present { &name } else { &label };
            optional.push(json!({"label":label,"kind":5,"insertText":insert,"filterText":name,
                "detail":"Optional column · missing values become none"}));
        }
    }
    items.extend(optional);
    Some(Value::Array(items))
}

fn extensions<'a>(expr: &'a Expr, out: &mut Map<&'a str, &'a super::syntax::Binding>) {
    match expr {
        Expr::Project { source, fields, omit, .. } => {
            extensions(source, out);
            out.retain(|name, _| fields.iter().any(|f| f.as_str() == *name) != *omit);
        }
        Expr::Extend { source, cols } => {
            extensions(source, out);
            for col in cols {
                out.extend(col.names.iter().map(|name| (name.as_str(), col)));
            }
        }
        _ => {}
    }
}

pub(super) fn declare(
    source: &Expr,
    table: Option<&tl_graph::PortRef>,
    name: &str,
    part: &[Token<'_>],
    mut add: impl FnMut(&str, &Token<'_>, &'static str, String, bool),
) {
    let mut cols = Map::new();
    extensions(source, &mut cols);
    if !cols.is_empty()
        && let Some(start) = part.iter().position(|t| t.text == "extend")
    {
        for (c, col) in cols {
            let Some(t) = part[start..]
                .windows(2)
                .find(|w| w[0].text == c && matches!(w[1].text, "=" | ":" | "," | ")"))
            else {
                continue;
            };
            let ty =
                table.and_then(|t| t.schema.iter().find(|f| f.name == c).map(|f| &f.ty)).or(col.ty.as_ref());
            let detail = ty.map_or_else(String::new, |x| format!(": {x}"));
            add(
                &format!("{name}.{c}"),
                &t[0],
                if col.temp { "temp" } else { "property" },
                detail,
                ty.is_some() && col.ty.is_none(),
            );
        }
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
