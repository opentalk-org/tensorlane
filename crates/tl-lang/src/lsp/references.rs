//! Cross-file references follow resolved declarations, including aliased imports.
//! Restrict rename to checked top-level let bindings. A rewrite must compile
//! with the same anonymous graph before it can be offered to an editor.
use super::{Kind, Map, Result, Set, Text, Value, Vfs, index, invalid, json, syntax, uri};
use std::ops::Range;
use tl_graph::Compilation;

struct Changes<'a> {
    base: &'a dyn Vfs,
    edits: Map<String, String>,
}

impl Vfs for Changes<'_> {
    fn paths(&self) -> Vec<String> {
        self.base.paths()
    }
    fn ensure_current(&self) -> Result<()> {
        self.base.ensure_current()
    }
    fn read(&self, path: &str) -> Result<Vec<u8>> {
        match self.edits.get(path) {
            Some(data) => Ok(data.as_bytes().to_vec()),
            None => self.base.read(path),
        }
    }
}

fn occurrences(text: &str, aliases: &Set<&str>, declaration: Option<usize>) -> Result<Vec<Range<usize>>> {
    let mut ranges = vec![];
    let tokens = syntax::lex(text)?.into_iter().filter(|t| t.kind != Kind::Comment).collect::<Vec<_>>();
    // A macro parameter or local binding can shadow a file-level table.
    let mut keywords = Set::new();
    let mut scopes = syntax::sections(text, &mut keywords)?
        .into_iter()
        .filter_map(|(range, item)| {
            let super::Item::Fn(_, mut names, body, _) = item else { return None };
            names.extend(body.iter().flat_map(crate::index::names));
            Some((range, names))
        })
        .peekable();
    let fields = super::projection::fields(&tokens, &keywords)
        .flat_map(|(_, fields)| fields.iter().map(|t| t.start))
        .collect::<Set<_>>();
    for (i, token) in tokens.iter().enumerate() {
        while scopes.peek().is_some_and(|(s, _)| s.end <= token.start) {
            scopes.next();
        }
        let scope = scopes.peek().filter(|(s, _)| s.contains(&token.start));
        let visible = |path: &str| {
            let root = path.split('.').next().unwrap();
            aliases.contains(path) && !scope.is_some_and(|(_, locals)| locals.iter().any(|n| n == root))
        };
        if token.kind == Kind::Ident
            && !keywords.contains(&token.start)
            && !fields.contains(&token.start)
            && (Some(token.start) == declaration
                || !tokens.get(i + 1).is_some_and(|n| matches!(n.text, "=" | ":")))
            && visible(index::qualified(&tokens, i).as_deref().unwrap_or(token.text))
        {
            ranges.push(token.start..token.end);
        }
        if token.kind == Kind::Sql {
            for (range, name) in super::semantic::splices(token) {
                if visible(&name) {
                    ranges.push(range);
                }
            }
        }
    }
    Ok(ranges)
}

pub(super) fn find(
    vfs: &dyn Vfs,
    path: &str,
    params: &Value,
    method: &str,
    (at, name): (usize, &str),
    compilation: &Compilation,
    validate: impl FnOnce(&dyn Vfs) -> Result<Compilation>,
) -> Result<Value> {
    let short = name.rsplit('.').next().unwrap();
    let map = &compilation.names;
    let Some(target) = map.definitions.get(&crate::key(path, name)) else { return Ok(Value::Null) };
    let prepared = method.ends_with("prepareRename");
    let rename = method.ends_with("/rename");
    if rename || prepared {
        let own = crate::key(&target.0, short);
        if target.0.starts_with('@')
            || !map.tables.contains_key(&own)
            || !syntax::parse(&vfs.text(&target.0)?)?.iter().any(|item| {
                matches!(item,
            super::Item::Let(b) if b.names.iter().any(|n|n==short))
            })
        {
            return Ok(Value::Null);
        }
    }
    let new = params["newName"].as_str().unwrap_or("");
    if rename
        && (new.is_empty()
            || new.starts_with(|c: char| c.is_ascii_digit())
            || !new.chars().all(|c| c == '_' || c.is_ascii_alphanumeric()))
    {
        return Err(invalid("expected a Tensorlane identifier"));
    }
    let mut refs = vec![];
    let mut changes = Map::new();
    let mut overlay = Changes { base: vfs, edits: Map::new() };
    let mut selected = false;
    // Rewrite all aliases against the same source offsets, once per file.
    let mut files = Map::<&str, Set<&str>>::new();
    for (key, def) in &map.definitions {
        let (file, alias) = crate::split(key);
        if def == target && !file.starts_with('@') {
            files.entry(file).or_default().insert(alias);
        }
    }
    for (file, aliases) in files {
        vfs.ensure_current()?;
        let source = vfs.text(file)?;
        let text = Text::new(&source);
        let location = uri(params, path, file);
        let mut edits = vec![];
        let declaration = (target.0 == file).then_some(target.1);
        for range in occurrences(&source, &aliases, declaration)? {
            if path == file && (range.start..=range.end).contains(&at) {
                selected = true;
                if prepared {
                    return Ok(text.range(range.start, range.end));
                }
            }
            if !rename
                && file == target.0
                && range.start == target.1
                && params["context"]["includeDeclaration"] != true
            {
                continue;
            }
            let r = text.range(range.start, range.end);
            refs.push(json!({"uri":location,"range":r}));
            edits.push((range, json!({"range":r,"newText":new})));
        }
        if rename && !edits.is_empty() {
            let mut rewritten = source;
            for (range, _) in edits.iter().rev() {
                rewritten.replace_range(range.clone(), new)
            }
            overlay.edits.insert(file.into(), rewritten);
            changes.insert(location, edits.into_iter().map(|(_, edit)| edit).collect::<Vec<_>>());
        }
    }
    if !selected {
        return Ok(Value::Null);
    }
    if !rename {
        return Ok(Value::Array(refs));
    }
    let checked = validate(&overlay)?;
    if checked.graph.nodes.keys().ne(compilation.graph.nodes.keys())
        || checked.graph.actors.keys().ne(compilation.graph.actors.keys())
    {
        return Err(invalid("rename changes the computation"));
    }
    Ok(json!({"changes":changes}))
}
