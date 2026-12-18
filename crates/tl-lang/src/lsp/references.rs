//! Cross-file references follow resolved declarations, including aliased imports.
//! Restrict rename to checked top-level let bindings. A rewrite must compile
//! with the same anonymous graph before it can be offered to an editor.
use super::{Kind, Map, Result, Text, Value, Vfs, invalid, json, name_at, syntax, uri};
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

fn occurrences(text: &str, name: &str, declaration: Option<usize>) -> Result<Vec<Range<usize>>> {
    let mut ranges = vec![];
    let tokens = syntax::lex(text)?.into_iter().filter(|t| t.kind != Kind::Comment).collect::<Vec<_>>();
    // A macro parameter or local binding can shadow a file-level table.
    let mut scopes = syntax::sections(text, &mut Default::default())?
        .into_iter()
        .filter_map(|(range, item)| {
            let super::Item::Fn(_, params, body, _) = item else { return None };
            let root = name.split('.').next()?;
            (params.iter().any(|n| n == root)
                || body.iter().any(|i| crate::index::names(i).iter().any(|n| n == root)))
            .then_some(range)
        })
        .peekable();
    for (i, token) in tokens.iter().enumerate() {
        while scopes.peek().is_some_and(|s| s.end <= token.start) {
            scopes.next();
        }
        if scopes.peek().is_some_and(|s| s.contains(&token.start)) {
            continue;
        }
        if token.kind == Kind::Ident
            && (Some(token.start) == declaration
                || !tokens.get(i + 1).is_some_and(|n| matches!(n.text, "=" | ":")))
            && name.ends_with(token.text)
            && name_at(text, token.start).is_some_and(|(path, _)| path == name)
        {
            ranges.push(token.start..token.end);
        }
        if token.kind == Kind::Sql {
            for range in super::semantic::splices(token) {
                let at = range.start;
                let raw = &text[range];
                let value = raw.trim_start();
                if let Some(tail) = value.strip_prefix(name)
                    && !tail.starts_with(|c: char| c == '_' || c.is_ascii_alphanumeric())
                {
                    let end = at + raw.len() - value.len() + name.len();
                    let short = name.rsplit('.').next().unwrap();
                    ranges.push(end - short.len()..end);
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
    doc: &Text<'_>,
    compilation: &Compilation,
    validate: impl FnOnce(&dyn Vfs) -> Result<Compilation>,
) -> Result<Value> {
    let Some(at) = doc.byte(&params["position"]) else { return Ok(Value::Null) };
    let Some((name, short)) = name_at(doc.src, at) else { return Ok(Value::Null) };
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
    for (key, def) in &map.definitions {
        if def != target {
            continue;
        }
        let (file, alias) = crate::split(key);
        if file.starts_with('@') {
            continue;
        }
        vfs.ensure_current()?;
        let source = vfs.text(file)?;
        let text = Text::new(&source);
        let location = uri(params, path, file);
        let mut edits = vec![];
        let declaration = (target.0 == file).then_some(target.1);
        for range in occurrences(&source, alias, declaration)? {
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
            if changes.contains_key(&location) {
                return Err(invalid("multiple aliases in one file"));
            }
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
