use super::{
    Result, Text, Value, Vfs, graph, guidance,
    index::{Index, ty},
    json, uri,
};
use tl_graph::{Compilation, OpKind};

fn literal(s: &str) -> String {
    s.replace('\\', "\\\\")
        .replace(['\n', '\r'], " ")
        .chars()
        .flat_map(|c| if "*_[]<>|~`!".contains(c) { vec!['\\', c] } else { vec![c] })
        .collect()
}

fn location(params: &Value, path: &str, file: &str, range: Value) -> Value {
    let mut url = uri(params, path, file);
    if file.starts_with('@') {
        url = url.replacen("file:", "tensorlane-source:", 1);
    }
    json!({"uri":url,"range":range})
}

pub(super) fn navigate(
    vfs: &dyn Vfs,
    path: &str,
    params: &Value,
    index: &Index,
    doc: &Text<'_>,
    compiled: Option<&Compilation>,
    hover: bool,
) -> Result<Value> {
    let Some(at) = doc.byte(&params["position"]) else { return Ok(Value::Null) };
    if let Some((&start, (end, file))) = index.imports.range(..=at).next_back()
        && *end >= at
    {
        if hover {
            return Ok(
                json!({"range":doc.range(start,*end),"contents":{"kind":"plaintext","value":format!("Import {file}")}}),
            );
        }
        let mut links = vec![];
        if let Ok(pattern) = glob::Pattern::new(file) {
            for name in
                vfs.paths().iter().filter(|n| tl_lang::namespace(&pattern, Some("module"), n).is_some())
            {
                links.push(location(params, path, name, doc.range(0, 0)));
            }
        }
        return Ok(Value::Array(links));
    }
    let selected = index.selected.range(..=at).next_back().map(|(_, s)| s).filter(|s| s.end >= at);
    let note = "The output column is nullable. Writers without this column supply `none`.";
    if let Some(selection) = selected
        && selection.paths.len() > 1
    {
        let mut links = vec![];
        let mut labels = vec![];
        let mut seen = tl_core::Set::new();
        for name in &selection.paths {
            let Some(def) = index.names.get(name) else { continue };
            if hover {
                labels.push(format!("**column** `{name}{}`", def.detail));
            } else if seen.insert((&def.file, def.start)) {
                let target = vfs.text(&def.file)?;
                let range = Text::new(&target).range(def.start, def.end);
                links.push(location(params, path, &def.file, range));
            }
        }
        if hover {
            if selection.optional {
                labels.push(note.to_owned());
            }
            return Ok(json!({"contents":{"kind":"markdown","value":labels.join("  \n")}}));
        }
        return Ok(Value::Array(links));
    }
    let Some((name, def)) = index.lookup(doc.src, at, false).and_then(|n| index.names.get(n).map(|d| (n, d)))
    else {
        return Ok(if hover { guidance::hover(doc, index, at) } else { Value::Null });
    };
    let f = index.functions.get(name);
    let (file, start, end) = f
        .and_then(|f| f.target.as_ref())
        .map_or((&def.file, def.start, def.end), |(file, start, end)| (file, *start, *end));
    if !hover {
        let target = vfs.text(file)?;
        return Ok(location(params, path, file, Text::new(&target).range(start, end)));
    }
    // A Python function shows its code from its `def` line (docstring
    // included); the signature stands in when the source is unreadable.
    let code = f.filter(|f| f.target.is_some()).and_then(|f| {
        let text = vfs.text(file).ok()?;
        let line = f.line.unwrap_or_else(|| Text::new(&text).coordinates(start).0 + 1);
        python_block(&text, line)
    });
    let mut value = if let Some(function) = f.filter(|f| f.target.is_some()) {
        let detail = function.detail().replace(" → ", " -> ").replace(", call(", "\ndef __call__(");
        let body = code.clone().unwrap_or_else(|| format!("def {name}{detail}"));
        format!("**Python {}** `{name}`\n\n```python\n{body}\n```", def.role)
    } else if let Some(fields) = index.records.get(name) {
        format!("**type** `{name}`\n\n{}", schema(name, fields, |_| None))
    } else if let Some((file, start, end)) = index.bodies.get(name) {
        // A tlane function shows its whole definition: what a call expands to,
        // and valid source, so the hover colors it like the editor does.
        let text = vfs.text(file)?;
        format!("```tlane\n{}\n```", text[*start..*end].replace("```", ""))
    } else {
        format!("**{}** `{name}{}`", def.role, def.detail.replace('`', ""))
    };
    if let Some(c) = compiled
        && let Some((table, column)) = graph::resolve(c, path, name)
    {
        let producer = column.and_then(|col| table.columns.get(col)).unwrap_or(&table.row);
        if column.is_none() {
            let code = schema(name, &table.schema, |field| {
                let r = table.columns.get(field)?;
                if table.temp.contains(field) {
                    return Some("temp".to_owned());
                }
                if r.node == table.row.node {
                    return None;
                }
                let op = c.graph.nodes.get(&r.node)?;
                Some(format!("{}(…)", graph::kind(op).1))
            });
            value = format!("**{}** `{name}`\n\n{code}", def.role);
        } else {
            value = format!("**column** `{name}{}`", def.detail);
        }
        if let Some(n) = c.graph.nodes.get(&producer.node) {
            let label = match &n.kind {
                OpKind::Sql(spec) if spec.incremental => "Incremental SQL".to_owned(),
                OpKind::Sql(_) => "Full SQL query".to_owned(),
                _ => graph::kind(n).1.to_owned(),
            };
            value.push_str(&format!("\n\n---\n\n**Operation**　`{label}`"));
            if let Some(shape) = graph::invocation(n) {
                value.push_str(&format!("  \n**Invocation**　{shape}"));
            }
            value.push_str(&format!("  \n**Storage**　{:?}", n.persist));
            if let OpKind::Compute { call, .. } = &n.kind {
                if !call.key.is_empty() {
                    value.push_str(&format!("  \n**Output key**　{}", literal(&call.key.join(", "))));
                }
                if column.is_some() {
                    value.push_str(&format!("  \n**Order**　{:?}", call.order));
                    value.push_str(&format!("  \n**Function**　{}", literal(&call.file)));
                }
            }
            if !n.inputs.is_empty() {
                let parents = n.inputs.values().map(|r| &r.node).collect::<tl_core::Set<_>>();
                let prefix = format!("{path}:");
                let names = c
                    .names
                    .tables
                    .range(prefix.clone()..)
                    .take_while(|(k, _)| k.starts_with(&prefix))
                    .filter(|(_, t)| {
                        parents.contains(&t.row.node) || t.columns.values().any(|r| parents.contains(&r.node))
                    })
                    .filter(|(k, _)| tl_lang::split(k).1 != name.split('.').next().unwrap())
                    .take(8)
                    .map(|(k, _)| format!("`{}`", tl_lang::split(k).1))
                    .collect::<Vec<_>>();
                if !names.is_empty() {
                    value.push_str(&format!("  \n**Inputs**　{}", names.join(" ")));
                }
            }
        }
    }
    if selected.is_some_and(|s| s.optional) {
        value.push_str(&format!("\n\n{note}"));
    }
    if code.is_none()
        && let Some(text) = f.and_then(|f| f.doc.as_deref())
    {
        value.push_str("\n\n");
        value.push_str(&literal(text));
    }
    if file != path {
        let line = match f.and_then(|f| f.line) {
            Some(line) => line,
            None => Text::new(&vfs.text(file)?).coordinates(start).0 + 1,
        };
        let filename = file.rsplit('/').next().unwrap_or(file);
        value.push_str(&format!("\n\n**Source**　{}:{line}", literal(filename)));
    }
    Ok(json!({"contents":{"kind":"markdown","value":value}}))
}

/// Match Fieldgraph's highlighted interface and keep field origins aligned.
fn schema(name: &str, fields: &tl_graph::Schema, origin: impl Fn(&str) -> Option<String>) -> String {
    let rows = fields
        .iter()
        .take(24)
        .map(|field| {
            let decl = format!("{}: {};", field.name, ty(&field.ty)).replace(['\n', '\r', '`'], " ");
            let mut notes = Vec::new();
            if field.key {
                notes.push("key".to_owned());
            }
            if let Some(source) = origin(&field.name) {
                notes.push(source);
            }
            (decl, notes.join(", "))
        })
        .collect::<Vec<_>>();
    let width = rows.iter().map(|(decl, _)| decl.len()).max().unwrap_or(0).min(40);
    let mut code = format!("```typescript\ninterface {name} {{");
    for (decl, note) in rows {
        if note.is_empty() {
            code.push_str(&format!("\n  {decl}"));
        } else {
            code.push_str(&format!("\n  {decl:width$}  // {note}"));
        }
    }
    if fields.len() > 24 {
        code.push_str(&format!("\n  // … {} more fields", fields.len() - 24));
    }
    code.push_str("\n}\n```");
    code
}

/// Lines a Python hover shows at most; longer bodies end with a marker.
const PYTHON_LINES: usize = 40;

/// The Python block starting at 1-based `line` (its `def` or `class`): that
/// line and every following line indented deeper, or blank, without trailing
/// blank lines. None when the line is not a definition.
fn python_block(text: &str, line: usize) -> Option<String> {
    let lines: Vec<&str> = text.lines().skip(line.checked_sub(1)?).collect();
    let head = lines.first()?;
    let indent = head.len() - head.trim_start().len();
    let trimmed = head.trim_start();
    if !["def ", "async def ", "class "].iter().any(|k| trimmed.starts_with(k)) {
        return None;
    }
    // The signature may span lines (`def f(\n    a: int,\n) -> int:`); its
    // closing line sits at the `def`'s indentation, so the body starts only
    // once the brackets are balanced again.
    let depth = |l: &str| {
        l.chars().fold(0i32, |d, c| match c {
            '(' | '[' | '{' => d + 1,
            ')' | ']' | '}' => d - 1,
            _ => d,
        })
    };
    let mut open = depth(head);
    let mut block: Vec<&str> = vec![head];
    let mut rest = lines[1..].iter();
    while open > 0 {
        let Some(l) = rest.next() else { break };
        open += depth(l);
        block.push(l);
    }
    for l in rest {
        if !l.trim().is_empty() && l.len() - l.trim_start().len() <= indent {
            break;
        }
        block.push(l);
    }
    while block.last().is_some_and(|l| l.trim().is_empty()) {
        block.pop();
    }
    let more = block.len() > PYTHON_LINES;
    block.truncate(PYTHON_LINES);
    let mut out: Vec<String> =
        block.iter().map(|l| l.get(indent..).unwrap_or(l.trim_start()).replace("```", "")).collect();
    if more {
        out.push("# …".into());
    }
    Some(out.join("\n"))
}
