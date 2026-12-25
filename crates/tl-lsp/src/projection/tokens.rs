//! Token-level inspection and completion inside `pick { ... }` and `omit { ... }`.
use super::{Index, Kind, Set, Token, Value, json};

pub(crate) struct PickItem<'s> {
    pub source: Token<'s>,
    pub optional: bool,
    pub as_kw: Option<Token<'s>>,
    pub alias: Option<Token<'s>>,
}

pub(crate) fn items<'s>(tokens: &[Token<'s>]) -> Vec<PickItem<'s>> {
    let mut out = Vec::new();
    let mut i = 0;
    while i < tokens.len() {
        let t = tokens[i];
        if t.kind != Kind::Ident || t.text == "as" {
            i += 1;
            continue;
        }
        i += 1;
        let optional = tokens.get(i).is_some_and(|next| next.text == "?");
        if optional {
            i += 1;
        }
        let (as_kw, alias) = if let Some(kw) = tokens.get(i).filter(|next| next.text == "as").copied() {
            i += 1;
            let alias = tokens.get(i).filter(|next| next.kind == Kind::Ident && next.text != "as").copied();
            if alias.is_some() {
                i += 1;
            }
            (Some(kw), alias)
        } else {
            (None, None)
        };
        out.push(PickItem { source: t, optional, as_kw, alias });
        if tokens.get(i).is_some_and(|next| next.text == ",") {
            i += 1;
        }
    }
    out
}

/// Keep field selectors out of file-level references, even if a binding
/// happens to have exactly the same spelling.
pub(crate) fn fields<'a, 's>(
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

pub(crate) fn complete(tokens: &[Token<'_>], index: &Index, marker_present: bool) -> Option<Value> {
    if matches!(tokens.last()?.text, "." | "...") {
        return writers(tokens, index);
    }
    let open = tokens.iter().rposition(|t| matches!(t.text, "{" | "}"))?;
    if tokens[open].text != "{" {
        return None;
    }
    let keyword = tokens[open.checked_sub(1)?];
    let scope = index.scopes.get(&keyword.start)?;
    let inside = &tokens[open + 1..];
    if let Some(last) = inside.last() {
        if last.text == "as" {
            return Some(Value::Array(vec![]));
        }
        if keyword.text == "pick"
            && last.text != ","
            && (last.text == "?"
                || (last.kind == Kind::Ident && !inside.iter().rev().nth(1).is_some_and(|p| p.text == "as")))
        {
            return Some(json!([{"label":"as","kind":14,"detail":"Rename column"}]));
        }
    }
    let used: Set<&str> = items(inside).into_iter().map(|item| item.source.text).collect();
    let mut list = vec![];
    let mut optional = vec![];
    let columns = scope.columns(index);
    for (name, col) in columns.fields {
        if used.contains(name.as_str()) {
            continue;
        }
        if col.merged {
            list.push(json!({"label":name,"kind":5,"detail":"Nullable column"}));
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
            list.push(json!({"label":name,"kind":5,"detail":format!("column{detail}")}));
        } else if scope.shared && keyword.text == "pick" {
            let label = format!("{name}?");
            let insert = if marker_present { &name } else { &label };
            optional.push(json!({"label":label,"kind":5,"insertText":insert,"filterText":name,
                "detail":"Optional column: missing values become none"}));
        }
    }
    list.extend(optional);
    Some(Value::Array(list))
}
