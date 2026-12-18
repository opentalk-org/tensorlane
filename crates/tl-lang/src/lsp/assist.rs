use super::{Kind, Text, Token, Value, index::Index, json, signature, syntax};

fn item(label: &str, kind: u8, detail: &str) -> Value {
    json!({"label":label,"kind":kind,"detail":detail})
}

pub(super) fn input<'a>(src: &'a str, at: usize) -> Vec<Token<'a>> {
    syntax::lex(&src[..at]).unwrap_or_default().into_iter().filter(|t| t.kind != Kind::Comment).collect()
}

pub(super) fn completion(src: &str, at: usize, index: &Index) -> Value {
    let before = &src[..at];
    let mut items = Vec::new();
    let cursor = before.trim_end_matches(|c: char| c.is_ascii_alphanumeric() || c == '_');
    let tokens = input(src, cursor.len());
    let last = tokens.last().map(|t| t.text);
    let mut sql = false;
    // Keep SQL aliases out of the pipeline namespace. Source columns are
    // available for interpolation and SQL source aliases.
    let mut alias = None;
    if let Some((_, query)) = before.rsplit_once('`')
        && before.matches('`').count() % 2 == 1
    {
        sql = !query.rsplit_once("${").is_some_and(|(_, tail)| !tail.contains('}'));
        if sql {
            let suffix = src[at..].split('`').next().unwrap_or_default();
            let query = format!("{query}{suffix}");
            if let Some(prefix) = cursor.strip_suffix('.')
                && let Some((_, name)) = super::name_at(prefix, prefix.len())
            {
                for piece in query.split("${").skip(1) {
                    let Some((table, rest)) = piece.split_once('}') else { continue };
                    let mut words = rest.split_whitespace();
                    let mut key = words.next().unwrap_or_default();
                    if key.eq_ignore_ascii_case("as") {
                        key = words.next().unwrap_or_default()
                    }
                    if key.trim_end_matches(',') == name {
                        alias = Some(table.trim().to_owned());
                        break;
                    }
                }
            }
        }
    }
    if let Some(owner) = cursor.strip_suffix('.') {
        let Some((name, _)) = super::name_at(owner, owner.len()) else { return json!([]) };
        let prefix = format!("{}.", alias.as_deref().unwrap_or(name));
        let ty = if tokens.len() >= 4 && tokens[tokens.len() - 3].text == "==" {
            super::name_at(src, tokens[tokens.len() - 4].start).and_then(|(name, _)| index.names.get(name))
        } else {
            None
        };
        for (key, def) in index.names.range(prefix.clone()..) {
            let Some(label) = key.strip_prefix(&prefix) else { break };
            if !label.contains('.')
                && (!sql || def.role != "temp")
                && ty.is_none_or(|lhs| {
                    lhs.detail == def.detail || lhs.detail.is_empty() || def.detail.is_empty()
                })
            {
                items.push(item(label, 5, &format!("{}{}", def.role, def.detail)));
            }
        }
        return Value::Array(items);
    }
    if sql {
        for word in
            ["SELECT", "FROM", "WHERE", "JOIN", "ON", "GROUP BY", "ORDER BY", "LIMIT", "AS", "WITH", "HAVING"]
        {
            items.push(item(word, 14, "SQL"));
        }
    } else if last == Some("@") {
        for key in ["batch", "order", "ranks"] {
            items.push(item(key, 10, "Invocation option"))
        }
    } else if let Some(open) = tokens.iter().rposition(|t| matches!(t.text, "{" | "}"))
        && tokens[open].text == "{"
        && tokens[..open].iter().rev().take_while(|t| t.text != "}").any(|t| t.text == "tune")
    {
        for key in [
            "batch",
            "concurrency",
            "cost_per_1k_rows",
            "disk_cache",
            "keep_checkpoints",
            "memory",
            "profile",
            "replicas",
            "retries",
            "store",
            "timeout",
        ] {
            if !tokens[open..].iter().any(|t| t.text == key) {
                items.push(item(key, 10, "Tuning option"))
            }
        }
    } else {
        for (name, d) in &index.names {
            if name.contains('.') {
                continue;
            }
            let kind = match d.role {
                "function" | "op" => 3,
                "type" | "actor" => 7,
                "namespace" => 9,
                _ => 6,
            };
            items.push(item(name, kind, &format!("{}{}", d.role, d.detail)));
        }
        if let Some((name, _)) = signature::call(src, &tokens) {
            for clause in ["group all", "group by", "cogroup all", "cogroup by", "broadcast", "latest"] {
                items.push(item(clause, 14, "Invocation"));
            }
            if let Some(f) = index.functions.get(name) {
                for p in &f.params {
                    let key = p.split(':').next().unwrap_or_default();
                    if !tokens.windows(2).any(|w| w[0].text == key && w[1].text == "=") {
                        items.push(item(&format!("{key} = "), 5, p));
                    }
                }
            }
        } else {
            for word in [
                "let", "from", "import", "external", "type", "extend", "loop", "actor", "op", "fn", "tune",
                "temp", "sql",
            ] {
                items.push(item(word, 14, "Tensorlane"));
            }
        }
    }
    Value::Array(items)
}

pub(super) fn outline(doc: &Text<'_>, path: &str, index: &Index) -> Value {
    let mut entries = Vec::new();
    for (name, def) in &index.names {
        if def.file != path || !index.declarations.contains_key(&def.start) {
            continue;
        }
        let kind = match def.role {
            "op" | "function" => 12,
            "actor" | "type" => 5,
            "property" => 7,
            "namespace" => 3,
            _ => 13,
        };
        let range = doc.range(def.start, def.end);
        if name.contains('.')
            && name
                .split('.')
                .next()
                .is_some_and(|s| index.names.get(s).is_some_and(|d| d.start == def.start))
        {
            continue;
        }
        entries.push((
            def.start,
            json!({"name":name,"kind":kind,"detail":def.detail,"range":range,"selectionRange":range}),
        ));
    }
    entries.sort_by_key(|e| e.0);
    entries.dedup_by_key(|e| e.0);
    Value::Array(entries.into_iter().map(|(_, e)| e).collect())
}

/// Only offer local repairs for an actual diagnostic and a known token.
pub(super) fn fixes(doc: &Text<'_>, params: &Value) -> Value {
    let mut actions = vec![];
    let uri = &params["textDocument"]["uri"];
    let Some(uri) = uri.as_str() else { return json!([]) };
    let Some(diags) = params["context"]["diagnostics"].as_array() else { return json!([]) };
    let tokens = syntax::lex(doc.src).unwrap_or_default();
    for d in diags {
        if d["source"] != "tensorlane" || d["code"] != "syntax" {
            continue;
        }
        let Some(at) = doc.byte(&d["range"]["start"]) else { continue };
        let Some(t) = tokens.iter().find(|t| t.start == at && t.text == "=") else { continue };
        let repaired = format!("{}=={}", &doc.src[..at], &doc.src[t.end..]);
        if syntax::parse(&repaired).is_err() {
            continue;
        }
        actions.push(json!({"title":"Use == for equality","kind":"quickfix","diagnostics":[d],
            "edit":{"changes":{(uri):[{"range":doc.range(at,t.end),"newText":"=="}]}}}));
    }
    Value::Array(actions)
}
