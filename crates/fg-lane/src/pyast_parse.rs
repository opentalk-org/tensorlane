//! Python source parser for [`crate::pyast`]: functions, classes, inheritance, generators, and type aliases.

use crate::dag::{brace_delta, find_top, is_ident, split_top, strip_py_line};
use crate::pyast::{
    PyClass, PyField, PyFunc, PyModule, PyParam, PyRecordKind, PySymbol, apply_aliases, apply_inheritance,
    record_global,
};
use std::collections::BTreeMap;

/// Parse Python source text into top-level functions, classes, and module globals.
pub fn parse_python(src: &str) -> PyModule {
    let lines: Vec<&str> = src.lines().collect();
    let (mut m, mut decs, mut i) = (PyModule::default(), Vec::<String>::new(), 0);
    let mut class_bases: Vec<(String, Vec<String>)> = Vec::new();
    let mut aliases: BTreeMap<String, String> = BTreeMap::new();
    while i < lines.len() {
        let (t, ind) = (lines[i].trim(), indent_of(lines[i]));
        if t.is_empty() || t.starts_with('#') || ind > 0 {
            if ind > 0 {
                decs.clear();
            }
            i += 1;
        } else if t.starts_with('@') {
            let (next, dec) = collect_balanced(&lines, i, false);
            decs.push(dec);
            i = next;
        } else {
            let d = std::mem::take(&mut decs);
            if t.starts_with("def ") || t.starts_with("async def ") {
                let (f, next) = parse_func(&lines, i, 0, &d);
                if let Some(f) = f {
                    m.locations.insert(
                        f.name.clone(),
                        (std::path::PathBuf::new(), i as u32, sym_col(lines[i], &f.name)),
                    );
                    m.symbols.insert(f.name.clone(), PySymbol::Func(f));
                }
                i = next;
            } else if t.starts_with("class ") {
                let (c, bases, next) = parse_class(&lines, i, &d);
                if let Some(c) = c {
                    if !bases.is_empty() {
                        class_bases.push((c.name.clone(), bases));
                    }
                    m.locations.insert(
                        c.name.clone(),
                        (std::path::PathBuf::new(), i as u32, sym_col(lines[i], &c.name)),
                    );
                    m.symbols.insert(c.name.clone(), PySymbol::Class(Box::new(c)));
                }
                i = next;
            } else {
                let (next, stmt) = collect_balanced(&lines, i, false);
                record_global(&stmt, &mut m.globals, &mut aliases);
                i = next;
            }
        }
    }
    aliases.retain(|k, v| {
        !m.symbols.contains_key(k) && !matches!(m.symbols.get(v.as_str()), Some(PySymbol::Func(_)))
    });
    if !aliases.is_empty() {
        apply_aliases(&mut m, &aliases);
    }
    if !class_bases.is_empty() {
        apply_inheritance(&mut m, &class_bases);
    }
    m
}

fn parse_func(lines: &[&str], start: usize, base: usize, decs: &[String]) -> (Option<PyFunc>, usize) {
    let (hdr_end, header) = collect_balanced(lines, start, true);
    let body_end = block_end(lines, hdr_end, base);
    let h = header.trim();
    let (is_async, rest) =
        h.strip_prefix("async def ").map_or((false, h.strip_prefix("def ").unwrap_or("")), |r| (true, r));
    let Some((name, after)) = rest.split_once('(') else { return (None, body_end.max(start + 1)) };
    let Some(close) = find_top(after, ')', 1) else { return (None, body_end.max(start + 1)) };
    let ret =
        after[close + 1..].trim().strip_prefix("->").map(|s| s.trim_end_matches(':').trim().to_string());
    let body = &lines[hdr_end..body_end];
    let params = split_top(&after[..close], ',')
        .into_iter()
        .filter_map(|raw| {
            let p = raw.trim();
            if p.is_empty() || matches!(p, "/" | "*") {
                return None;
            }
            let (lhs, has_default) = find_top(p, '=', 0).map_or((p, false), |k| (p[..k].trim(), true));
            let (n, ann) = find_top(lhs, ':', 0)
                .map_or((lhs, None), |k| (lhs[..k].trim(), Some(lhs[k + 1..].trim().into())));
            (n != "self" && n != "cls").then(|| PyParam { name: n.into(), annotation: ann, has_default })
        })
        .collect();
    let source = decs
        .iter()
        .map(String::as_str)
        .chain(lines[start..body_end].iter().copied())
        .collect::<Vec<_>>()
        .join("\n");
    let f = PyFunc {
        name: name.trim().into(),
        is_async,
        is_generator: has_yield(body, base),
        params,
        return_type: ret.filter(|s| !s.is_empty()),
        doc: docstring(body),
        source,
    };
    (Some(f), body_end)
}

fn parse_class(lines: &[&str], start: usize, decs: &[String]) -> (Option<PyClass>, Vec<String>, usize) {
    let (hdr_end, header) = collect_balanced(lines, start, true);
    let body_end = block_end(lines, hdr_end, 0);
    let rest = header.trim().strip_prefix("class ").unwrap_or("").trim_end_matches(':').trim();
    let (name, bases_raw) = rest.split_once('(').map_or((rest, ""), |(n, b)| (n.trim(), b));
    let bases_inner = find_top(bases_raw, ')', 1).map_or(bases_raw, |k| &bases_raw[..k]);
    let base_names: Vec<String> = split_top(bases_inner, ',')
        .into_iter()
        .map(|b| b.trim().split('[').next().unwrap_or("").trim())
        .filter(|b| is_ident(b))
        .map(String::from)
        .collect();
    let kind = if decs.iter().any(|d| d.contains("dataclass")) {
        PyRecordKind::Dataclass
    } else if bases_inner.contains("TypedDict") {
        PyRecordKind::TypedDict
    } else if bases_inner.contains("NamedTuple") {
        PyRecordKind::NamedTuple
    } else if bases_inner.contains("Protocol") {
        PyRecordKind::Protocol
    } else {
        PyRecordKind::Class
    };
    let is_total_false = kind == PyRecordKind::TypedDict
        && split_top(bases_inner, ',').into_iter().any(|part| {
            part.split_once('=').is_some_and(|(k, v)| k.trim() == "total" && v.trim() == "False")
        });
    let body = &lines[hdr_end..body_end];
    let m_ind =
        body.iter().find(|l| !l.trim().is_empty() && !l.trim().starts_with('#')).map_or(4, |l| indent_of(l));
    let (mut fields, mut init, mut call, mut m_decs, mut j) =
        (Vec::new(), None, None, Vec::<String>::new(), hdr_end);
    while j < body_end {
        let t = lines[j].trim();
        if t.is_empty() || t.starts_with('#') || indent_of(lines[j]) != m_ind {
            j += 1;
        } else if t.starts_with('@') {
            let (next, dec) = collect_balanced(lines, j, false);
            m_decs.push(dec);
            j = next;
        } else if t.starts_with("def ") || t.starts_with("async def ") {
            let (f, next) = parse_func(lines, j, m_ind, &std::mem::take(&mut m_decs));
            if let Some(f) = f {
                if f.name == "__init__" {
                    init = Some(f);
                } else if f.name == "__call__" {
                    call = Some(f);
                }
            }
            j = next;
        } else {
            m_decs.clear();
            let clean = strip_py_line(t, false);
            let s = clean.trim();
            if let Some(k) = find_top(s, ':', 0)
                && is_ident(s[..k].trim())
            {
                let r = &s[k + 1..];
                let ann = find_top(r, '=', 0).map_or(r, |e| &r[..e]).trim();
                if !ann.is_empty() {
                    fields.push(PyField { name: s[..k].trim().into(), annotation: ann.into() });
                }
            }
            j += 1;
        }
    }
    let source = decs
        .iter()
        .map(String::as_str)
        .chain(lines[start..body_end].iter().copied())
        .collect::<Vec<_>>()
        .join("\n");
    (
        Some(PyClass {
            name: name.into(),
            kind,
            is_total_false,
            doc: docstring(body),
            fields,
            init,
            call,
            source,
        }),
        base_names,
        body_end,
    )
}

fn collect_balanced(lines: &[&str], start: usize, colon: bool) -> (usize, String) {
    let (mut buf, mut depth, mut i) = (String::new(), 0i32, start);
    while i < lines.len() {
        let code = strip_py_line(lines[i], false);
        depth += code.chars().map(brace_delta).sum::<i32>();
        if !buf.is_empty() {
            buf.push(if colon { ' ' } else { '\n' });
        }
        buf.push_str(if colon { code.trim() } else { lines[i] });
        i += 1;
        if depth <= 0 && (!colon || code.trim_end().ends_with(':')) {
            break;
        }
    }
    (i, buf)
}

fn block_end(lines: &[&str], start: usize, base: usize) -> usize {
    (start..lines.len())
        .find(|&i| {
            !lines[i].trim().is_empty() && !lines[i].trim().starts_with('#') && indent_of(lines[i]) <= base
        })
        .unwrap_or(lines.len())
}

fn docstring(body: &[&str]) -> Option<String> {
    let idx = body.iter().position(|l| !l.trim().is_empty() && !l.trim().starts_with('#'))?;
    let t = body[idx].trim();
    let q = (t.starts_with("\"\"\"") || t.starts_with("'''")).then(|| &t[..3])?;
    if let Some(end) = t[3..].find(q) {
        return Some(t[3..3 + end].trim().into());
    }
    let end = (idx + 1..body.len()).find(|&k| body[k].contains(q)).unwrap_or(body.len());
    let tail = body.get(end).and_then(|l| l.split_once(q).map(|x| x.0));
    let parts: Vec<&str> =
        [&t[3..]].into_iter().chain(body[idx + 1..end].iter().copied()).chain(tail).collect();
    Some(parts.join("\n").trim().into())
}

fn has_yield(body: &[&str], outer: usize) -> bool {
    let (mut skip, mut triple) = (None::<usize>, None::<u8>);
    for line in body {
        let (t, ind) = (line.trim(), indent_of(line));
        if triple.is_none() {
            if t.is_empty() || t.starts_with('#') {
                continue;
            }
            if skip.is_some_and(|si| ind <= si) {
                skip = None;
            }
            let nested = t.starts_with("def ") || t.starts_with("async def ") || t.starts_with("class ");
            if skip.is_none() && ind > outer && nested {
                skip = Some(ind);
                continue;
            }
        }
        let (b, mut i) = (line.as_bytes(), 0);
        while i < b.len() {
            if let Some(q) = triple {
                if b[i] == b'\\' {
                    i += 2;
                } else if b.get(i..i + 3) == Some(&[q, q, q]) {
                    triple = None;
                    i += 3;
                } else {
                    i += 1;
                }
            } else if b[i] == b'#' {
                break;
            } else if matches!(b[i], b'"' | b'\'') {
                let q = b[i];
                if b.get(i..i + 3) == Some(&[q, q, q]) {
                    triple = Some(q);
                    i += 3;
                    continue;
                }
                i += 1;
                while i < b.len() && b[i] != q {
                    i += if b[i] == b'\\' { 2 } else { 1 };
                }
                i = (i + 1).min(b.len());
            } else if b[i].is_ascii_alphabetic() || b[i] == b'_' {
                let s = i;
                while i < b.len() && (b[i].is_ascii_alphanumeric() || b[i] == b'_') {
                    i += 1;
                }
                if skip.is_none() && &line[s..i] == "yield" && (s == 0 || b[s - 1] != b'.') {
                    return true;
                }
            } else {
                i += 1;
            }
        }
    }
    false
}

fn indent_of(s: &str) -> usize {
    s.bytes().take_while(|b| *b == b' ' || *b == b'\t').count()
}

fn sym_col(line: &str, name: &str) -> u32 {
    line.find(name).map_or(0, |off| line[..off].encode_utf16().count() as u32)
}
