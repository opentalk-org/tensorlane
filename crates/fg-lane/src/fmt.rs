//! Canonical formatter for `.tlane` / `.trun` files and embedded `sql\`...\`` blocks.
//!
//! Used by `fg fmt`, `fg check --fix`, and `fg lsp` (`textDocument/formatting`) so CLI and
//! editor formatting are 100% identical.

/// Format a `.tlane` or `.trun` source string canonically (idempotent).
pub fn format_source(src: &str) -> String {
    let mut out = String::with_capacity(src.len() + 64);
    let mut indent = 0usize;
    let mut in_sql = false;
    let mut sql_indent = 0usize;
    let mut sql_buf: Vec<String> = Vec::new();
    let mut blank_run = 0usize;

    for raw_line in src.lines() {
        let te = raw_line.trim_end();
        if in_sql {
            if let Some(pos) = te.find('`') {
                let before = te[..pos].trim();
                if !before.is_empty() {
                    sql_buf.push(before.to_string());
                }
                let formatted_sql = format_sql_block(&sql_buf.join("\n"), sql_indent);
                out.push_str(&formatted_sql);
                let after = te[pos..].trim_start();
                out.push_str(&"    ".repeat(sql_indent.saturating_sub(1)));
                out.push_str(after);
                out.push('\n');
                sql_buf.clear();
                in_sql = false;
                blank_run = 0;
            } else {
                sql_buf.push(te.to_string());
            }
            continue;
        }

        let tr = te.trim_start();
        if tr.is_empty() {
            if !out.is_empty() && blank_run == 0 {
                out.push('\n');
                blank_run = 1;
            }
            continue;
        }
        blank_run = 0;

        let lead = usize::from(tr.starts_with(['}', ']', ')']));
        indent = indent.saturating_sub(lead);
        let pad = "    ".repeat(indent);
        if let Some(wrapped) = wrap_long_bracket_list(tr, indent) {
            out.push_str(&wrapped);
            continue;
        }
        out.push_str(&pad);
        out.push_str(tr);
        out.push('\n');

        let (mut o, mut c, mut ticks, mut in_str, mut esc) = (0usize, 0usize, 0usize, false, false);
        let b = tr.as_bytes();
        for (i, &ch) in b.iter().enumerate() {
            if esc {
                esc = false;
            } else if in_str {
                (esc, in_str) = (ch == b'\\', ch != b'"');
            } else if ch == b'#' || (ch == b'/' && b.get(i + 1) == Some(&b'/')) {
                break;
            } else {
                match ch {
                    b'"' => in_str = true,
                    b'`' => ticks += 1,
                    b'{' | b'[' | b'(' => o += 1,
                    b'}' | b']' | b')' => c += 1,
                    _ => {}
                }
            }
        }
        indent = indent.saturating_add(o).saturating_sub(c.saturating_sub(lead));
        if ticks % 2 == 1 {
            in_sql = true;
            sql_indent = indent + 1;
            sql_buf.clear();
        }
    }

    if in_sql && !sql_buf.is_empty() {
        out.push_str(&format_sql_block(&sql_buf.join("\n"), sql_indent));
    }
    while out.ends_with("\n\n") {
        out.pop();
    }
    if !out.is_empty() && !out.ends_with('\n') {
        out.push('\n');
    }
    out
}

const MAX_LINE_LEN: usize = 100;

/// Wrap a single-line balanced `[a, b, c, ...]` list when the line exceeds `MAX_LINE_LEN`.
fn wrap_long_bracket_list(tr: &str, indent: usize) -> Option<String> {
    if indent * 4 + tr.len() <= MAX_LINE_LEN || tr.starts_with("//") || tr.contains('`') {
        return None;
    }
    let bytes = tr.as_bytes();
    let (mut in_str, mut esc, mut depth) = (false, false, 0usize);
    let (mut open_idx, mut close_idx) = (None, None);
    for (i, &ch) in bytes.iter().enumerate() {
        if esc {
            esc = false;
        } else if in_str {
            (esc, in_str) = (ch == b'\\', ch != b'"');
        } else if ch == b'/' && bytes.get(i + 1) == Some(&b'/') {
            break;
        } else {
            match ch {
                b'"' => in_str = true,
                b'[' => {
                    if depth == 0 && open_idx.is_none() {
                        open_idx = Some(i);
                    }
                    depth += 1;
                }
                b']' => {
                    depth = depth.saturating_sub(1);
                    if depth == 0 && open_idx.is_some() && close_idx.is_none() {
                        close_idx = Some(i);
                        break;
                    }
                }
                _ => {}
            }
        }
    }
    let (oi, ci) = (open_idx?, close_idx?);
    let inner = tr[oi + 1..ci].trim();
    let items = split_top_level_commas(inner);
    if items.len() <= 1 {
        return None;
    }
    let pad = "    ".repeat(indent);
    let prefix = &tr[..=oi];
    let suffix = &tr[ci..];
    let open_in_prefix = prefix.bytes().fold(0usize, |acc, b| match b {
        b'(' | b'[' | b'{' => acc + 1,
        b')' | b']' | b'}' => acc.saturating_sub(1),
        _ => acc,
    });
    let item_pad = "    ".repeat(indent + open_in_prefix);
    let close_pad = "    ".repeat((indent + open_in_prefix).saturating_sub(1));
    let mut out = String::with_capacity(tr.len() + items.len() * (item_pad.len() + 2));
    out.push_str(&pad);
    out.push_str(prefix);
    out.push('\n');
    for item in items {
        out.push_str(&item_pad);
        out.push_str(&item);
        out.push_str(",\n");
    }
    out.push_str(&close_pad);
    out.push_str(suffix);
    out.push('\n');
    Some(out)
}

/// Format an embedded multi-line SQL body:
/// - Each `SELECT` projection column goes on its own indented line.
/// - Major clauses (`SELECT`, `FROM`, `JOIN`, `LEFT JOIN`, `CROSS JOIN`, `WHERE`, `GROUP BY`,
///   `HAVING`, `ORDER BY`, `LIMIT`) align at `base_indent`.
/// - Continuation lines (`ON`, `AND`, `OR`, `WHEN`, `ELSE`, `END`) indent neatly.
fn format_sql_block(sql: &str, base_indent: usize) -> String {
    let base = "    ".repeat(base_indent);
    let col_indent = "    ".repeat(base_indent + 1);
    let cont_indent = format!("{base}  ");

    // Extract top-level SELECT ... FROM section if present.
    let trimmed = sql.trim();
    if trimmed.is_empty() {
        return String::new();
    }

    let mut out = String::new();
    if let Some((select_body, rest)) = split_top_level_select(trimmed) {
        let cols = split_top_level_commas(select_body);
        if cols.len() <= 1 {
            let one = collapse_ws(cols.first().map(String::as_str).unwrap_or(""));
            out.push_str(&format!("{base}SELECT {one}\n"));
        } else {
            out.push_str(&format!("{base}SELECT\n"));
            for (i, col) in cols.iter().enumerate() {
                let expr = collapse_ws(col);
                let comma = if i + 1 < cols.len() { "," } else { "" };
                out.push_str(&format!("{col_indent}{expr}{comma}\n"));
            }
        }
        format_sql_rest(rest, &base, &cont_indent, &mut out);
    } else {
        // Non-SELECT SQL snippet (e.g. `calibration_aggs`) — one comma-item per line if multi-item.
        let items = split_top_level_commas(trimmed);
        if items.len() > 1 {
            for (i, item) in items.iter().enumerate() {
                let expr = collapse_ws(item);
                let comma = if i + 1 < items.len() { "," } else { "" };
                out.push_str(&format!("{base}{expr}{comma}\n"));
            }
        } else {
            for line in trimmed.lines() {
                let l = line.trim();
                if !l.is_empty() {
                    out.push_str(&format!("{base}{l}\n"));
                }
            }
        }
    }
    out
}

fn format_sql_rest(rest: &str, base: &str, cont: &str, out: &mut String) {
    let major = [
        "FROM ",
        "LEFT JOIN ",
        "RIGHT JOIN ",
        "INNER JOIN ",
        "FULL JOIN ",
        "CROSS JOIN ",
        "JOIN ",
        "WHERE ",
        "GROUP BY ",
        "HAVING ",
        "ORDER BY ",
        "LIMIT ",
        "UNION",
    ];
    for raw in rest.lines() {
        let l = raw.trim();
        if l.is_empty() {
            continue;
        }
        let up = l.to_ascii_uppercase();
        if major.iter().any(|kw| up.starts_with(kw)) {
            out.push_str(&format!("{base}{l}\n"));
        } else {
            out.push_str(&format!("{cont}{l}\n"));
        }
    }
}

/// Split `SELECT <cols> FROM <rest>` at top-level depth (ignoring subqueries/parens/strings).
fn split_top_level_select(sql: &str) -> Option<(&str, &str)> {
    let up = sql.to_ascii_uppercase();
    if !up.starts_with("SELECT") {
        return None;
    }
    let after_sel = &sql[6..];
    if !after_sel.starts_with(|c: char| c.is_ascii_whitespace()) {
        return None;
    }
    let bytes = sql.as_bytes();
    let (mut depth, mut in_sq, mut in_dq) = (0usize, false, false);
    let mut i = 6;
    while i < bytes.len() {
        let ch = bytes[i];
        if in_sq {
            if ch == b'\'' {
                in_sq = false;
            }
        } else if in_dq {
            if ch == b'"' {
                in_dq = false;
            }
        } else {
            match ch {
                b'\'' => in_sq = true,
                b'"' => in_dq = true,
                b'(' | b'[' | b'{' => depth += 1,
                b')' | b']' | b'}' => depth = depth.saturating_sub(1),
                _ if depth == 0 && i + 4 <= bytes.len() => {
                    let prev_ok = i == 0 || !bytes[i - 1].is_ascii_alphanumeric() && bytes[i - 1] != b'_';
                    let next_ok = i + 4 == bytes.len() || bytes[i + 4].is_ascii_whitespace();
                    if prev_ok && next_ok && sql[i..i + 4].eq_ignore_ascii_case("FROM") {
                        return Some((sql[6..i].trim(), sql[i..].trim()));
                    }
                }
                _ => {}
            }
        }
        i += 1;
    }
    None
}

fn split_top_level_commas(s: &str) -> Vec<String> {
    let mut parts = Vec::new();
    let mut cur = String::new();
    let (mut depth, mut in_sq, mut in_dq) = (0usize, false, false);
    for ch in s.chars() {
        if in_sq {
            if ch == '\'' {
                in_sq = false;
            }
            cur.push(ch);
        } else if in_dq {
            if ch == '"' {
                in_dq = false;
            }
            cur.push(ch);
        } else {
            match ch {
                '\'' => {
                    in_sq = true;
                    cur.push(ch);
                }
                '"' => {
                    in_dq = true;
                    cur.push(ch);
                }
                '(' | '[' | '{' => {
                    depth += 1;
                    cur.push(ch);
                }
                ')' | ']' | '}' => {
                    depth = depth.saturating_sub(1);
                    cur.push(ch);
                }
                ',' if depth == 0 => {
                    let t = cur.trim();
                    if !t.is_empty() {
                        parts.push(t.to_string());
                    }
                    cur.clear();
                }
                _ => cur.push(ch),
            }
        }
    }
    let t = cur.trim();
    if !t.is_empty() {
        parts.push(t.to_string());
    }
    parts
}

fn collapse_ws(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    let (mut in_sq, mut in_dq, mut prev_ws) = (false, false, false);
    for ch in s.trim().chars() {
        if in_sq {
            if ch == '\'' {
                in_sq = false;
            }
            out.push(ch);
            prev_ws = false;
        } else if in_dq {
            if ch == '"' {
                in_dq = false;
            }
            out.push(ch);
            prev_ws = false;
        } else if ch == '\'' {
            in_sq = true;
            out.push(ch);
            prev_ws = false;
        } else if ch == '"' {
            in_dq = true;
            out.push(ch);
            prev_ws = false;
        } else if ch.is_whitespace() {
            if !prev_ws {
                out.push(' ');
                prev_ws = true;
            }
        } else {
            out.push(ch);
            prev_ws = false;
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn formats_sql_select_one_column_per_line_and_is_idempotent() {
        let src = r#"let requests = sql(seed = 42)`
    SELECT mdl._id AS model, ckpt.name AS adapter, concat(mdl._id, '+', tc.case_id) AS _id, vc.speaker
    FROM ${models} mdl
    JOIN ${cases} tc ON array_has(mdl.languages, tc.language)
`
"#;
        let once = format_source(src);
        let twice = format_source(&once);
        assert_eq!(once, twice, "formatter must be idempotent");
        assert!(once.contains("    SELECT\n        mdl._id AS model,\n        ckpt.name AS adapter,\n"));
        assert!(once.contains("        concat(mdl._id, '+', tc.case_id) AS _id,\n        vc.speaker\n"));
        assert!(once.contains("    FROM ${models} mdl\n    JOIN ${cases} tc"));
    }

    #[test]
    fn wraps_long_bracket_lists_idempotently() {
        let src = "let all_takes = {\n    from [...adapter_one, ...adapter_two, ...adapter_three, ...adapter_four, ...adapter_five, ...adapter_six]\n}\n";
        let once = format_source(src);
        let twice = format_source(&once);
        assert_eq!(once, twice, "list wrapping must be idempotent");
        assert!(once.contains("    from [\n        ...adapter_one,\n        ...adapter_two,\n"));
        assert!(once.contains("        ...adapter_six,\n    ]\n"));
        let worker_src = "worker audio8_fast(ops = [synth_audio8_fast, synth_audio8_realistic, synth_audio8_01b], vram = 4GB, ram = 12GB)\n";
        let w1 = format_source(worker_src);
        let w2 = format_source(&w1);
        assert_eq!(w1, w2, "nested worker list wrapping must be idempotent");
    }
}
